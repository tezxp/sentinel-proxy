#include "sentinel/resilience/circuit_breaker.hpp"

#include <algorithm>

namespace sentinel::resilience {
namespace {
// Bucket layout: [epoch:24 | requests:20 | failures:20]
constexpr unsigned kCountBits = 20;
constexpr std::uint64_t kCountMask = (std::uint64_t{1} << kCountBits) - 1;
constexpr std::uint64_t kEpochMask = (std::uint64_t{1} << 24) - 1;
constexpr std::uint64_t kNsPerSec = 1'000'000'000ULL;

constexpr std::uint64_t bucket_epoch(std::uint64_t w) noexcept { return w >> (2 * kCountBits); }
constexpr std::uint64_t bucket_requests(std::uint64_t w) noexcept { return (w >> kCountBits) & kCountMask; }
constexpr std::uint64_t bucket_failures(std::uint64_t w) noexcept { return w & kCountMask; }
constexpr std::uint64_t make_bucket(std::uint64_t epoch, std::uint64_t req, std::uint64_t fail) noexcept {
    return (epoch << (2 * kCountBits)) | (req << kCountBits) | fail;
}
}  // namespace

std::string_view to_string(CircuitState s) noexcept {
    switch (s) {
        case CircuitState::Closed: return "closed";
        case CircuitState::Open: return "open";
        case CircuitState::HalfOpen: return "half_open";
    }
    return "unknown";
}

CircuitBreaker::CircuitBreaker(CircuitBreakerConfig config) noexcept
    : config_(config),
      cooldown_ticks_(static_cast<std::uint64_t>(
          std::max<std::int64_t>(0, std::chrono::duration_cast<std::chrono::nanoseconds>(config.cooldown).count()))),
      word_(pack(CircuitState::Closed, 0)) {
    config_.rate_window = std::clamp(config_.rate_window, std::chrono::seconds{1},
                                     std::chrono::seconds{static_cast<std::int64_t>(kBuckets)});
    for (auto& b : buckets_) {
        b.store(0, std::memory_order_relaxed);
    }
}

std::uint64_t CircuitBreaker::to_ticks(Clock::time_point t) noexcept {
    const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(t.time_since_epoch()).count();
    // 62 bits of nanoseconds is ~146 years of steady-clock uptime.
    return static_cast<std::uint64_t>(std::max<std::int64_t>(ns, 0)) & ((std::uint64_t{1} << 62) - 1);
}

bool CircuitBreaker::allow(Clock::time_point now) noexcept {
    const std::uint64_t now_ticks = to_ticks(now);
    std::uint64_t w = word_.load(std::memory_order_acquire);
    while (true) {
        const CircuitState s = state_of(w);
        if (s == CircuitState::Closed) {
            return true;
        }
        const std::uint64_t ts = ts_of(w);
        const std::uint64_t elapsed = now_ticks > ts ? now_ticks - ts : 0;
        if (elapsed < cooldown_ticks_) {
            return false;  // OPEN and cooling down, or a HALF_OPEN probe is in flight
        }
        // Cooldown elapsed: OPEN -> HALF_OPEN, or re-issue a lost HALF_OPEN probe.
        // Exactly one concurrent caller wins this CAS and becomes the probe.
        if (word_.compare_exchange_weak(w, pack(CircuitState::HalfOpen, now_ticks), std::memory_order_acq_rel,
                                        std::memory_order_acquire)) {
            return true;
        }
    }
}

bool CircuitBreaker::would_allow(Clock::time_point now) const noexcept {
    const std::uint64_t w = word_.load(std::memory_order_acquire);
    if (state_of(w) == CircuitState::Closed) {
        return true;
    }
    const std::uint64_t now_ticks = to_ticks(now);
    const std::uint64_t ts = ts_of(w);
    return (now_ticks > ts ? now_ticks - ts : 0) >= cooldown_ticks_;
}

void CircuitBreaker::record_success(Clock::time_point now) noexcept {
    record_sample(now, false);
    std::uint64_t w = word_.load(std::memory_order_acquire);
    switch (state_of(w)) {
        case CircuitState::Closed:
            consecutive_failures_.store(0, std::memory_order_relaxed);
            break;
        case CircuitState::HalfOpen:
            if (word_.compare_exchange_strong(w, pack(CircuitState::Closed, to_ticks(now)), std::memory_order_acq_rel,
                                              std::memory_order_acquire)) {
                consecutive_failures_.store(0, std::memory_order_relaxed);
                // Start the closed period with a clean failure-rate window so
                // old failures cannot immediately re-trip the breaker.
                for (auto& b : buckets_) {
                    b.store(0, std::memory_order_relaxed);
                }
            }
            break;
        case CircuitState::Open:
            break;  // stale success from a request issued before the trip
    }
}

void CircuitBreaker::record_failure(Clock::time_point now) noexcept {
    record_sample(now, true);
    const std::uint64_t now_ticks = to_ticks(now);
    const std::uint64_t w = word_.load(std::memory_order_acquire);
    switch (state_of(w)) {
        case CircuitState::Closed: {
            const auto k = consecutive_failures_.fetch_add(1, std::memory_order_relaxed) + 1;
            const bool consecutive_trip = config_.consecutive_failures > 0 && k >= config_.consecutive_failures;
            if (consecutive_trip || rate_tripped(now)) {
                trip_open(w, now_ticks);
            }
            break;
        }
        case CircuitState::HalfOpen:
            trip_open(w, now_ticks);  // probe failed: back to OPEN, cooldown restarts
            break;
        case CircuitState::Open:
            break;
    }
}

void CircuitBreaker::trip_open(std::uint64_t expected_word, std::uint64_t now_ticks) noexcept {
    if (word_.compare_exchange_strong(expected_word, pack(CircuitState::Open, now_ticks), std::memory_order_acq_rel,
                                      std::memory_order_acquire)) {
        times_opened_.fetch_add(1, std::memory_order_relaxed);
        consecutive_failures_.store(0, std::memory_order_relaxed);
    }
}

void CircuitBreaker::record_sample(Clock::time_point now, bool failure) noexcept {
    const std::uint64_t sec = to_ticks(now) / kNsPerSec;
    const std::uint64_t epoch = sec & kEpochMask;
    auto& bucket = buckets_[sec % kBuckets];
    std::uint64_t old = bucket.load(std::memory_order_relaxed);
    while (true) {
        std::uint64_t desired = 0;
        if (bucket_epoch(old) == epoch) {
            const auto req = std::min(bucket_requests(old) + 1, kCountMask);
            const auto fail = std::min(bucket_failures(old) + (failure ? 1 : 0), kCountMask);
            desired = make_bucket(epoch, req, fail);
        } else {
            desired = make_bucket(epoch, 1, failure ? 1 : 0);
        }
        if (bucket.compare_exchange_weak(old, desired, std::memory_order_relaxed)) {
            return;
        }
    }
}

CircuitBreaker::WindowStats CircuitBreaker::window_stats(Clock::time_point now) const noexcept {
    const std::uint64_t sec = to_ticks(now) / kNsPerSec;
    const auto window = static_cast<std::uint64_t>(config_.rate_window.count());
    WindowStats stats;
    for (const auto& b : buckets_) {
        const std::uint64_t w = b.load(std::memory_order_relaxed);
        const std::uint64_t age = ((sec & kEpochMask) - bucket_epoch(w)) & kEpochMask;
        if (age < window) {
            stats.requests += bucket_requests(w);
            stats.failures += bucket_failures(w);
        }
    }
    return stats;
}

bool CircuitBreaker::rate_tripped(Clock::time_point now) const noexcept {
    if (config_.failure_rate_threshold <= 0.0) {
        return false;
    }
    const auto stats = window_stats(now);
    if (stats.requests == 0 || stats.requests < config_.min_requests) {
        return false;
    }
    return static_cast<double>(stats.failures) >=
           config_.failure_rate_threshold * static_cast<double>(stats.requests);
}

CircuitState CircuitBreaker::state() const noexcept { return state_of(word_.load(std::memory_order_acquire)); }

void CircuitBreaker::reset() noexcept {
    word_.store(pack(CircuitState::Closed, 0), std::memory_order_release);
    consecutive_failures_.store(0, std::memory_order_relaxed);
    for (auto& b : buckets_) {
        b.store(0, std::memory_order_relaxed);
    }
}

}  // namespace sentinel::resilience
