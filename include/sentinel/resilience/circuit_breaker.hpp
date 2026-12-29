// Lock-free per-upstream circuit breaker.
//
//   CLOSED --(K consecutive failures, or failure rate >= threshold over the
//             rolling window with at least min_requests samples)--> OPEN
//   OPEN   --(cooldown elapsed; first caller wins the probe permit)--> HALF_OPEN
//   HALF_OPEN --(probe succeeds)--> CLOSED
//   HALF_OPEN --(probe fails)-----> OPEN (cooldown restarts)
//
// The state and the timestamp of the last transition are packed into a single
// std::atomic<uint64_t> so every transition is one compare-and-swap and readers
// always observe a consistent (state, timestamp) pair. Rolling failure-rate
// statistics live in per-second buckets, each a single packed atomic word.
// No mutex is taken anywhere.
#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <string_view>

namespace sentinel::resilience {

enum class CircuitState : std::uint8_t { Closed = 0, Open = 1, HalfOpen = 2 };

[[nodiscard]] std::string_view to_string(CircuitState s) noexcept;

struct CircuitBreakerConfig {
    std::uint32_t consecutive_failures = 5;      // K; 0 disables this trigger
    double failure_rate_threshold = 0.5;         // 0 < r <= 1; 0 disables this trigger
    std::uint32_t min_requests = 20;             // samples required before rate applies
    std::chrono::seconds rate_window{10};        // rolling window (<= kBuckets seconds)
    std::chrono::milliseconds cooldown{5000};    // OPEN -> HALF_OPEN delay
};

class CircuitBreaker {
public:
    using Clock = std::chrono::steady_clock;
    static constexpr std::size_t kBuckets = 60;

    explicit CircuitBreaker(CircuitBreakerConfig config = {}) noexcept;

    CircuitBreaker(const CircuitBreaker&) = delete;
    CircuitBreaker& operator=(const CircuitBreaker&) = delete;

    // Returns true if a request may be sent now. In OPEN state, once the
    // cooldown has elapsed exactly one caller is granted a HALF_OPEN probe.
    // In HALF_OPEN state further probes are refused until the probe reports,
    // or until another cooldown passes without a report (lost probe).
    [[nodiscard]] bool allow(Clock::time_point now) noexcept;
    [[nodiscard]] bool allow() noexcept { return allow(Clock::now()); }

    // True if allow() could currently succeed, without claiming a probe.
    [[nodiscard]] bool would_allow(Clock::time_point now) const noexcept;

    void record_success(Clock::time_point now) noexcept;
    void record_failure(Clock::time_point now) noexcept;
    void record_success() noexcept { record_success(Clock::now()); }
    void record_failure() noexcept { record_failure(Clock::now()); }

    [[nodiscard]] CircuitState state() const noexcept;
    [[nodiscard]] std::uint32_t consecutive_failures() const noexcept {
        return consecutive_failures_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::uint64_t times_opened() const noexcept { return times_opened_.load(std::memory_order_relaxed); }

    // Rolling (requests, failures) over the configured rate window.
    struct WindowStats {
        std::uint64_t requests = 0;
        std::uint64_t failures = 0;
    };
    [[nodiscard]] WindowStats window_stats(Clock::time_point now) const noexcept;

    // Forces the breaker back to CLOSED and clears statistics.
    void reset() noexcept;

    [[nodiscard]] const CircuitBreakerConfig& config() const noexcept { return config_; }

private:
    static constexpr std::uint64_t kStateMask = 0x3;
    static std::uint64_t pack(CircuitState s, std::uint64_t ts) noexcept {
        return (ts << 2) | static_cast<std::uint64_t>(s);
    }
    static CircuitState state_of(std::uint64_t word) noexcept {
        return static_cast<CircuitState>(word & kStateMask);
    }
    static std::uint64_t ts_of(std::uint64_t word) noexcept { return word >> 2; }
    static std::uint64_t to_ticks(Clock::time_point t) noexcept;

    void record_sample(Clock::time_point now, bool failure) noexcept;
    bool rate_tripped(Clock::time_point now) const noexcept;
    void trip_open(std::uint64_t expected_word, std::uint64_t now_ticks) noexcept;

    CircuitBreakerConfig config_;
    std::uint64_t cooldown_ticks_;
    alignas(64) std::atomic<std::uint64_t> word_;
    alignas(64) std::atomic<std::uint32_t> consecutive_failures_{0};
    std::atomic<std::uint64_t> times_opened_{0};
    // Bucket word: [epoch_second:32 | requests:16 | failures:16]
    alignas(64) std::array<std::atomic<std::uint64_t>, kBuckets> buckets_{};
};

}  // namespace sentinel::resilience
