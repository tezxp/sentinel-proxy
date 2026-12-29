#include "sentinel/resilience/rate_limiter.hpp"

#include <algorithm>
#include <cmath>

namespace sentinel::resilience {
namespace {
constexpr std::uint32_t kSweepEvery = 1024;
constexpr std::size_t kSweepMinEntries = 1024;
}  // namespace

RateLimiter::RateLimiter(RateLimitConfig config)
    : config_(config),
      window_ns_(std::max<std::int64_t>(
          1, std::chrono::duration_cast<std::chrono::nanoseconds>(config.window).count())) {}

std::size_t RateLimiter::shard_of(std::string_view key) noexcept {
    // Mix the hash so that keys differing only in high bits still spread.
    std::uint64_t h = std::hash<std::string_view>{}(key);
    h ^= h >> 33;
    h *= 0xff51afd7ed558ccdULL;
    h ^= h >> 33;
    return static_cast<std::size_t>(h & (kShards - 1));
}

RateDecision RateLimiter::check(std::string_view key, Clock::time_point now) {
    if (!enabled()) {
        return RateDecision{true, 0, 0.0};
    }
    const std::int64_t now_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(now.time_since_epoch()).count();
    const std::int64_t index = now_ns / window_ns_;
    const std::int64_t elapsed_ns = now_ns - index * window_ns_;
    const double W = static_cast<double>(window_ns_);
    const double e = static_cast<double>(elapsed_ns);

    Shard& shard = shards_[shard_of(key)];
    std::lock_guard lock(shard.mutex);

    auto it = shard.entries.find(key);
    if (it == shard.entries.end()) {
        if (++shard.inserts_since_sweep >= kSweepEvery) {
            sweep_locked(shard, index);
        }
        it = shard.entries.emplace(std::string(key), Entry{index, 0, 0}).first;
    }
    Entry& entry = it->second;

    // Roll the window forward.
    if (index != entry.window_index) {
        entry.previous = (index == entry.window_index + 1) ? entry.current : 0;
        entry.current = 0;
        entry.window_index = index;
    }

    const double prev = static_cast<double>(entry.previous);
    const double curr = static_cast<double>(entry.current);
    const double limit = static_cast<double>(config_.limit);
    const double estimate = prev * (W - e) / W + curr;

    if (estimate + 1.0 <= limit) {
        ++entry.current;
        return RateDecision{true, 0, estimate};
    }

    // Compute how long until one more request would be admitted.
    double wait_ns = 0.0;
    if (curr + 1.0 > limit) {
        // Must wait for the next window, where `curr` becomes the weighted
        // previous count and has to decay to (limit - 1).
        wait_ns = (W - e);
        if (curr > 0.0 && limit - 1.0 < curr) {
            wait_ns += W * (1.0 - (limit - 1.0) / curr);
        }
    } else {
        // Blocked only by the previous window's weight; it decays linearly.
        wait_ns = (W - e) - W * (limit - curr - 1.0) / prev;
    }
    const double seconds = std::ceil(std::max(wait_ns, 0.0) / 1e9);
    const auto retry = static_cast<std::uint32_t>(std::clamp(seconds, 1.0, 86400.0));
    return RateDecision{false, retry, estimate};
}

void RateLimiter::sweep_locked(Shard& shard, std::int64_t window_index) {
    shard.inserts_since_sweep = 0;
    if (shard.entries.size() < kSweepMinEntries) {
        return;
    }
    // An entry whose last activity is two or more windows old contributes zero
    // to any future estimate, so it can be dropped without changing behaviour.
    std::erase_if(shard.entries, [&](const auto& kv) { return kv.second.window_index + 1 < window_index; });
}

std::size_t RateLimiter::tracked_keys() const {
    std::size_t n = 0;
    for (const auto& shard : shards_) {
        std::lock_guard lock(shard.mutex);
        n += shard.entries.size();
    }
    return n;
}

}  // namespace sentinel::resilience
