// Sharded per-client sliding-window counter rate limiter.
//
// Algorithm (sliding window counter): time is divided into fixed windows of
// length W. For each key we keep the count of the current window and of the
// previous one. A request at elapsed time e into the current window is allowed
// iff
//
//     prev * (W - e) / W  +  curr  +  1  <=  limit
//
// i.e. the previous window's count is weighted by how much of it still
// overlaps the trailing window of length W. Unlike a fixed-window counter,
// a burst at the end of one window and another at the start of the next
// cannot double the effective rate: right after the boundary the previous
// window still counts (almost) fully.
//
// Keys are partitioned over 64 shards, each guarded by its own std::mutex, so
// unrelated clients rarely contend.
#pragma once

#include <array>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>

namespace sentinel::resilience {

struct RateLimitConfig {
    std::uint32_t limit = 100;                     // requests per window; 0 disables limiting
    std::chrono::milliseconds window{1000};
};

struct RateDecision {
    bool allowed = true;
    // Seconds the client should wait before retrying (>= 1 when !allowed).
    std::uint32_t retry_after_seconds = 0;
    // Weighted request estimate *before* this request was counted.
    double estimate = 0.0;
};

class RateLimiter {
public:
    using Clock = std::chrono::steady_clock;
    static constexpr std::size_t kShards = 64;

    explicit RateLimiter(RateLimitConfig config);

    RateLimiter(const RateLimiter&) = delete;
    RateLimiter& operator=(const RateLimiter&) = delete;

    // Records a request for `key` at `now` if it is within the limit.
    RateDecision check(std::string_view key, Clock::time_point now);
    RateDecision check(std::string_view key) { return check(key, Clock::now()); }

    [[nodiscard]] bool enabled() const noexcept { return config_.limit > 0; }
    [[nodiscard]] const RateLimitConfig& config() const noexcept { return config_; }
    [[nodiscard]] std::size_t tracked_keys() const;
    [[nodiscard]] static std::size_t shard_of(std::string_view key) noexcept;

private:
    struct Entry {
        std::int64_t window_index = 0;
        std::uint32_t current = 0;
        std::uint32_t previous = 0;
    };

    struct TransparentHash {
        using is_transparent = void;
        std::size_t operator()(std::string_view s) const noexcept { return std::hash<std::string_view>{}(s); }
    };

    struct alignas(64) Shard {
        mutable std::mutex mutex;
        std::unordered_map<std::string, Entry, TransparentHash, std::equal_to<>> entries;
        std::uint32_t inserts_since_sweep = 0;
    };

    void sweep_locked(Shard& shard, std::int64_t window_index);

    RateLimitConfig config_;
    std::int64_t window_ns_;
    std::array<Shard, kShards> shards_;
};

}  // namespace sentinel::resilience
