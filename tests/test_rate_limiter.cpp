#include <gtest/gtest.h>

#include <atomic>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "sentinel/resilience/rate_limiter.hpp"

using sentinel::resilience::RateLimitConfig;
using sentinel::resilience::RateLimiter;
using namespace std::chrono_literals;

namespace {
// Deterministic time base. Windows are aligned to multiples of W since the
// clock epoch, so T0 is the start of a window.
const RateLimiter::Clock::time_point T0 = RateLimiter::Clock::time_point{} + 1000s;

int admitted(RateLimiter& rl, std::string_view key, int n, RateLimiter::Clock::time_point t) {
    int ok = 0;
    for (int i = 0; i < n; ++i) {
        ok += rl.check(key, t).allowed ? 1 : 0;
    }
    return ok;
}
}  // namespace

TEST(RateLimiter, AdmitsUpToLimitThenRejects) {
    RateLimiter rl(RateLimitConfig{10, 1000ms});
    EXPECT_EQ(admitted(rl, "1.2.3.4", 10, T0 + 100ms), 10);
    const auto d = rl.check("1.2.3.4", T0 + 100ms);
    EXPECT_FALSE(d.allowed);
    EXPECT_GE(d.retry_after_seconds, 1U);
}

TEST(RateLimiter, BurstAcrossWindowBoundaryCannotBypassLimit) {
    // A fixed-window counter would admit 10 at t=0.99s and 10 more at t=1.01s.
    RateLimiter rl(RateLimitConfig{10, 1000ms});
    EXPECT_EQ(admitted(rl, "c", 10, T0 + 990ms), 10);
    // Just after the boundary the previous window still weighs 0.99 * 10 = 9.9.
    EXPECT_EQ(admitted(rl, "c", 10, T0 + 1010ms), 0);
    // Half-way through the next window the previous one weighs 5 -> 5 more.
    EXPECT_EQ(admitted(rl, "c", 10, T0 + 1500ms), 5);
    // Over any trailing 1s window the admitted count never exceeds the limit
    // by more than the approximation allows: here exactly 10 in [0.5s, 1.5s].
}

TEST(RateLimiter, SlidingEstimateDecaysLinearly) {
    RateLimiter rl(RateLimitConfig{100, 1000ms});
    EXPECT_EQ(admitted(rl, "k", 100, T0 + 500ms), 100);
    // At 1.25s the previous window weighs 0.75 * 100 = 75 -> 25 admitted.
    EXPECT_EQ(admitted(rl, "k", 100, T0 + 1250ms), 25);
}

TEST(RateLimiter, RetryAfterIsAccurate) {
    RateLimiter rl(RateLimitConfig{10, 10s});
    EXPECT_EQ(admitted(rl, "r", 10, T0), 10);
    const auto d = rl.check("r", T0);
    ASSERT_FALSE(d.allowed);
    // Next window starts in 10s, then 10 * (1 - e/10) + 1 <= 10 needs e >= 1s.
    EXPECT_EQ(d.retry_after_seconds, 11U);
    EXPECT_FALSE(rl.check("r", T0 + 10900ms).allowed);
    EXPECT_TRUE(rl.check("r", T0 + 11s).allowed);
}

TEST(RateLimiter, RetryAfterWhenBlockedByPreviousWindowOnly) {
    RateLimiter rl(RateLimitConfig{10, 10s});
    EXPECT_EQ(admitted(rl, "p", 10, T0 + 9s), 10);
    // At t=10s: prev=10 weighs 1.0, curr=0 -> must wait until weight <= 0.9, i.e. 1s.
    const auto d = rl.check("p", T0 + 10s);
    ASSERT_FALSE(d.allowed);
    EXPECT_EQ(d.retry_after_seconds, 1U);
    EXPECT_TRUE(rl.check("p", T0 + 11s).allowed);
}

TEST(RateLimiter, KeysAreIndependent) {
    RateLimiter rl(RateLimitConfig{3, 1000ms});
    EXPECT_EQ(admitted(rl, "a", 5, T0), 3);
    EXPECT_EQ(admitted(rl, "b", 5, T0), 3);
    EXPECT_EQ(rl.tracked_keys(), 2U);
}

TEST(RateLimiter, IdleLongerThanTwoWindowsResets) {
    RateLimiter rl(RateLimitConfig{5, 1000ms});
    EXPECT_EQ(admitted(rl, "x", 5, T0 + 900ms), 5);
    EXPECT_EQ(admitted(rl, "x", 5, T0 + 2100ms), 5);  // previous window was empty
}

TEST(RateLimiter, ZeroLimitDisablesLimiting) {
    RateLimiter rl(RateLimitConfig{0, 1000ms});
    EXPECT_FALSE(rl.enabled());
    EXPECT_EQ(admitted(rl, "x", 1000, T0), 1000);
    EXPECT_EQ(rl.tracked_keys(), 0U);
}

TEST(RateLimiter, KeysSpreadAcrossAll64Shards) {
    std::set<std::size_t> shards;
    for (int i = 0; i < 10000; ++i) {
        shards.insert(RateLimiter::shard_of("10.0." + std::to_string(i / 256) + "." + std::to_string(i % 256)));
    }
    EXPECT_EQ(shards.size(), RateLimiter::kShards);
}

TEST(RateLimiter, StaleEntriesAreSwept) {
    RateLimiter rl(RateLimitConfig{5, 1000ms});
    for (int i = 0; i < 100000; ++i) {
        (void)rl.check("old-" + std::to_string(i), T0);
    }
    EXPECT_EQ(rl.tracked_keys(), 100000U);
    // Three windows later, new inserts trigger per-shard sweeps of dead entries.
    for (int i = 0; i < 100000; ++i) {
        (void)rl.check("new-" + std::to_string(i), T0 + 3s);
    }
    EXPECT_LT(rl.tracked_keys(), 150000U);
}

TEST(RateLimiter, ConcurrentSameKeyAdmitsExactlyLimit) {
    RateLimiter rl(RateLimitConfig{1000, 3600s});
    std::atomic<int> ok{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < 8; ++t) {
        threads.emplace_back([&] {
            for (int i = 0; i < 2000; ++i) {
                if (rl.check("shared", T0 + 1s).allowed) {
                    ok.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });
    }
    for (auto& t : threads) {
        t.join();
    }
    EXPECT_EQ(ok.load(), 1000);
}

TEST(RateLimiter, ConcurrentManyKeysEachAdmitLimit) {
    RateLimiter rl(RateLimitConfig{50, 3600s});
    constexpr int kKeys = 256;
    std::vector<std::atomic<int>> ok(kKeys);
    std::vector<std::thread> threads;
    for (int t = 0; t < 8; ++t) {
        threads.emplace_back([&, t] {
            for (int round = 0; round < 20; ++round) {
                for (int k = 0; k < kKeys; ++k) {
                    const int key = (k + t * 31) % kKeys;
                    if (rl.check("ip-" + std::to_string(key), T0 + 1s).allowed) {
                        ok[static_cast<std::size_t>(key)].fetch_add(1, std::memory_order_relaxed);
                    }
                }
            }
        });
    }
    for (auto& t : threads) {
        t.join();
    }
    for (int k = 0; k < kKeys; ++k) {
        EXPECT_EQ(ok[static_cast<std::size_t>(k)].load(), 50) << "key " << k;
    }
}
