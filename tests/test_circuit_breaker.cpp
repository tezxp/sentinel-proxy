#include <gtest/gtest.h>

#include <atomic>
#include <barrier>
#include <thread>
#include <vector>

#include "sentinel/resilience/circuit_breaker.hpp"

using sentinel::resilience::CircuitBreaker;
using sentinel::resilience::CircuitBreakerConfig;
using sentinel::resilience::CircuitState;
using namespace std::chrono_literals;

namespace {
const CircuitBreaker::Clock::time_point T0 = CircuitBreaker::Clock::time_point{} + 100000s;

CircuitBreakerConfig consecutive_only(std::uint32_t k, std::chrono::milliseconds cooldown) {
    CircuitBreakerConfig c;
    c.consecutive_failures = k;
    c.failure_rate_threshold = 0.0;
    c.cooldown = cooldown;
    return c;
}
}  // namespace

TEST(CircuitBreaker, StartsClosed) {
    CircuitBreaker cb;
    EXPECT_EQ(cb.state(), CircuitState::Closed);
    EXPECT_TRUE(cb.allow(T0));
    EXPECT_TRUE(cb.would_allow(T0));
}

TEST(CircuitBreaker, OpensAfterKConsecutiveFailures) {
    CircuitBreaker cb(consecutive_only(3, 1000ms));
    cb.record_failure(T0);
    cb.record_failure(T0);
    EXPECT_EQ(cb.state(), CircuitState::Closed);
    cb.record_failure(T0);
    EXPECT_EQ(cb.state(), CircuitState::Open);
    EXPECT_EQ(cb.times_opened(), 1U);
    EXPECT_FALSE(cb.allow(T0 + 999ms));
    EXPECT_FALSE(cb.would_allow(T0 + 999ms));
}

TEST(CircuitBreaker, SuccessResetsConsecutiveCount) {
    CircuitBreaker cb(consecutive_only(3, 1000ms));
    cb.record_failure(T0);
    cb.record_failure(T0);
    cb.record_success(T0);
    cb.record_failure(T0);
    cb.record_failure(T0);
    EXPECT_EQ(cb.state(), CircuitState::Closed);
    EXPECT_EQ(cb.consecutive_failures(), 2U);
}

TEST(CircuitBreaker, HalfOpenGrantsExactlyOneProbe) {
    CircuitBreaker cb(consecutive_only(1, 1000ms));
    cb.record_failure(T0);
    ASSERT_EQ(cb.state(), CircuitState::Open);
    EXPECT_TRUE(cb.would_allow(T0 + 1000ms));
    EXPECT_EQ(cb.state(), CircuitState::Open) << "would_allow must not claim the probe";
    EXPECT_TRUE(cb.allow(T0 + 1000ms));
    EXPECT_EQ(cb.state(), CircuitState::HalfOpen);
    EXPECT_FALSE(cb.allow(T0 + 1001ms));
    EXPECT_FALSE(cb.allow(T0 + 1500ms));
}

TEST(CircuitBreaker, ProbeSuccessCloses) {
    CircuitBreaker cb(consecutive_only(1, 1000ms));
    cb.record_failure(T0);
    ASSERT_TRUE(cb.allow(T0 + 1s));
    cb.record_success(T0 + 1100ms);
    EXPECT_EQ(cb.state(), CircuitState::Closed);
    EXPECT_TRUE(cb.allow(T0 + 1100ms));
    EXPECT_EQ(cb.consecutive_failures(), 0U);
}

TEST(CircuitBreaker, ProbeFailureReopensWithFreshCooldown) {
    CircuitBreaker cb(consecutive_only(1, 1000ms));
    cb.record_failure(T0);
    ASSERT_TRUE(cb.allow(T0 + 1s));
    cb.record_failure(T0 + 1200ms);
    EXPECT_EQ(cb.state(), CircuitState::Open);
    EXPECT_EQ(cb.times_opened(), 2U);
    EXPECT_FALSE(cb.allow(T0 + 2100ms));  // cooldown restarted at 1.2s
    EXPECT_TRUE(cb.allow(T0 + 2200ms));
}

TEST(CircuitBreaker, LostProbeIsReissuedAfterCooldown) {
    CircuitBreaker cb(consecutive_only(1, 1000ms));
    cb.record_failure(T0);
    ASSERT_TRUE(cb.allow(T0 + 1s));  // probe never reports back
    EXPECT_FALSE(cb.allow(T0 + 1500ms));
    EXPECT_TRUE(cb.allow(T0 + 2s));
}

TEST(CircuitBreaker, StaleOutcomesWhileOpenAreIgnored) {
    CircuitBreaker cb(consecutive_only(1, 1000ms));
    cb.record_failure(T0);
    cb.record_success(T0 + 10ms);  // request issued before the trip
    EXPECT_EQ(cb.state(), CircuitState::Open);
    cb.record_failure(T0 + 20ms);
    EXPECT_EQ(cb.times_opened(), 1U);
    EXPECT_FALSE(cb.allow(T0 + 900ms));
}

TEST(CircuitBreaker, OpensOnFailureRate) {
    CircuitBreakerConfig c;
    c.consecutive_failures = 0;  // only the rate trigger
    c.failure_rate_threshold = 0.5;
    c.min_requests = 10;
    c.rate_window = 10s;
    c.cooldown = 1000ms;
    CircuitBreaker cb(c);
    for (int i = 0; i < 6; ++i) {
        cb.record_success(T0);
    }
    for (int i = 0; i < 4; ++i) {
        cb.record_failure(T0);  // interleaved successes never let K trigger
    }
    EXPECT_EQ(cb.state(), CircuitState::Closed);  // 4/10 = 40%
    cb.record_failure(T0 + 1s);
    EXPECT_EQ(cb.state(), CircuitState::Closed);  // 5/11 = 45%
    cb.record_failure(T0 + 2s);
    EXPECT_EQ(cb.state(), CircuitState::Open);  // 6/12 = 50%
}

TEST(CircuitBreaker, FailureRateRespectsMinimumSamples) {
    CircuitBreakerConfig c;
    c.consecutive_failures = 0;
    c.failure_rate_threshold = 0.5;
    c.min_requests = 20;
    CircuitBreaker cb(c);
    for (int i = 0; i < 19; ++i) {
        cb.record_failure(T0);
    }
    EXPECT_EQ(cb.state(), CircuitState::Closed);
    cb.record_failure(T0);
    EXPECT_EQ(cb.state(), CircuitState::Open);
}

TEST(CircuitBreaker, OldFailuresAgeOutOfTheRateWindow) {
    CircuitBreakerConfig c;
    c.consecutive_failures = 0;
    c.failure_rate_threshold = 0.5;
    c.min_requests = 4;
    c.rate_window = 5s;
    CircuitBreaker cb(c);
    cb.record_failure(T0);
    cb.record_failure(T0);
    cb.record_failure(T0);
    const auto later = T0 + 10s;
    const auto stats = cb.window_stats(later);
    EXPECT_EQ(stats.requests, 0U);
    cb.record_success(later);
    cb.record_success(later);
    cb.record_success(later);
    cb.record_failure(later);
    EXPECT_EQ(cb.state(), CircuitState::Closed);  // 1/4, old failures expired
}

TEST(CircuitBreaker, ConcurrentProbeRaceHasExactlyOneWinner) {
    constexpr int kThreads = 8;
    constexpr int kRounds = 200;
    for (int round = 0; round < kRounds; ++round) {
        CircuitBreaker cb(consecutive_only(1, 1000ms));
        cb.record_failure(T0);
        std::atomic<int> winners{0};
        std::barrier sync(kThreads);
        std::vector<std::thread> threads;
        for (int t = 0; t < kThreads; ++t) {
            threads.emplace_back([&] {
                sync.arrive_and_wait();
                if (cb.allow(T0 + 2s)) {
                    winners.fetch_add(1);
                }
            });
        }
        for (auto& t : threads) {
            t.join();
        }
        ASSERT_EQ(winners.load(), 1) << "round " << round;
        ASSERT_EQ(cb.state(), CircuitState::HalfOpen);
    }
}

TEST(CircuitBreaker, ConcurrentFailuresTripExactlyOnce) {
    CircuitBreaker cb(consecutive_only(5, 60000ms));
    std::vector<std::thread> threads;
    for (int t = 0; t < 8; ++t) {
        threads.emplace_back([&] {
            for (int i = 0; i < 1000; ++i) {
                cb.record_failure(T0);
            }
        });
    }
    for (auto& t : threads) {
        t.join();
    }
    EXPECT_EQ(cb.state(), CircuitState::Open);
    EXPECT_EQ(cb.times_opened(), 1U);
}

TEST(CircuitBreaker, MixedConcurrentTrafficStaysConsistent) {
    CircuitBreaker cb(consecutive_only(3, 1ms));
    std::atomic<bool> stop{false};
    std::vector<std::thread> threads;
    for (int t = 0; t < 6; ++t) {
        threads.emplace_back([&, t] {
            int i = 0;
            while (!stop.load(std::memory_order_relaxed)) {
                const auto now = CircuitBreaker::Clock::now();
                if (cb.allow(now)) {
                    if ((i + t) % 3 == 0) {
                        cb.record_failure(now);
                    } else {
                        cb.record_success(now);
                    }
                }
                (void)cb.state();
                (void)cb.window_stats(now);
                ++i;
            }
        });
    }
    std::this_thread::sleep_for(200ms);
    stop = true;
    for (auto& t : threads) {
        t.join();
    }
    const auto s = cb.state();
    EXPECT_TRUE(s == CircuitState::Closed || s == CircuitState::Open || s == CircuitState::HalfOpen);
}

TEST(CircuitBreaker, ResetReturnsToClosed) {
    CircuitBreaker cb(consecutive_only(1, 60000ms));
    cb.record_failure(T0);
    ASSERT_EQ(cb.state(), CircuitState::Open);
    cb.reset();
    EXPECT_EQ(cb.state(), CircuitState::Closed);
    EXPECT_TRUE(cb.allow(T0));
}
