// Upstream registry, load balancing and active health checking.
//
// Selection considers an upstream eligible when (a) its circuit breaker admits
// traffic and (b) the active health checker considers it healthy. If no
// upstream is healthy, the pool falls back to any upstream whose breaker admits
// traffic ("panic mode") rather than failing every request because of a
// possibly misconfigured health check.
#pragma once

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/steady_timer.hpp>
#include <asio/strand.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "sentinel/metrics/ring_metrics.hpp"
#include "sentinel/resilience/circuit_breaker.hpp"

namespace sentinel::balancer {

enum class BalanceStrategy : std::uint8_t { RoundRobin, LeastConnections };

struct UpstreamConfig {
    std::string host = "127.0.0.1";
    std::uint16_t port = 0;
    std::string name;  // defaults to "host:port"
};

struct HealthCheckConfig {
    bool enabled = false;
    std::string path = "/health";
    std::chrono::milliseconds interval{2000};
    std::chrono::milliseconds timeout{1000};
    std::uint32_t unhealthy_threshold = 2;  // consecutive failed checks -> unhealthy
    std::uint32_t healthy_threshold = 1;    // consecutive passing checks -> healthy
};

class Upstream {
public:
    using tcp = asio::ip::tcp;

    Upstream(std::size_t index, std::string name, std::string host, tcp::endpoint endpoint,
             const resilience::CircuitBreakerConfig& breaker_config, std::size_t max_idle);

    Upstream(const Upstream&) = delete;
    Upstream& operator=(const Upstream&) = delete;

    [[nodiscard]] std::size_t index() const noexcept { return index_; }
    [[nodiscard]] const std::string& name() const noexcept { return name_; }
    [[nodiscard]] const std::string& host() const noexcept { return host_; }
    [[nodiscard]] const std::string& address() const noexcept { return address_; }
    [[nodiscard]] const tcp::endpoint& endpoint() const noexcept { return endpoint_; }

    [[nodiscard]] resilience::CircuitBreaker& breaker() noexcept { return breaker_; }
    [[nodiscard]] const resilience::CircuitBreaker& breaker() const noexcept { return breaker_; }

    [[nodiscard]] bool healthy() const noexcept { return healthy_.load(std::memory_order_acquire); }
    void set_healthy(bool h) noexcept { healthy_.store(h, std::memory_order_release); }

    [[nodiscard]] std::int64_t active_requests() const noexcept { return active_.load(std::memory_order_relaxed); }
    [[nodiscard]] std::uint64_t requests() const noexcept { return requests_.load(std::memory_order_relaxed); }
    [[nodiscard]] std::uint64_t failures() const noexcept { return failures_.load(std::memory_order_relaxed); }

    void begin_request() noexcept {
        active_.fetch_add(1, std::memory_order_relaxed);
        requests_.fetch_add(1, std::memory_order_relaxed);
    }
    void end_request() noexcept { active_.fetch_sub(1, std::memory_order_relaxed); }
    void count_failure() noexcept { failures_.fetch_add(1, std::memory_order_relaxed); }

    // Keep-alive connection pool. take_idle() discards connections the
    // upstream has already closed (detected with a non-blocking MSG_PEEK).
    std::optional<tcp::socket> take_idle();
    void return_idle(tcp::socket socket);
    void clear_idle();
    [[nodiscard]] std::size_t idle_count() const;

    [[nodiscard]] metrics::UpstreamView view() const;

private:
    std::size_t index_;
    std::string name_;
    std::string host_;
    std::string address_;
    tcp::endpoint endpoint_;
    resilience::CircuitBreaker breaker_;
    std::atomic<bool> healthy_{true};
    alignas(64) std::atomic<std::int64_t> active_{0};
    std::atomic<std::uint64_t> requests_{0};
    std::atomic<std::uint64_t> failures_{0};

    std::size_t max_idle_;
    mutable std::mutex idle_mutex_;
    std::vector<tcp::socket> idle_;
};

// RAII guard tracking an in-flight request against an upstream.
class ActiveRequest {
public:
    explicit ActiveRequest(Upstream& u) noexcept : u_(&u) { u_->begin_request(); }
    ~ActiveRequest() {
        if (u_ != nullptr) {
            u_->end_request();
        }
    }
    ActiveRequest(const ActiveRequest&) = delete;
    ActiveRequest& operator=(const ActiveRequest&) = delete;

private:
    Upstream* u_;
};

class UpstreamPool {
public:
    using Clock = std::chrono::steady_clock;
    static constexpr std::size_t kMaxUpstreams = 64;

    // Resolves every upstream host synchronously. Throws std::runtime_error on
    // resolution failure or if more than kMaxUpstreams are configured.
    UpstreamPool(const std::vector<UpstreamConfig>& upstreams, BalanceStrategy strategy,
                 const resilience::CircuitBreakerConfig& breaker_config, HealthCheckConfig health,
                 std::size_t max_idle_per_upstream);
    ~UpstreamPool();

    UpstreamPool(const UpstreamPool&) = delete;
    UpstreamPool& operator=(const UpstreamPool&) = delete;

    // Picks an upstream not present in `exclude_mask` (bit i = upstream i).
    // For a HALF_OPEN breaker this claims the single probe permit.
    // Returns nullptr if no upstream can take traffic.
    [[nodiscard]] Upstream* select(std::uint64_t exclude_mask = 0);

    [[nodiscard]] std::size_t size() const noexcept { return upstreams_.size(); }
    [[nodiscard]] Upstream& at(std::size_t i) noexcept { return *upstreams_[i]; }
    [[nodiscard]] const Upstream& at(std::size_t i) const noexcept { return *upstreams_[i]; }
    [[nodiscard]] BalanceStrategy strategy() const noexcept { return strategy_; }
    [[nodiscard]] std::vector<metrics::UpstreamView> views() const;

    // Starts one health-check coroutine per upstream on `io` (if enabled).
    void start_health_checks(asio::io_context& io);
    // Asks the health-check coroutines to finish; safe to call from any thread
    // while the io_context passed to start_health_checks() is alive.
    void stop_health_checks();
    // Drops the pool's references to health-check state. Call after the
    // io_context has stopped running and before it is destroyed.
    void release_health_checks();
    [[nodiscard]] const HealthCheckConfig& health_config() const noexcept { return health_; }

private:
    struct HealthState;
    Upstream* pick(std::uint64_t exclude_mask, bool require_healthy, Clock::time_point now);

    BalanceStrategy strategy_;
    HealthCheckConfig health_;
    std::vector<std::unique_ptr<Upstream>> upstreams_;
    alignas(64) std::atomic<std::uint64_t> rr_{0};
    std::vector<std::shared_ptr<HealthState>> health_states_;
};

}  // namespace sentinel::balancer
