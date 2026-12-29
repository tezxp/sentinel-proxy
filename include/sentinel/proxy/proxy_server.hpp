// SentinelProxy: asynchronous L7 HTTP/1.1 reverse proxy.
//
// Architecture
//   * One asio::io_context driven by a configurable pool of worker threads.
//   * Each client connection is a Session owned by std::shared_ptr and run as a
//     C++20 coroutine on its own strand. A second coroutine on the same strand
//     acts as a watchdog enforcing read/write/upstream deadlines. Because both
//     share the strand, no locks guard per-connection state.
//   * Upstream connections are kept alive and pooled per upstream. A request is
//     buffered (bounded by max_body_bytes) before it is forwarded so that it can
//     be replayed on another upstream when a connection attempt fails; the
//     response is streamed back to the client as it arrives.
//   * Failover: connect failures are always retried on a different upstream
//     (the request was never sent). Failures after sending are retried only for
//     idempotent methods and only if no response byte reached the client.
#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "sentinel/balancer/upstream_pool.hpp"
#include "sentinel/http/http_parser.hpp"
#include "sentinel/metrics/ring_metrics.hpp"
#include "sentinel/resilience/circuit_breaker.hpp"
#include "sentinel/resilience/rate_limiter.hpp"

namespace sentinel::proxy {

struct ProxyConfig {
    std::string listen_address = "0.0.0.0";
    std::uint16_t listen_port = 8080;  // 0 = pick an ephemeral port
    std::size_t threads = 0;           // 0 = std::thread::hardware_concurrency()

    std::vector<balancer::UpstreamConfig> upstreams;
    balancer::BalanceStrategy strategy = balancer::BalanceStrategy::RoundRobin;
    balancer::HealthCheckConfig health;
    resilience::CircuitBreakerConfig breaker;
    resilience::RateLimitConfig rate_limit;

    std::chrono::milliseconds connect_timeout{2000};
    std::chrono::milliseconds upstream_timeout{30000};  // per read/write on the upstream side
    std::chrono::milliseconds client_header_timeout{10000};
    std::chrono::milliseconds client_write_timeout{30000};
    std::chrono::milliseconds keepalive_timeout{60000};
    std::chrono::milliseconds drain_timeout{10000};

    http::HeadLimits head_limits;
    std::size_t max_body_bytes = 8 * 1024 * 1024;
    std::size_t max_idle_per_upstream = 256;
    int listen_backlog = 1024;

    std::string metrics_path = "/_sentinel/metrics";
    std::string health_path = "/_sentinel/health";
    bool handle_signals = false;  // install SIGINT/SIGTERM handlers for graceful shutdown
};

class ProxyServer {
public:
    explicit ProxyServer(ProxyConfig config);
    ~ProxyServer();

    ProxyServer(const ProxyServer&) = delete;
    ProxyServer& operator=(const ProxyServer&) = delete;

    // Binds the listener and starts the worker threads. Throws std::system_error
    // if the listen socket cannot be bound.
    void start();
    // Requests graceful shutdown: stop accepting, finish in-flight requests,
    // close idle keep-alive connections, then stop the workers. Thread-safe and
    // idempotent; does not block.
    void shutdown();
    // Blocks until all worker threads have exited.
    void wait();
    // shutdown() + wait().
    void stop();

    [[nodiscard]] std::uint16_t port() const noexcept;
    [[nodiscard]] bool stopping() const noexcept;
    [[nodiscard]] const ProxyConfig& config() const noexcept;

    [[nodiscard]] metrics::Metrics& metrics() noexcept;
    [[nodiscard]] balancer::UpstreamPool& pool() noexcept;
    [[nodiscard]] resilience::RateLimiter& rate_limiter() noexcept;
    [[nodiscard]] std::string metrics_json() const;

    struct Impl;

private:
    std::unique_ptr<Impl> impl_;
};

}  // namespace sentinel::proxy
