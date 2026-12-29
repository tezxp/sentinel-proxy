#include "sentinel/balancer/upstream_pool.hpp"

#include <asio/as_tuple.hpp>
#include <asio/co_spawn.hpp>
#include <asio/connect.hpp>
#include <asio/detached.hpp>
#include <asio/experimental/awaitable_operators.hpp>
#include <asio/post.hpp>
#include <asio/read.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/write.hpp>

#include <stdexcept>
#include <system_error>

#include "sentinel/http/http_parser.hpp"

namespace sentinel::balancer {

using asio::ip::tcp;
using namespace std::chrono_literals;

// ------------------------------------------------------------------ Upstream

Upstream::Upstream(std::size_t index, std::string name, std::string host, tcp::endpoint endpoint,
                   const resilience::CircuitBreakerConfig& breaker_config, std::size_t max_idle)
    : index_(index),
      name_(std::move(name)),
      host_(std::move(host)),
      endpoint_(std::move(endpoint)),
      breaker_(breaker_config),
      max_idle_(max_idle) {
    address_ = endpoint_.address().to_string() + ":" + std::to_string(endpoint_.port());
}

std::optional<tcp::socket> Upstream::take_idle() {
    std::unique_lock lock(idle_mutex_);
    while (!idle_.empty()) {
        tcp::socket s = std::move(idle_.back());
        idle_.pop_back();
        lock.unlock();

        // A healthy idle keep-alive connection has nothing to read. EOF, an
        // error, or unexpected bytes all mean it must not be reused.
        std::error_code ec;
        char probe = 0;
        if (!s.non_blocking()) {
            s.non_blocking(true, ec);  // one ioctl per connection, not per reuse
        }
        if (!ec) {
            (void)s.receive(asio::buffer(&probe, 1), tcp::socket::message_peek, ec);
            if (ec == asio::error::would_block || ec == asio::error::try_again) {
                return s;
            }
        }
        s.close(ec);
        lock.lock();
    }
    return std::nullopt;
}

void Upstream::return_idle(tcp::socket socket) {
    {
        std::lock_guard lock(idle_mutex_);
        if (idle_.size() < max_idle_ && socket.is_open()) {
            idle_.push_back(std::move(socket));
            return;
        }
    }
    std::error_code ec;
    socket.close(ec);
}

void Upstream::clear_idle() {
    std::vector<tcp::socket> victims;
    {
        std::lock_guard lock(idle_mutex_);
        victims.swap(idle_);
    }
    for (auto& s : victims) {
        std::error_code ec;
        s.close(ec);
    }
}

std::size_t Upstream::idle_count() const {
    std::lock_guard lock(idle_mutex_);
    return idle_.size();
}

metrics::UpstreamView Upstream::view() const {
    metrics::UpstreamView v;
    v.name = name_;
    v.address = address_;
    v.circuit_state = std::string(resilience::to_string(breaker_.state()));
    v.healthy = healthy();
    v.active_requests = active_requests();
    v.requests = requests();
    v.failures = failures();
    v.times_opened = breaker_.times_opened();
    return v;
}

// --------------------------------------------------------------- UpstreamPool

struct UpstreamPool::HealthState {
    HealthState(asio::io_context& io, Upstream& u) : strand(asio::make_strand(io)), timer(strand), upstream(&u) {}
    asio::strand<asio::io_context::executor_type> strand;
    asio::steady_timer timer;
    Upstream* upstream;
    std::atomic<bool> stopping{false};
};

UpstreamPool::UpstreamPool(const std::vector<UpstreamConfig>& upstreams, BalanceStrategy strategy,
                           const resilience::CircuitBreakerConfig& breaker_config, HealthCheckConfig health,
                           std::size_t max_idle_per_upstream)
    : strategy_(strategy), health_(std::move(health)) {
    if (upstreams.size() > kMaxUpstreams) {
        throw std::runtime_error("at most 64 upstreams are supported");
    }
    asio::io_context resolver_io;
    tcp::resolver resolver(resolver_io);
    for (std::size_t i = 0; i < upstreams.size(); ++i) {
        const auto& cfg = upstreams[i];
        std::error_code ec;
        const auto results = resolver.resolve(cfg.host, std::to_string(cfg.port), ec);
        if (ec || results.empty()) {
            throw std::runtime_error("cannot resolve upstream " + cfg.host + ":" + std::to_string(cfg.port) + ": " +
                                     ec.message());
        }
        tcp::endpoint chosen = results.begin()->endpoint();
        for (const auto& r : results) {  // prefer IPv4 for loopback-style names
            if (r.endpoint().address().is_v4()) {
                chosen = r.endpoint();
                break;
            }
        }
        std::string name = cfg.name.empty() ? cfg.host + ":" + std::to_string(cfg.port) : cfg.name;
        upstreams_.push_back(
            std::make_unique<Upstream>(i, std::move(name), cfg.host, chosen, breaker_config, max_idle_per_upstream));
    }
}

UpstreamPool::~UpstreamPool() = default;

Upstream* UpstreamPool::pick(std::uint64_t exclude_mask, bool require_healthy, Clock::time_point now) {
    const std::size_t n = upstreams_.size();
    if (n == 0) {
        return nullptr;
    }
    const auto eligible = [&](std::size_t idx) {
        if ((exclude_mask >> idx) & 1U) {
            return false;
        }
        const Upstream& u = *upstreams_[idx];
        return (!require_healthy || u.healthy()) && u.breaker().would_allow(now);
    };
    const std::size_t start = static_cast<std::size_t>(rr_.fetch_add(1, std::memory_order_relaxed) % n);

    if (strategy_ == BalanceStrategy::RoundRobin) {
        for (std::size_t i = 0; i < n; ++i) {
            const std::size_t idx = (start + i) % n;
            if (eligible(idx) && upstreams_[idx]->breaker().allow(now)) {
                return upstreams_[idx].get();
            }
        }
        return nullptr;
    }

    // Least active requests; ties broken by the rotating start offset so equal
    // load still spreads round-robin.
    std::uint64_t tried = exclude_mask;
    for (std::size_t attempt = 0; attempt < n; ++attempt) {
        Upstream* best = nullptr;
        for (std::size_t i = 0; i < n; ++i) {
            const std::size_t idx = (start + i) % n;
            if (((tried >> idx) & 1U) || !eligible(idx)) {
                continue;
            }
            if (best == nullptr || upstreams_[idx]->active_requests() < best->active_requests()) {
                best = upstreams_[idx].get();
            }
        }
        if (best == nullptr) {
            return nullptr;
        }
        if (best->breaker().allow(now)) {
            return best;
        }
        tried |= std::uint64_t{1} << best->index();  // lost the HALF_OPEN probe race
    }
    return nullptr;
}

Upstream* UpstreamPool::select(std::uint64_t exclude_mask) {
    const auto now = Clock::now();
    bool any_healthy = false;
    for (const auto& u : upstreams_) {
        any_healthy = any_healthy || u->healthy();
    }
    return pick(exclude_mask, /*require_healthy=*/any_healthy, now);
}

std::vector<metrics::UpstreamView> UpstreamPool::views() const {
    std::vector<metrics::UpstreamView> out;
    out.reserve(upstreams_.size());
    for (const auto& u : upstreams_) {
        out.push_back(u->view());
    }
    return out;
}

// ------------------------------------------------------------- health checks

namespace {

constexpr auto use_nothrow = asio::as_tuple(asio::use_awaitable);

asio::awaitable<bool> run_probe(tcp::socket& sock, const Upstream& u, const std::string& path) {
    auto [cec] = co_await sock.async_connect(u.endpoint(), use_nothrow);
    if (cec) {
        co_return false;
    }
    const std::string request = "GET " + path + " HTTP/1.1\r\nHost: " + u.host() +
                                "\r\nUser-Agent: sentinel-health\r\nConnection: close\r\n\r\n";
    auto [wec, wn] = co_await asio::async_write(sock, asio::buffer(request), use_nothrow);
    (void)wn;
    if (wec) {
        co_return false;
    }
    std::string buf;
    http::HeadParser parser;
    http::ResponseHead head;
    std::array<char, 4096> chunk{};
    while (true) {
        auto [rec, n] = co_await sock.async_read_some(asio::buffer(chunk), use_nothrow);
        if (rec) {
            co_return false;
        }
        buf.append(chunk.data(), n);
        const auto st = parser.parse_response(buf, head);
        if (st == http::ParseStatus::Error) {
            co_return false;
        }
        if (st == http::ParseStatus::Done) {
            co_return head.status >= 200 && head.status < 400;
        }
    }
}

asio::awaitable<bool> probe_with_timeout(const Upstream& u, const HealthCheckConfig& cfg) {
    using namespace asio::experimental::awaitable_operators;
    auto ex = co_await asio::this_coro::executor;
    tcp::socket sock(ex);
    asio::steady_timer timer(ex);
    timer.expires_after(cfg.timeout);
    auto result = co_await (run_probe(sock, u, cfg.path) || timer.async_wait(use_nothrow));
    co_return result.index() == 0 && std::get<0>(result);
}

asio::awaitable<void> health_loop(std::shared_ptr<void> keepalive, UpstreamPool::Clock::duration interval,
                                  HealthCheckConfig cfg, Upstream* u, asio::steady_timer* timer,
                                  std::atomic<bool>* stopping) {
    (void)keepalive;
    std::uint32_t consecutive_ok = 0;
    std::uint32_t consecutive_fail = 0;
    while (!stopping->load(std::memory_order_acquire)) {
        const bool ok = co_await probe_with_timeout(*u, cfg);
        if (stopping->load(std::memory_order_acquire)) {
            break;
        }
        if (ok) {
            consecutive_fail = 0;
            if (++consecutive_ok >= cfg.healthy_threshold && !u->healthy()) {
                u->set_healthy(true);
            }
        } else {
            consecutive_ok = 0;
            if (++consecutive_fail >= cfg.unhealthy_threshold && u->healthy()) {
                u->set_healthy(false);
                u->clear_idle();  // pooled connections to a dead upstream are useless
            }
        }
        timer->expires_after(interval);
        auto [ec] = co_await timer->async_wait(use_nothrow);
        (void)ec;
    }
}

}  // namespace

void UpstreamPool::start_health_checks(asio::io_context& io) {
    if (!health_.enabled || !health_states_.empty()) {
        return;
    }
    for (auto& u : upstreams_) {
        auto state = std::make_shared<HealthState>(io, *u);
        health_states_.push_back(state);
        asio::co_spawn(state->strand,
                       health_loop(state, health_.interval, health_, state->upstream, &state->timer,
                                   &state->stopping),
                       asio::detached);
    }
}

void UpstreamPool::stop_health_checks() {
    for (auto& state : health_states_) {
        state->stopping.store(true, std::memory_order_release);
        asio::post(state->strand, [state] { state->timer.cancel(); });
    }
}

void UpstreamPool::release_health_checks() { health_states_.clear(); }

}  // namespace sentinel::balancer
