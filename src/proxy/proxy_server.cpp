#include "sentinel/proxy/proxy_server.hpp"

#include <asio/as_tuple.hpp>
#include <asio/co_spawn.hpp>
#include <asio/detached.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/post.hpp>
#include <asio/signal_set.hpp>
#include <asio/steady_timer.hpp>
#include <asio/strand.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/write.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdio>
#include <exception>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <thread>
#include <unordered_map>

namespace sentinel::proxy {

using asio::ip::tcp;
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

namespace {

constexpr auto use_nothrow = asio::as_tuple(asio::use_awaitable);
constexpr std::size_t kReadChunk = 16 * 1024;
constexpr auto kFarFuture = std::chrono::hours(24);
constexpr auto kLingerTimeout = 500ms;

void log_exception(std::exception_ptr e, const char* where) noexcept {
    if (!e) {
        return;
    }
    try {
        std::rethrow_exception(e);
    } catch (const std::exception& ex) {
        std::fprintf(stderr, "sentinel: unhandled exception in %s: %s\n", where, ex.what());
    } catch (...) {
        std::fprintf(stderr, "sentinel: unhandled non-standard exception in %s\n", where);
    }
}

bool is_idempotent(std::string_view method) noexcept {
    return method == "GET" || method == "HEAD" || method == "OPTIONS" || method == "TRACE" || method == "PUT" ||
           method == "DELETE";
}

std::uint64_t to_micros(Clock::duration d) noexcept {
    const auto us = std::chrono::duration_cast<std::chrono::microseconds>(d).count();
    return us > 0 ? static_cast<std::uint64_t>(us) : 0;
}

std::string_view path_of(std::string_view target) noexcept { return target.substr(0, target.find('?')); }

int status_for(http::ParseError e) noexcept {
    switch (e) {
        case http::ParseError::HeadersTooLarge:
        case http::ParseError::TooManyHeaders:
            return 431;
        case http::ParseError::UnsupportedVersion:
            return 505;
        case http::ParseError::UnsupportedTransferEncoding:
            return 501;
        default:
            return 400;
    }
}

bool starts_with_icase(std::string_view s, std::string_view prefix) noexcept {
    return s.size() >= prefix.size() && http::iequals(s.substr(0, prefix.size()), prefix);
}

std::string client_address(const tcp::socket& s) {
    std::error_code ec;
    const auto ep = s.remote_endpoint(ec);
    if (ec) {
        return "unknown";
    }
    auto addr = ep.address();
    if (addr.is_v6() && addr.to_v6().is_v4_mapped()) {
        addr = asio::ip::make_address_v4(asio::ip::v4_mapped, addr.to_v6());
    }
    return addr.to_string();
}

}  // namespace

namespace detail {
class Session;
}  // namespace detail
using detail::Session;

// ============================================================== server state

struct ProxyServer::Impl {
    explicit Impl(ProxyConfig c)
        : config(std::move(c)),
          limiter(config.rate_limit),
          pool(config.upstreams, config.strategy, config.breaker, config.health, config.max_idle_per_upstream),
          io(static_cast<int>(effective_threads(config))) {}

    static std::size_t effective_threads(const ProxyConfig& c) {
        if (c.threads != 0) {
            return c.threads;
        }
        const auto hw = std::thread::hardware_concurrency();
        return hw == 0 ? 1 : hw;
    }

    asio::awaitable<void> accept_loop();
    asio::awaitable<void> drain();
    void begin_shutdown();
    std::string metrics_json() const { return metrics.to_json(pool.views()); }

    void register_session(Session* s, std::weak_ptr<Session> w) {
        std::lock_guard lock(registry_mutex);
        registry.emplace(s, std::move(w));
    }
    void unregister_session(Session* s) {
        std::lock_guard lock(registry_mutex);
        registry.erase(s);
    }

    // Declaration order matters: io (and everything bound to it) is destroyed
    // before the state that sessions reference.
    ProxyConfig config;
    metrics::Metrics metrics;
    resilience::RateLimiter limiter;
    balancer::UpstreamPool pool;
    std::atomic<bool> started{false};
    std::atomic<bool> stopping{false};
    std::atomic<std::size_t> live_sessions{0};
    std::uint16_t bound_port = 0;

    std::mutex registry_mutex;
    std::unordered_map<Session*, std::weak_ptr<Session>> registry;

    std::mutex join_mutex;

    asio::io_context io;
    asio::strand<asio::io_context::executor_type> control_strand{asio::make_strand(io)};
    tcp::acceptor acceptor{io};
    std::optional<asio::signal_set> signals;
    std::vector<std::thread> threads;
};

// ================================================================== session

namespace detail {

class Session : public std::enable_shared_from_this<Session> {
public:
    Session(ProxyServer::Impl& srv, tcp::socket socket)
        : srv_(srv),
          client_(std::move(socket)),
          timer_(client_.get_executor()),
          client_ip_(client_address(client_)),
          chunk_(kReadChunk) {
        deadline_ = armed_ = Clock::now() + kFarFuture;
        // The watchdog never sleeps longer than the shortest configured
        // timeout. Any new deadline is therefore >= the armed expiry, so
        // moving deadlines between phases never has to cancel the timer
        // (a cancel costs a reactor interrupt on every request).
        const auto& c = srv_.config;
        tick_ = std::max<Clock::duration>(
            1ms, std::min({Clock::duration(c.connect_timeout), Clock::duration(c.upstream_timeout),
                           Clock::duration(c.client_header_timeout), Clock::duration(c.client_write_timeout),
                           Clock::duration(c.keepalive_timeout)}));
        srv_.live_sessions.fetch_add(1, std::memory_order_relaxed);
        srv_.metrics.connection_opened();
    }

    ~Session() {
        srv_.unregister_session(this);
        srv_.metrics.connection_closed();
        srv_.live_sessions.fetch_sub(1, std::memory_order_release);
    }

    Session(const Session&) = delete;
    Session& operator=(const Session&) = delete;

    void start() {
        auto self = shared_from_this();
        srv_.register_session(this, self);
        asio::co_spawn(client_.get_executor(), watchdog(self),
                       [](std::exception_ptr e) { log_exception(e, "session watchdog"); });
        asio::co_spawn(client_.get_executor(), run(self),
                       [](std::exception_ptr e) { log_exception(e, "session"); });
    }

    // Must run on the session strand.
    void begin_shutdown() {
        if (idle_wait_) {
            std::error_code ec;
            client_.close(ec);  // idle keep-alive connection: close immediately
        }
    }

    [[nodiscard]] asio::any_io_executor executor() { return client_.get_executor(); }

private:
    enum class Phase : std::uint8_t { Client, Upstream };
    enum class Outcome : std::uint8_t {
        Done,    // response fully relayed
        Retry,   // nothing sent to the client; safe to try another upstream
        Fail,    // nothing sent to the client; do not retry (non-idempotent)
        Broken,  // bytes already sent to the client; connection must close
    };
    struct Attempt {
        Outcome outcome = Outcome::Fail;
        int status = 502;
        bool close_client = false;
        bool timed_out = false;
    };

    asio::awaitable<void> run(std::shared_ptr<Session> self);
    asio::awaitable<void> watchdog(std::shared_ptr<Session> self);
    asio::awaitable<bool> serve_one();
    asio::awaitable<std::size_t> read_client();
    asio::awaitable<bool> write_client(std::string_view a, std::string_view b = {});
    asio::awaitable<bool> send_local(Clock::time_point t0, int status, std::string body, bool close,
                                     std::string extra_headers = {},
                                     std::string_view content_type = "text/plain; charset=utf-8",
                                     bool head_only = false);
    asio::awaitable<Attempt> try_upstream(balancer::Upstream& u, http::RequestHead& fwd, std::string_view body,
                                          bool idempotent, bool client_keep_alive);

    void set_deadline(Phase phase, Clock::duration d) {
        phase_ = phase;
        deadline_ = Clock::now() + d;
        if (deadline_ < armed_) {
            timer_.cancel();  // only for timeouts shorter than tick_ (lingering close)
        }
    }

    void close_upstream() {
        if (upstream_) {
            std::error_code ec;
            upstream_->close(ec);
            upstream_.reset();
        }
    }

    void mark_failure(balancer::Upstream& u) {
        u.breaker().record_failure();
        u.count_failure();
        srv_.metrics.record_upstream_error();
    }

    ProxyServer::Impl& srv_;
    tcp::socket client_;
    asio::steady_timer timer_;
    std::string client_ip_;
    std::string in_;        // unconsumed client bytes (current request starts at 0)
    std::string out_;       // serialised response head scratch
    std::string req_head_;  // serialised upstream request head
    std::string ubuf_;      // upstream response head accumulation
    std::vector<char> chunk_;
    std::optional<tcp::socket> upstream_;
    Clock::time_point deadline_;
    Clock::time_point armed_;
    Clock::duration tick_{};
    Clock::duration upstream_wait_{};
    Phase phase_ = Phase::Client;
    bool done_ = false;
    bool idle_wait_ = false;
    bool upstream_timed_out_ = false;
    bool client_http11_ = true;
};

asio::awaitable<void> Session::watchdog(std::shared_ptr<Session> self) {
    (void)self;
    while (!done_) {
        armed_ = std::min(deadline_, Clock::now() + tick_);
        timer_.expires_at(armed_);
        auto [ec] = co_await timer_.async_wait(use_nothrow);
        (void)ec;
        if (done_) {
            break;
        }
        if (deadline_ <= Clock::now()) {
            std::error_code ignored;
            if (phase_ == Phase::Upstream) {
                upstream_timed_out_ = true;
                if (upstream_) {
                    upstream_->close(ignored);
                }
            } else {
                client_.close(ignored);
                if (upstream_) {
                    upstream_->close(ignored);
                }
            }
            deadline_ = Clock::now() + kFarFuture;
        }
    }
}

asio::awaitable<void> Session::run(std::shared_ptr<Session> self) {
    (void)self;
    while (co_await serve_one()) {
    }
    close_upstream();

    // Lingering close: half-close our side, then drain briefly so unread
    // request bytes do not turn our FIN into an RST that destroys the response.
    std::error_code ec;
    if (client_.is_open()) {
        client_.shutdown(tcp::socket::shutdown_send, ec);
        set_deadline(Phase::Client, kLingerTimeout);
        std::size_t drained = 0;
        while (client_.is_open() && drained < 1024 * 1024) {
            auto [rec, n] = co_await client_.async_read_some(asio::buffer(chunk_), use_nothrow);
            if (rec) {
                break;
            }
            drained += n;
        }
    }
    client_.close(ec);
    done_ = true;
    timer_.cancel();
}

asio::awaitable<std::size_t> Session::read_client() {
    // Read into the scratch chunk and append only what arrived; resizing in_
    // by a whole chunk would zero-fill 16 KiB on every read.
    auto [ec, n] = co_await client_.async_read_some(asio::buffer(chunk_), use_nothrow);
    if (ec) {
        co_return 0;
    }
    in_.append(chunk_.data(), n);
    co_return n;
}

asio::awaitable<bool> Session::write_client(std::string_view a, std::string_view b) {
    set_deadline(Phase::Client, srv_.config.client_write_timeout);
    const std::array<asio::const_buffer, 2> bufs{asio::buffer(a.data(), a.size()), asio::buffer(b.data(), b.size())};
    auto [ec, n] = co_await asio::async_write(client_, bufs, use_nothrow);
    (void)n;
    co_return !ec;
}

asio::awaitable<bool> Session::send_local(Clock::time_point t0, int status, std::string body, bool close,
                                          std::string extra_headers, std::string_view content_type, bool head_only) {
    out_.clear();
    out_.append("HTTP/1.1 ");
    out_.append(std::to_string(status));
    out_.push_back(' ');
    out_.append(http::default_reason(status));
    out_.append("\r\nContent-Type: ");
    out_.append(content_type);
    out_.append("\r\nContent-Length: ");
    out_.append(std::to_string(body.size()));
    out_.append("\r\n");
    if (close) {
        out_.append("Connection: close\r\n");
    } else if (!client_http11_) {
        out_.append("Connection: keep-alive\r\n");
    }
    out_.append(extra_headers);
    out_.append("\r\n");
    const bool ok = co_await write_client(out_, head_only ? std::string_view{} : std::string_view{body});
    srv_.metrics.record_request(status, to_micros(Clock::now() - t0), 0, /*proxied=*/false);
    co_return ok;
}

asio::awaitable<bool> Session::serve_one() {
    const auto& cfg = srv_.config;
    http::HeadParser parser(cfg.head_limits);
    http::RequestHead req;

    // ---- 1. request head
    while (true) {
        auto st = http::ParseStatus::NeedMore;
        if (!in_.empty()) {
            st = parser.parse_request(in_, req);
        }
        if (st == http::ParseStatus::Done) {
            break;
        }
        if (st == http::ParseStatus::Error) {
            client_http11_ = true;
            const auto e = parser.error();
            co_await send_local(Clock::now(), status_for(e), std::string(http::to_string(e)) + "\n", true);
            co_return false;
        }
        if (in_.empty() && srv_.stopping.load(std::memory_order_acquire)) {
            co_return false;  // draining: do not wait for another request
        }
        idle_wait_ = in_.empty();
        set_deadline(Phase::Client, idle_wait_ ? cfg.keepalive_timeout : cfg.client_header_timeout);
        const auto n = co_await read_client();
        idle_wait_ = false;
        if (n == 0) {
            co_return false;  // EOF, error, timeout or shutdown
        }
    }

    const auto t0 = Clock::now();
    const std::size_t head_size = parser.head_size();
    client_http11_ = req.is_http11_or_later();
    const bool keep_alive = req.keep_alive() && !srv_.stopping.load(std::memory_order_acquire);

    http::BodyFraming framing;
    if (const auto e = http::request_body_framing(req, framing); e != http::ParseError::None) {
        co_await send_local(t0, status_for(e), std::string(http::to_string(e)) + "\n", true);
        co_return false;
    }
    const bool has_body = framing.kind != http::BodyKind::None;

    // ---- 2. built-in endpoints (never rate limited or proxied)
    const auto path = path_of(req.target);
    if (path == cfg.metrics_path || path == cfg.health_path) {
        const bool close = !keep_alive || has_body;
        const bool is_head = req.method == "HEAD";
        bool ok = false;
        if (req.method != "GET" && !is_head) {
            ok = co_await send_local(t0, 405, "method not allowed\n", close, "Allow: GET, HEAD\r\n");
        } else if (path == cfg.metrics_path) {
            ok = co_await send_local(t0, 200, srv_.metrics_json(), close, {}, "application/json", is_head);
        } else {
            ok = co_await send_local(t0, 200, "ok\n", close, {}, "text/plain; charset=utf-8", is_head);
        }
        if (!ok || close) {
            co_return false;
        }
        in_.erase(0, head_size);
        co_return true;
    }
    if (req.method == "CONNECT") {
        co_await send_local(t0, 501, "CONNECT is not supported\n", true);
        co_return false;
    }
    if (req.target == "*" && req.method != "OPTIONS") {
        co_await send_local(t0, 400, "bad request target\n", true);
        co_return false;
    }

    // ---- 3. rate limiting (per client IP)
    if (const auto decision = srv_.limiter.check(client_ip_); !decision.allowed) {
        srv_.metrics.record_rate_limited();
        const bool close = !keep_alive || has_body;  // body unread -> cannot reuse
        const bool ok = co_await send_local(t0, 429, "rate limit exceeded\n", close,
                                            "Retry-After: " + std::to_string(decision.retry_after_seconds) + "\r\n");
        if (!ok || close) {
            co_return false;
        }
        in_.erase(0, head_size);
        co_return true;
    }

    // ---- 4. request body
    if (framing.kind == http::BodyKind::ContentLength && framing.length > cfg.max_body_bytes) {
        co_await send_local(t0, 413, "request body too large\n", true);
        co_return false;
    }
    if (const auto expect = req.find("expect")) {
        if (!http::iequals(*expect, "100-continue")) {
            co_await send_local(t0, 417, "unsupported expectation\n", true);
            co_return false;
        }
        if (has_body && in_.size() == head_size && client_http11_) {
            if (!co_await write_client("HTTP/1.1 100 Continue\r\n\r\n")) {
                co_return false;
            }
        }
    }
    http::BodyFramer framer(framing);
    std::size_t body_len = framer.consume(std::string_view(in_).substr(head_size));
    while (true) {
        if (framer.failed()) {
            co_await send_local(t0, 400, "malformed request body\n", true);
            co_return false;
        }
        if (framer.bytes_consumed() > cfg.max_body_bytes) {
            co_await send_local(t0, 413, "request body too large\n", true);
            co_return false;
        }
        if (framer.done()) {
            break;
        }
        set_deadline(Phase::Client, cfg.client_header_timeout);
        const auto old = in_.size();
        if (co_await read_client() == 0) {
            co_return false;
        }
        body_len += framer.consume(std::string_view(in_).substr(old));
    }
    const std::string_view body(in_.data() + head_size, body_len);

    // ---- 5. build the upstream request head
    http::RequestHead fwd = req;
    fwd.strip_hop_by_hop();
    fwd.erase("expect");
    if (starts_with_icase(fwd.target, "http://") || starts_with_icase(fwd.target, "https://")) {
        // absolute-form: the authority replaces Host, upstream gets origin-form
        const std::string target = fwd.target;
        const auto auth_start = target.find("://") + 3;
        const auto path_start = target.find_first_of("/?", auth_start);
        const std::string authority = target.substr(auth_start, path_start - auth_start);
        if (path_start == std::string::npos) {
            fwd.target = "/";
        } else if (target[path_start] == '?') {
            fwd.target = "/" + target.substr(path_start);
        } else {
            fwd.target = target.substr(path_start);
        }
        fwd.erase("host");
        fwd.headers.push_back({"Host", authority});
    }
    bool xff_done = false;
    for (auto& h : fwd.headers) {
        if (http::iequals(h.name, "x-forwarded-for")) {
            h.value.append(", ").append(client_ip_);
            xff_done = true;
            break;
        }
    }
    if (!xff_done) {
        fwd.headers.push_back({"X-Forwarded-For", client_ip_});
    }
    if (!fwd.find("x-forwarded-proto")) {
        fwd.headers.push_back({"X-Forwarded-Proto", "http"});
    }
    if (const auto host = req.find("host"); host && !fwd.find("x-forwarded-host")) {
        fwd.headers.push_back({"X-Forwarded-Host", std::string(*host)});
    }
    if (!client_http11_) {
        // HTTP/1.0 clients cannot receive chunked bodies; forwarding as 1.0
        // guarantees the upstream will not use chunked framing.
        fwd.headers.push_back({"Connection", "close"});
    }

    // ---- 6. pick an upstream, with failover
    const bool idempotent = is_idempotent(req.method);
    std::uint64_t exclude = 0;
    bool selected_any = false;
    bool last_timed_out = false;
    upstream_wait_ = {};
    Attempt result{Outcome::Retry, 503, false, false};
    for (std::size_t attempt = 0; attempt < srv_.pool.size(); ++attempt) {
        balancer::Upstream* u = srv_.pool.select(exclude);
        if (u == nullptr) {
            break;
        }
        if (selected_any) {
            srv_.metrics.record_retry();
        }
        selected_any = true;
        exclude |= std::uint64_t{1} << u->index();
        balancer::ActiveRequest active(*u);
        result = co_await try_upstream(*u, fwd, body, idempotent, keep_alive);
        if (result.outcome != Outcome::Retry) {
            break;
        }
        last_timed_out = result.timed_out;
    }

    switch (result.outcome) {
        case Outcome::Done:
            srv_.metrics.record_request(result.status, to_micros(Clock::now() - t0), to_micros(upstream_wait_), true);
            if (result.close_client) {
                co_return false;
            }
            break;
        case Outcome::Broken:
            srv_.metrics.record_request(result.status, to_micros(Clock::now() - t0), to_micros(upstream_wait_), true);
            co_return false;
        case Outcome::Retry:
        case Outcome::Fail: {
            int status = 502;
            std::string msg = "bad gateway\n";
            if (!selected_any) {
                status = 503;
                msg = "no upstream available\n";
            } else if (result.outcome == Outcome::Fail ? result.status == 504 : last_timed_out) {
                status = 504;
                msg = "upstream timed out\n";
            }
            const bool close = !keep_alive;
            if (!co_await send_local(t0, status, std::move(msg), close) || close) {
                co_return false;
            }
            break;
        }
    }
    in_.erase(0, head_size + body_len);
    co_return true;
}

asio::awaitable<Session::Attempt> Session::try_upstream(balancer::Upstream& u, http::RequestHead& fwd,
                                                         std::string_view body, bool idempotent,
                                                         bool client_keep_alive) {
    const auto& cfg = srv_.config;

    req_head_.clear();
    const bool add_host = !fwd.find("host").has_value();
    if (add_host) {
        fwd.headers.push_back({"Host", u.address()});
    }
    http::serialize(fwd, req_head_);
    if (add_host) {
        fwd.headers.pop_back();
    }

    bool sent_to_client = false;  // interim (1xx) responses already relayed
    for (int conn_try = 0; conn_try < 2; ++conn_try) {
        close_upstream();
        bool reused = false;
        if (conn_try == 0) {
            if (auto idle = u.take_idle()) {
                upstream_.emplace(std::move(*idle));
                reused = true;
            }
        }
        if (!upstream_) {
            upstream_.emplace(srv_.io);
            upstream_timed_out_ = false;
            set_deadline(Phase::Upstream, cfg.connect_timeout);
            const auto c0 = Clock::now();
            auto [cec] = co_await upstream_->async_connect(u.endpoint(), use_nothrow);
            upstream_wait_ += Clock::now() - c0;
            if (cec) {
                const bool timed_out = upstream_timed_out_;
                close_upstream();
                mark_failure(u);
                // The request was never sent, so any method may be retried.
                co_return Attempt{Outcome::Retry, timed_out ? 504 : 502, false, timed_out};
            }
            std::error_code ec;
            upstream_->set_option(tcp::no_delay(true), ec);
        }

        // ---- send the request
        upstream_timed_out_ = false;
        set_deadline(Phase::Upstream, cfg.upstream_timeout);
        const std::array<asio::const_buffer, 2> bufs{asio::buffer(req_head_),
                                                     asio::buffer(body.data(), body.size())};
        auto [wec, written] = co_await asio::async_write(*upstream_, bufs, use_nothrow);
        if (wec) {
            const bool timed_out = upstream_timed_out_;
            close_upstream();
            const bool replay_safe = idempotent || written == 0;
            if (reused && !timed_out && replay_safe) {
                continue;  // stale keep-alive connection: retry on a fresh one
            }
            mark_failure(u);
            co_return Attempt{replay_safe ? Outcome::Retry : Outcome::Fail, timed_out ? 504 : 502, false, timed_out};
        }

        // ---- read the response head (relaying any 1xx interim responses)
        ubuf_.clear();
        http::HeadParser hp(cfg.head_limits);
        http::ResponseHead resp;
        bool got_head = false;
        bool stale = false;
        std::size_t received = 0;
        while (true) {
            auto st = http::ParseStatus::NeedMore;
            if (!ubuf_.empty()) {
                st = hp.parse_response(ubuf_, resp);
            }
            if (st == http::ParseStatus::Error) {
                break;
            }
            if (st == http::ParseStatus::Done) {
                if (resp.status >= 200) {
                    got_head = true;
                    break;
                }
                if (resp.status == 101) {
                    break;  // we never forward Upgrade, so 101 is a protocol error
                }
                if (client_http11_) {
                    resp.strip_hop_by_hop();
                    resp.version_major = 1;
                    resp.version_minor = 1;
                    out_.clear();
                    http::serialize(resp, out_);
                    if (!co_await write_client(out_)) {
                        close_upstream();
                        co_return Attempt{Outcome::Broken, resp.status, true, false};
                    }
                    sent_to_client = true;
                }
                ubuf_.erase(0, hp.head_size());
                hp.reset();
                continue;
            }
            set_deadline(Phase::Upstream, cfg.upstream_timeout);
            const auto r0 = Clock::now();
            auto [rec, n] = co_await upstream_->async_read_some(asio::buffer(chunk_), use_nothrow);
            upstream_wait_ += Clock::now() - r0;
            if (!rec) {
                ubuf_.append(chunk_.data(), n);
            }
            if (rec) {
                stale = reused && received == 0 && !upstream_timed_out_;
                break;
            }
            received += n;
        }
        if (!got_head) {
            const bool timed_out = upstream_timed_out_;
            close_upstream();
            if (stale && !sent_to_client) {
                if (idempotent) {
                    continue;  // pooled connection was closed by the upstream
                }
                co_return Attempt{Outcome::Fail, 502, false, false};
            }
            mark_failure(u);
            if (sent_to_client) {
                co_return Attempt{Outcome::Broken, 502, true, timed_out};
            }
            co_return Attempt{idempotent ? Outcome::Retry : Outcome::Fail, timed_out ? 504 : 502, false, timed_out};
        }

        // ---- relay the final response
        http::BodyFraming framing;
        if (http::response_body_framing(resp, fwd.method, framing) != http::ParseError::None) {
            close_upstream();
            mark_failure(u);
            co_return Attempt{sent_to_client ? Outcome::Broken : Outcome::Fail, 502, sent_to_client, false};
        }
        const int status = resp.status;
        const bool upstream_reusable =
            resp.keep_alive() && fwd.is_http11_or_later() && framing.kind != http::BodyKind::UntilClose;
        const bool close_client = !client_keep_alive || framing.kind == http::BodyKind::UntilClose ||
                                  srv_.stopping.load(std::memory_order_acquire);
        const std::size_t head_size = hp.head_size();

        resp.strip_hop_by_hop();
        resp.version_major = 1;
        resp.version_minor = 1;
        if (close_client) {
            resp.headers.push_back({"Connection", "close"});
        } else if (!client_http11_) {
            resp.headers.push_back({"Connection", "keep-alive"});
        }
        out_.clear();
        http::serialize(resp, out_);

        http::BodyFramer framer(framing);
        const std::string_view after_head = std::string_view(ubuf_).substr(head_size);
        const std::size_t first = framer.consume(after_head);
        std::size_t leftover = after_head.size() - first;
        if (framer.failed()) {
            close_upstream();
            mark_failure(u);
            co_return Attempt{sent_to_client ? Outcome::Broken : Outcome::Fail, 502, sent_to_client, false};
        }
        if (!co_await write_client(out_, after_head.substr(0, first))) {
            close_upstream();
            co_return Attempt{Outcome::Broken, status, true, false};
        }
        while (!framer.done()) {
            set_deadline(Phase::Upstream, cfg.upstream_timeout);
            const auto r0 = Clock::now();
            auto [rec, n] = co_await upstream_->async_read_some(asio::buffer(chunk_), use_nothrow);
            upstream_wait_ += Clock::now() - r0;
            if (rec) {
                if (rec == asio::error::eof) {
                    framer.on_eof();
                    if (framer.done()) {
                        break;
                    }
                }
                const bool timed_out = upstream_timed_out_;
                close_upstream();
                mark_failure(u);
                co_return Attempt{Outcome::Broken, status, true, timed_out};
            }
            const std::string_view data(chunk_.data(), n);
            const std::size_t used = framer.consume(data);
            if (framer.failed()) {
                close_upstream();
                mark_failure(u);
                co_return Attempt{Outcome::Broken, status, true, false};
            }
            leftover += n - used;
            if (used != 0 && !co_await write_client(data.substr(0, used))) {
                close_upstream();
                co_return Attempt{Outcome::Broken, status, true, false};
            }
        }

        // Gateway-class errors from the upstream count against its breaker.
        if (status == 502 || status == 503 || status == 504) {
            mark_failure(u);
        } else {
            u.breaker().record_success();
        }
        if (upstream_reusable && leftover == 0 && upstream_) {
            u.return_idle(std::move(*upstream_));
            upstream_.reset();
        } else {
            close_upstream();
        }
        co_return Attempt{Outcome::Done, status, close_client, false};
    }
    co_return Attempt{Outcome::Fail, 502, false, false};
}

}  // namespace detail

// ============================================================ server control

asio::awaitable<void> ProxyServer::Impl::accept_loop() {
    while (!stopping.load(std::memory_order_acquire)) {
        tcp::socket socket(asio::make_strand(io));
        auto [ec] = co_await acceptor.async_accept(socket, use_nothrow);
        if (ec) {
            if (stopping.load(std::memory_order_acquire) || ec == asio::error::operation_aborted ||
                !acceptor.is_open()) {
                break;
            }
            // Transient failure (e.g. EMFILE): back off briefly instead of spinning.
            asio::steady_timer backoff(co_await asio::this_coro::executor, 10ms);
            co_await backoff.async_wait(use_nothrow);
            continue;
        }
        std::error_code oec;
        socket.set_option(tcp::no_delay(true), oec);
        std::make_shared<Session>(*this, std::move(socket))->start();
    }
}

asio::awaitable<void> ProxyServer::Impl::drain() {
    asio::steady_timer timer(io);
    const auto deadline = Clock::now() + config.drain_timeout;
    while (live_sessions.load(std::memory_order_acquire) > 0 && Clock::now() < deadline) {
        timer.expires_after(10ms);
        co_await timer.async_wait(use_nothrow);
    }
    io.stop();
}

void ProxyServer::Impl::begin_shutdown() {
    if (stopping.exchange(true, std::memory_order_acq_rel)) {
        return;
    }
    asio::post(control_strand, [this] {
        std::error_code ec;
        acceptor.close(ec);
        if (signals) {
            signals->cancel(ec);
        }
    });
    pool.stop_health_checks();

    std::vector<std::shared_ptr<Session>> sessions;
    {
        std::lock_guard lock(registry_mutex);
        sessions.reserve(registry.size());
        for (auto& [ptr, weak] : registry) {
            if (auto s = weak.lock()) {
                sessions.push_back(std::move(s));
            }
        }
    }
    for (auto& s : sessions) {
        auto ex = s->executor();
        asio::post(ex, [s = std::move(s)] { s->begin_shutdown(); });
    }
    asio::co_spawn(io, drain(), [](std::exception_ptr e) { log_exception(e, "drain"); });
}

// ============================================================== ProxyServer

ProxyServer::ProxyServer(ProxyConfig config) : impl_(std::make_unique<Impl>(std::move(config))) {
    if (impl_->pool.size() == 0) {
        throw std::invalid_argument("at least one upstream is required");
    }
}

ProxyServer::~ProxyServer() {
    if (impl_->started.load()) {
        stop();
    }
    // Everything bound to the io_context must be destroyed before it: drop
    // health-check state and pooled keep-alive sockets now.
    impl_->pool.release_health_checks();
    for (std::size_t i = 0; i < impl_->pool.size(); ++i) {
        impl_->pool.at(i).clear_idle();
    }
}

void ProxyServer::start() {
    if (impl_->started.exchange(true)) {
        throw std::logic_error("ProxyServer::start called twice");
    }
    auto& im = *impl_;
    const tcp::endpoint ep(asio::ip::make_address(im.config.listen_address), im.config.listen_port);
    im.acceptor.open(ep.protocol());
    im.acceptor.set_option(tcp::acceptor::reuse_address(true));
    im.acceptor.bind(ep);
    im.acceptor.listen(im.config.listen_backlog);
    im.bound_port = im.acceptor.local_endpoint().port();

    asio::co_spawn(im.control_strand, im.accept_loop(), [](std::exception_ptr e) { log_exception(e, "accept"); });
    if (im.config.handle_signals) {
        im.signals.emplace(im.control_strand, SIGINT, SIGTERM);
        im.signals->async_wait([&im](const std::error_code& ec, int /*signo*/) {
            if (!ec) {
                im.begin_shutdown();
            }
        });
    }
    im.pool.start_health_checks(im.io);

    const std::size_t n = Impl::effective_threads(im.config);
    im.threads.reserve(n);
    for (std::size_t i = 0; i < n; ++i) {
        im.threads.emplace_back([&im] {
            while (true) {
                try {
                    im.io.run();
                    break;
                } catch (const std::exception& e) {
                    std::fprintf(stderr, "sentinel: worker exception: %s\n", e.what());
                }
            }
        });
    }
}

void ProxyServer::shutdown() {
    if (impl_->started.load()) {
        impl_->begin_shutdown();
    }
}

void ProxyServer::wait() {
    std::lock_guard lock(impl_->join_mutex);
    for (auto& t : impl_->threads) {
        if (t.joinable()) {
            t.join();
        }
    }
    impl_->threads.clear();
}

void ProxyServer::stop() {
    shutdown();
    wait();
}

std::uint16_t ProxyServer::port() const noexcept { return impl_->bound_port; }
bool ProxyServer::stopping() const noexcept { return impl_->stopping.load(); }
const ProxyConfig& ProxyServer::config() const noexcept { return impl_->config; }
metrics::Metrics& ProxyServer::metrics() noexcept { return impl_->metrics; }
balancer::UpstreamPool& ProxyServer::pool() noexcept { return impl_->pool; }
resilience::RateLimiter& ProxyServer::rate_limiter() noexcept { return impl_->limiter; }
std::string ProxyServer::metrics_json() const { return impl_->metrics_json(); }

}  // namespace sentinel::proxy
