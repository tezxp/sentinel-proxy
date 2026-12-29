// In-process mock HTTP/1.1 upstream built on Asio, used by the integration
// tests and the benchmark. stop() kills the server abruptly (listener and all
// open connections), which is how tests simulate an upstream crash; start()
// can bring it back on the same port.
//
// Routes:
//   GET /health            200 "ok" (503 when set_healthy(false))
//   *   /slow?ms=N         waits N ms, then answers like the default route
//   *   /echo              echoes the raw request body
//   GET /chunked           chunked response "hello, world"
//   GET /close             body delimited by connection close
//   GET /status/NNN        responds with status NNN
//   GET /headers           body lists the received request headers
//   *   (anything else)    200 "upstream=<name>"
#pragma once

#include <asio/as_tuple.hpp>
#include <asio/co_spawn.hpp>
#include <asio/detached.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/steady_timer.hpp>
#include <asio/strand.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/write.hpp>

#include <atomic>
#include <charconv>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "sentinel/http/http_parser.hpp"

namespace sentinel::testing {

class MockUpstream {
public:
    explicit MockUpstream(std::string name, std::size_t threads = 1) : name_(std::move(name)), threads_(threads) {}
    ~MockUpstream() { stop(); }

    MockUpstream(const MockUpstream&) = delete;
    MockUpstream& operator=(const MockUpstream&) = delete;

    void start() {
        if (rt_) {
            return;
        }
        rt_ = std::make_unique<Runtime>(static_cast<int>(threads_));
        using asio::ip::tcp;
        tcp::acceptor acceptor(rt_->io);
        const tcp::endpoint ep(asio::ip::make_address("127.0.0.1"), port_);
        acceptor.open(ep.protocol());
        acceptor.set_option(tcp::acceptor::reuse_address(true));
        acceptor.bind(ep);
        acceptor.listen(1024);
        port_ = acceptor.local_endpoint().port();
        asio::co_spawn(rt_->io, accept_loop(std::move(acceptor)), asio::detached);
        for (std::size_t i = 0; i < threads_; ++i) {
            rt_->threads.emplace_back([io = &rt_->io] { io->run(); });
        }
    }

    // Abrupt crash: stop the event loop and destroy every socket.
    void stop() {
        if (!rt_) {
            return;
        }
        rt_->io.stop();
        for (auto& t : rt_->threads) {
            t.join();
        }
        rt_.reset();
    }

    [[nodiscard]] std::uint16_t port() const noexcept { return port_; }
    [[nodiscard]] const std::string& name() const noexcept { return name_; }
    [[nodiscard]] std::uint64_t served() const noexcept { return served_.load(); }
    void set_healthy(bool h) noexcept { healthy_.store(h); }

private:
    using tcp = asio::ip::tcp;
    static constexpr auto use_nothrow = asio::as_tuple(asio::use_awaitable);

    struct Runtime {
        explicit Runtime(int hint) : io(hint) {}
        asio::io_context io;
        std::vector<std::thread> threads;
    };

    asio::awaitable<void> accept_loop(tcp::acceptor acceptor) {
        while (true) {
            tcp::socket socket(asio::make_strand(acceptor.get_executor()));
            auto [ec] = co_await acceptor.async_accept(socket, use_nothrow);
            if (ec) {
                co_return;
            }
            std::error_code oec;
            socket.set_option(tcp::no_delay(true), oec);
            auto ex = socket.get_executor();
            asio::co_spawn(ex, serve(std::move(socket)), asio::detached);
        }
    }

    static std::string make_response(int status, std::string_view body, std::string_view extra = {}) {
        std::string r = "HTTP/1.1 " + std::to_string(status) + " " + std::string(http::default_reason(status)) +
                        "\r\nContent-Length: " + std::to_string(body.size()) + "\r\n";
        r.append(extra);
        r.append("\r\n");
        r.append(body);
        return r;
    }

    asio::awaitable<void> serve(tcp::socket socket) {
        std::string buf;
        char tmp[16384];
        while (true) {
            http::HeadParser parser;
            http::RequestHead req;
            http::ParseStatus st = http::ParseStatus::NeedMore;
            while ((st = buf.empty() ? http::ParseStatus::NeedMore : parser.parse_request(buf, req)) ==
                   http::ParseStatus::NeedMore) {
                auto [ec, n] = co_await socket.async_read_some(asio::buffer(tmp), use_nothrow);
                if (ec) {
                    co_return;
                }
                buf.append(tmp, n);
            }
            if (st == http::ParseStatus::Error) {
                const auto r = make_response(400, "bad request\n", "Connection: close\r\n");
                co_await asio::async_write(socket, asio::buffer(r), use_nothrow);
                co_return;
            }
            const auto head_size = parser.head_size();
            http::BodyFraming framing;
            if (http::request_body_framing(req, framing) != http::ParseError::None) {
                co_return;
            }
            http::BodyFramer framer(framing);
            std::size_t body_len = framer.consume(std::string_view(buf).substr(head_size));
            while (!framer.done()) {
                auto [ec, n] = co_await socket.async_read_some(asio::buffer(tmp), use_nothrow);
                if (ec || framer.failed()) {
                    co_return;
                }
                const auto old = buf.size();
                buf.append(tmp, n);
                body_len += framer.consume(std::string_view(buf).substr(old));
            }
            const std::string body = buf.substr(head_size, body_len);
            buf.erase(0, head_size + body_len);
            served_.fetch_add(1);

            const std::string_view target = req.target;
            const std::string_view path = target.substr(0, target.find('?'));
            const std::string ident = "X-Upstream: " + name_ + "\r\n";
            std::string response;
            bool close_after = !req.keep_alive();

            if (path == "/slow") {
                int ms = 0;
                const auto pos = target.find("ms=");
                if (pos != std::string_view::npos) {
                    const auto v = target.substr(pos + 3);
                    (void)std::from_chars(v.data(), v.data() + v.size(), ms);
                }
                asio::steady_timer t(socket.get_executor(), std::chrono::milliseconds(ms));
                co_await t.async_wait(use_nothrow);
            }

            if (path == "/health") {
                response = healthy_.load() ? make_response(200, "ok", ident) : make_response(503, "down", ident);
            } else if (path == "/echo") {
                response = make_response(200, body, ident);
            } else if (path == "/chunked") {
                response = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n" + ident +
                           "\r\n7\r\nhello, \r\n5\r\nworld\r\n0\r\nX-Trailer: yes\r\n\r\n";
            } else if (path == "/close") {
                response = "HTTP/1.1 200 OK\r\nConnection: close\r\n" + ident + "\r\nuntil-close body";
                close_after = true;
            } else if (path.starts_with("/status/")) {
                int code = 200;
                const auto v = path.substr(8);
                (void)std::from_chars(v.data(), v.data() + v.size(), code);
                response = make_response(code, "status " + std::to_string(code), ident);
            } else if (path == "/headers") {
                std::string listing;
                for (const auto& h : req.headers) {
                    listing.append(h.name).append(": ").append(h.value).append("\n");
                }
                response = make_response(200, listing, ident);
            } else {
                response = make_response(200, "upstream=" + name_, ident);
            }
            if (close_after && path != "/close") {
                response.insert(response.find("\r\n") + 2, "Connection: close\r\n");
            }
            auto [wec, wn] = co_await asio::async_write(socket, asio::buffer(response), use_nothrow);
            (void)wn;
            if (wec || close_after) {
                std::error_code ec;
                socket.shutdown(tcp::socket::shutdown_both, ec);
                co_return;
            }
        }
    }

    std::string name_;
    std::size_t threads_;
    std::uint16_t port_ = 0;
    std::atomic<std::uint64_t> served_{0};
    std::atomic<bool> healthy_{true};
    std::unique_ptr<Runtime> rt_;
};

}  // namespace sentinel::testing
