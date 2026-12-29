// Minimal blocking HTTP/1.1 client over POSIX sockets, used by the tests and
// the benchmark. Uses SO_RCVTIMEO/SO_SNDTIMEO so a misbehaving server can never
// hang a test forever.
#pragma once

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstring>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "sentinel/http/http_parser.hpp"

namespace sentinel::testing {

struct Response {
    int status = 0;
    http::ResponseHead head;
    std::string body;      // de-chunked body
    std::string raw_body;  // body exactly as received on the wire

    [[nodiscard]] std::optional<std::string> header(std::string_view name) const {
        if (auto v = head.find(name)) {
            return std::string(*v);
        }
        return std::nullopt;
    }
};

class HttpClient {
public:
    explicit HttpClient(std::uint16_t port, std::chrono::milliseconds timeout = std::chrono::seconds(10))
        : port_(port), timeout_(timeout) {}
    ~HttpClient() { close(); }

    HttpClient(const HttpClient&) = delete;
    HttpClient& operator=(const HttpClient&) = delete;

    void connect() {
        close();
        fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        if (fd_ < 0) {
            throw std::runtime_error("socket() failed");
        }
        timeval tv{};
        tv.tv_sec = static_cast<time_t>(timeout_.count() / 1000);
        tv.tv_usec = static_cast<suseconds_t>((timeout_.count() % 1000) * 1000);
        ::setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
        ::setsockopt(fd_, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
        int one = 1;
        ::setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port_);
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        if (::connect(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof addr) != 0) {
            const int err = errno;
            close();
            throw std::runtime_error(std::string("connect() failed: ") + std::strerror(err));
        }
        buf_.clear();
    }

    [[nodiscard]] bool connected() const noexcept { return fd_ >= 0; }

    void close() noexcept {
        if (fd_ >= 0) {
            ::close(fd_);
            fd_ = -1;
        }
        buf_.clear();
    }

    void send_raw(std::string_view data) {
        if (!connected()) {
            connect();
        }
        while (!data.empty()) {
            const auto n = ::send(fd_, data.data(), data.size(), MSG_NOSIGNAL);
            if (n <= 0) {
                if (n < 0 && errno == EINTR) {
                    continue;
                }
                throw std::runtime_error("send() failed");
            }
            data.remove_prefix(static_cast<std::size_t>(n));
        }
    }

    // Reads exactly one response head (including 1xx interim heads) and
    // leaves any following bytes buffered.
    http::ResponseHead read_head() {
        http::HeadParser parser;
        http::ResponseHead head;
        while (true) {
            const auto st = buf_.empty() ? http::ParseStatus::NeedMore : parser.parse_response(buf_, head);
            if (st == http::ParseStatus::Error) {
                throw std::runtime_error("malformed response head");
            }
            if (st == http::ParseStatus::Done) {
                buf_.erase(0, parser.head_size());
                return head;
            }
            if (!fill()) {
                throw std::runtime_error("connection closed before response head");
            }
        }
    }

    // Returns true if the peer has closed the connection (reads until EOF or
    // timeout, discarding data).
    bool wait_for_close() {
        try {
            while (fill()) {
                buf_.clear();
            }
            return true;
        } catch (const std::exception&) {
            return false;
        }
    }

    // Reads one complete response. Closes the connection if the server asked
    // for it (or framed the body by closing).
    Response read_response(std::string_view request_method = "GET") {
        Response r;
        http::HeadParser parser;
        while (true) {
            const auto st = buf_.empty() ? http::ParseStatus::NeedMore : parser.parse_response(buf_, r.head);
            if (st == http::ParseStatus::Error) {
                throw std::runtime_error("malformed response head");
            }
            if (st == http::ParseStatus::Done) {
                if (r.head.status >= 100 && r.head.status < 200) {  // skip interim responses
                    buf_.erase(0, parser.head_size());
                    parser.reset();
                    continue;
                }
                break;
            }
            if (!fill()) {
                throw std::runtime_error("connection closed before response head");
            }
        }
        r.status = r.head.status;
        buf_.erase(0, parser.head_size());

        http::BodyFraming framing;
        if (http::response_body_framing(r.head, request_method, framing) != http::ParseError::None) {
            throw std::runtime_error("bad response framing");
        }
        http::BodyFramer framer(framing);
        while (true) {
            const auto used = framer.consume(buf_);
            r.raw_body.append(buf_, 0, used);
            buf_.erase(0, used);
            if (framer.failed()) {
                throw std::runtime_error("bad response body");
            }
            if (framer.done()) {
                break;
            }
            if (!fill()) {
                framer.on_eof();
                if (!framer.done()) {
                    throw std::runtime_error("connection closed mid-body");
                }
                break;
            }
        }
        r.body = framing.kind == http::BodyKind::Chunked ? dechunk(r.raw_body) : r.raw_body;
        if (!r.head.keep_alive() || framing.kind == http::BodyKind::UntilClose) {
            close();
        }
        return r;
    }

    Response request(std::string_view method, std::string_view target, std::string_view body = {},
                     const std::vector<std::pair<std::string, std::string>>& headers = {}) {
        std::string req;
        req.reserve(256 + body.size());
        req.append(method).append(" ").append(target).append(" HTTP/1.1\r\nHost: 127.0.0.1\r\n");
        for (const auto& [k, v] : headers) {
            req.append(k).append(": ").append(v).append("\r\n");
        }
        if (!body.empty() || method == "POST" || method == "PUT") {
            req.append("Content-Length: ").append(std::to_string(body.size())).append("\r\n");
        }
        req.append("\r\n").append(body);

        // Deliberately no client-side retry: a dropped request must surface as
        // a test failure, never be papered over.
        try {
            send_raw(req);
            return read_response(method);
        } catch (...) {
            close();
            throw;
        }
    }

    Response get(std::string_view target, const std::vector<std::pair<std::string, std::string>>& headers = {}) {
        return request("GET", target, {}, headers);
    }

    static std::string dechunk(std::string_view raw) {
        std::string out;
        while (!raw.empty()) {
            const auto eol = raw.find("\r\n");
            if (eol == std::string_view::npos) {
                break;
            }
            const auto size = std::stoul(std::string(raw.substr(0, eol)), nullptr, 16);
            raw.remove_prefix(eol + 2);
            if (size == 0) {
                break;
            }
            out.append(raw.substr(0, size));
            raw.remove_prefix(std::min(raw.size(), size + 2));
        }
        return out;
    }

private:
    bool fill() {
        char tmp[16384];
        while (true) {
            const auto n = ::recv(fd_, tmp, sizeof tmp, 0);
            if (n > 0) {
                buf_.append(tmp, static_cast<std::size_t>(n));
                return true;
            }
            if (n == 0) {
                return false;
            }
            if (errno == EINTR) {
                continue;
            }
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                throw std::runtime_error("recv() timed out");
            }
            return false;
        }
    }

    std::uint16_t port_;
    std::chrono::milliseconds timeout_;
    int fd_ = -1;
    std::string buf_;
};

}  // namespace sentinel::testing
