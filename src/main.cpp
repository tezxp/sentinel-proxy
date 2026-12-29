// sentinel_proxy command-line entry point.
#include <charconv>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <string>
#include <string_view>
#include <vector>

#include "sentinel/proxy/proxy_server.hpp"

namespace {

using sentinel::balancer::BalanceStrategy;
using sentinel::balancer::UpstreamConfig;
using sentinel::proxy::ProxyConfig;

void usage(const char* argv0) {
    std::printf(
        "Usage: %s --upstream HOST:PORT[=NAME] [--upstream ...] [options]\n"
        "\n"
        "Listener\n"
        "  --listen HOST:PORT            listen address (default 0.0.0.0:8080)\n"
        "  --threads N                   worker threads (default: hardware concurrency)\n"
        "Load balancing\n"
        "  --strategy rr|lc              round-robin or least-connections (default rr)\n"
        "  --health-path PATH            active health check path (default /health)\n"
        "  --health-interval-ms MS       health check interval; 0 disables (default 0)\n"
        "  --health-timeout-ms MS        health check timeout (default 1000)\n"
        "Rate limiting (per client IP, sliding window)\n"
        "  --rate-limit N                requests per window; 0 disables (default 100)\n"
        "  --rate-window-ms MS           window length (default 1000)\n"
        "Circuit breaker (per upstream)\n"
        "  --cb-failures K               consecutive failures to open (default 5)\n"
        "  --cb-failure-rate R           failure ratio to open, 0 disables (default 0.5)\n"
        "  --cb-min-requests N           samples before the ratio applies (default 20)\n"
        "  --cb-cooldown-ms MS           OPEN -> HALF_OPEN delay (default 5000)\n"
        "Timeouts and limits\n"
        "  --connect-timeout-ms MS       upstream connect timeout (default 2000)\n"
        "  --upstream-timeout-ms MS      upstream read/write timeout (default 30000)\n"
        "  --keepalive-timeout-ms MS     idle client keep-alive timeout (default 60000)\n"
        "  --max-body-bytes N            max buffered request body (default 8388608)\n"
        "\n"
        "Metrics: GET /_sentinel/metrics   Health: GET /_sentinel/health\n",
        argv0);
}

template <typename T>
bool parse_number(std::string_view s, T& out) {
    const auto [ptr, ec] = std::from_chars(s.data(), s.data() + s.size(), out);
    return ec == std::errc{} && ptr == s.data() + s.size();
}

bool parse_double(const std::string& s, double& out) {
    try {
        std::size_t pos = 0;
        out = std::stod(s, &pos);
        return pos == s.size();
    } catch (const std::exception&) {
        return false;
    }
}

// Accepts "host:port" and "[v6]:port".
bool parse_host_port(std::string_view s, std::string& host, std::uint16_t& port) {
    std::string_view h;
    std::string_view p;
    if (!s.empty() && s.front() == '[') {
        const auto close = s.find(']');
        if (close == std::string_view::npos || close + 1 >= s.size() || s[close + 1] != ':') {
            return false;
        }
        h = s.substr(1, close - 1);
        p = s.substr(close + 2);
    } else {
        const auto colon = s.rfind(':');
        if (colon == std::string_view::npos) {
            return false;
        }
        h = s.substr(0, colon);
        p = s.substr(colon + 1);
    }
    if (h.empty()) {
        return false;
    }
    host.assign(h);
    return parse_number(p, port);
}

}  // namespace

int main(int argc, char** argv) {
    ProxyConfig cfg;
    cfg.handle_signals = true;

    std::vector<std::string> args(argv + 1, argv + argc);
    auto fail = [&](const std::string& msg) {
        std::fprintf(stderr, "error: %s\n\n", msg.c_str());
        usage(argv[0]);
        return EXIT_FAILURE;
    };

    for (std::size_t i = 0; i < args.size(); ++i) {
        const std::string& flag = args[i];
        if (flag == "-h" || flag == "--help") {
            usage(argv[0]);
            return EXIT_SUCCESS;
        }
        if (i + 1 >= args.size()) {
            return fail("missing value for " + flag);
        }
        const std::string& v = args[++i];
        bool ok = true;
        std::uint64_t ms = 0;
        if (flag == "--listen") {
            ok = parse_host_port(v, cfg.listen_address, cfg.listen_port);
        } else if (flag == "--upstream") {
            UpstreamConfig u;
            const auto eq = v.find('=');
            ok = parse_host_port(std::string_view(v).substr(0, eq), u.host, u.port);
            if (eq != std::string::npos) {
                u.name = v.substr(eq + 1);
            }
            cfg.upstreams.push_back(std::move(u));
        } else if (flag == "--threads") {
            ok = parse_number(v, cfg.threads);
        } else if (flag == "--strategy") {
            if (v == "rr" || v == "round-robin") {
                cfg.strategy = BalanceStrategy::RoundRobin;
            } else if (v == "lc" || v == "least-connections") {
                cfg.strategy = BalanceStrategy::LeastConnections;
            } else {
                ok = false;
            }
        } else if (flag == "--health-path") {
            cfg.health.path = v;
        } else if (flag == "--health-interval-ms") {
            ok = parse_number(v, ms);
            cfg.health.enabled = ms > 0;
            cfg.health.interval = std::chrono::milliseconds(ms);
        } else if (flag == "--health-timeout-ms") {
            ok = parse_number(v, ms);
            cfg.health.timeout = std::chrono::milliseconds(ms);
        } else if (flag == "--rate-limit") {
            ok = parse_number(v, cfg.rate_limit.limit);
        } else if (flag == "--rate-window-ms") {
            ok = parse_number(v, ms) && ms > 0;
            cfg.rate_limit.window = std::chrono::milliseconds(ms);
        } else if (flag == "--cb-failures") {
            ok = parse_number(v, cfg.breaker.consecutive_failures);
        } else if (flag == "--cb-failure-rate") {
            ok = parse_double(v, cfg.breaker.failure_rate_threshold) && cfg.breaker.failure_rate_threshold >= 0.0 &&
                 cfg.breaker.failure_rate_threshold <= 1.0;
        } else if (flag == "--cb-min-requests") {
            ok = parse_number(v, cfg.breaker.min_requests);
        } else if (flag == "--cb-cooldown-ms") {
            ok = parse_number(v, ms);
            cfg.breaker.cooldown = std::chrono::milliseconds(ms);
        } else if (flag == "--connect-timeout-ms") {
            ok = parse_number(v, ms) && ms > 0;
            cfg.connect_timeout = std::chrono::milliseconds(ms);
        } else if (flag == "--upstream-timeout-ms") {
            ok = parse_number(v, ms) && ms > 0;
            cfg.upstream_timeout = std::chrono::milliseconds(ms);
        } else if (flag == "--keepalive-timeout-ms") {
            ok = parse_number(v, ms) && ms > 0;
            cfg.keepalive_timeout = std::chrono::milliseconds(ms);
        } else if (flag == "--max-body-bytes") {
            ok = parse_number(v, cfg.max_body_bytes);
        } else {
            return fail("unknown option " + flag);
        }
        if (!ok) {
            return fail("invalid value '" + v + "' for " + flag);
        }
    }
    if (cfg.upstreams.empty()) {
        return fail("at least one --upstream is required");
    }

    try {
        sentinel::proxy::ProxyServer server(cfg);
        server.start();
        std::fprintf(stderr, "sentinel: listening on %s:%u with %zu upstream(s)\n", cfg.listen_address.c_str(),
                     static_cast<unsigned>(server.port()), cfg.upstreams.size());
        server.wait();
        std::fprintf(stderr, "sentinel: shut down cleanly\n");
    } catch (const std::exception& e) {
        std::fprintf(stderr, "sentinel: fatal: %s\n", e.what());
        return EXIT_FAILURE;
    }
    return EXIT_SUCCESS;
}
