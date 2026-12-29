// Closed-loop HTTP load benchmark: direct-to-upstream baseline vs. through
// SentinelProxy, at several client concurrency levels.
//
// Everything runs in this process on loopback: one mock upstream, one proxy
// in front of it, and N blocking keep-alive client threads. Each client sends
// a request, waits for the full response, records the latency and repeats.
// Results therefore include client, proxy and upstream CPU contention on the
// same machine; compare the two modes, not the absolute numbers, across hosts.
#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "sentinel/proxy/proxy_server.hpp"
#include "support/http_client.hpp"
#include "support/mock_upstream.hpp"

namespace {

using Clock = std::chrono::steady_clock;
namespace st = sentinel::testing;

struct Options {
    std::vector<int> concurrency{1, 4, 8, 16};
    std::chrono::milliseconds duration{3000};
    std::chrono::milliseconds warmup{500};
    std::size_t proxy_threads = 0;  // 0 = hardware concurrency
    std::size_t upstream_threads = 0;
    bool markdown = false;
};

struct Result {
    double rps = 0;
    double p50_us = 0;
    double p95_us = 0;
    double p99_us = 0;
    std::uint64_t requests = 0;
    std::uint64_t errors = 0;
};

double percentile_us(const std::vector<std::uint64_t>& sorted_ns, double q) {
    if (sorted_ns.empty()) {
        return 0;
    }
    auto idx = static_cast<std::size_t>(std::ceil(q * static_cast<double>(sorted_ns.size())));
    idx = std::clamp<std::size_t>(idx, 1, sorted_ns.size()) - 1;
    return static_cast<double>(sorted_ns[idx]) / 1000.0;
}

Result run_load(std::uint16_t port, int clients, const Options& opt) {
    std::atomic<bool> measuring{false};
    std::atomic<bool> stop{false};
    std::atomic<std::uint64_t> errors{0};
    std::vector<std::vector<std::uint64_t>> per_thread(static_cast<std::size_t>(clients));
    std::vector<std::thread> threads;
    for (int t = 0; t < clients; ++t) {
        threads.emplace_back([&, t] {
            auto& lat = per_thread[static_cast<std::size_t>(t)];
            lat.reserve(1 << 18);
            st::HttpClient c(port);
            while (!stop.load(std::memory_order_relaxed)) {
                const auto t0 = Clock::now();
                try {
                    const auto r = c.get("/");
                    if (r.status != 200) {
                        errors.fetch_add(1, std::memory_order_relaxed);
                    }
                } catch (const std::exception&) {
                    errors.fetch_add(1, std::memory_order_relaxed);
                    c.close();
                }
                const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - t0).count();
                if (measuring.load(std::memory_order_relaxed)) {
                    lat.push_back(static_cast<std::uint64_t>(ns));
                }
            }
        });
    }
    std::this_thread::sleep_for(opt.warmup);
    errors.store(0);
    measuring.store(true);
    const auto start = Clock::now();
    std::this_thread::sleep_for(opt.duration);
    measuring.store(false);
    const auto elapsed = std::chrono::duration<double>(Clock::now() - start).count();
    stop.store(true);
    for (auto& t : threads) {
        t.join();
    }

    std::vector<std::uint64_t> all;
    for (auto& v : per_thread) {
        all.insert(all.end(), v.begin(), v.end());
    }
    std::sort(all.begin(), all.end());
    Result r;
    r.requests = all.size();
    r.errors = errors.load();
    r.rps = static_cast<double>(all.size()) / elapsed;
    r.p50_us = percentile_us(all, 0.50);
    r.p95_us = percentile_us(all, 0.95);
    r.p99_us = percentile_us(all, 0.99);
    return r;
}

bool parse_list(std::string_view s, std::vector<int>& out) {
    out.clear();
    while (!s.empty()) {
        const auto comma = s.find(',');
        const auto item = s.substr(0, comma);
        int v = 0;
        const auto [p, ec] = std::from_chars(item.data(), item.data() + item.size(), v);
        if (ec != std::errc{} || p != item.data() + item.size() || v <= 0) {
            return false;
        }
        out.push_back(v);
        if (comma == std::string_view::npos) {
            break;
        }
        s.remove_prefix(comma + 1);
    }
    return !out.empty();
}

}  // namespace

int main(int argc, char** argv) {
    Options opt;
    for (int i = 1; i < argc; ++i) {
        const std::string_view a = argv[i];
        auto next = [&]() -> std::string_view {
            if (i + 1 >= argc) {
                std::fprintf(stderr, "missing value for %s\n", argv[i]);
                std::exit(2);
            }
            return argv[++i];
        };
        auto num = [&](std::string_view v) {
            long n = 0;
            const auto [p, ec] = std::from_chars(v.data(), v.data() + v.size(), n);
            if (ec != std::errc{} || p != v.data() + v.size() || n < 0) {
                std::fprintf(stderr, "invalid number: %.*s\n", static_cast<int>(v.size()), v.data());
                std::exit(2);
            }
            return n;
        };
        if (a == "--duration-ms") {
            opt.duration = std::chrono::milliseconds(num(next()));
        } else if (a == "--warmup-ms") {
            opt.warmup = std::chrono::milliseconds(num(next()));
        } else if (a == "--clients") {
            if (!parse_list(next(), opt.concurrency)) {
                std::fprintf(stderr, "invalid --clients list\n");
                return 2;
            }
        } else if (a == "--proxy-threads") {
            opt.proxy_threads = static_cast<std::size_t>(num(next()));
        } else if (a == "--upstream-threads") {
            opt.upstream_threads = static_cast<std::size_t>(num(next()));
        } else if (a == "--markdown") {
            opt.markdown = true;
        } else {
            std::printf(
                "Usage: %s [--clients 1,4,8,16] [--duration-ms 3000] [--warmup-ms 500]\n"
                "          [--proxy-threads N] [--upstream-threads N] [--markdown]\n",
                argv[0]);
            return a == "--help" || a == "-h" ? 0 : 2;
        }
    }
    const std::size_t hw = std::max(1U, std::thread::hardware_concurrency());
    if (opt.proxy_threads == 0) {
        opt.proxy_threads = hw;
    }
    if (opt.upstream_threads == 0) {
        opt.upstream_threads = hw;
    }

    st::MockUpstream upstream("U", opt.upstream_threads);
    upstream.start();

    sentinel::proxy::ProxyConfig cfg;
    cfg.listen_address = "127.0.0.1";
    cfg.listen_port = 0;
    cfg.threads = opt.proxy_threads;
    cfg.upstreams.push_back({"127.0.0.1", upstream.port(), "U"});
    cfg.rate_limit.limit = 0;
    sentinel::proxy::ProxyServer proxy(cfg);
    proxy.start();

    std::printf("SentinelProxy load benchmark\n");
    std::printf("  hardware threads: %zu, proxy workers: %zu, upstream workers: %zu\n", hw, opt.proxy_threads,
                opt.upstream_threads);
    std::printf("  per run: %lld ms warmup + %lld ms measured, keep-alive GET /, closed loop\n\n",
                static_cast<long long>(opt.warmup.count()), static_cast<long long>(opt.duration.count()));

    if (opt.markdown) {
        std::printf("| Clients | Mode | Req/s | p50 (µs) | p95 (µs) | p99 (µs) | Errors |\n");
        std::printf("|--------:|------|------:|---------:|---------:|---------:|-------:|\n");
    } else {
        std::printf("%8s  %-8s %12s %10s %10s %10s %8s\n", "clients", "mode", "req/s", "p50_us", "p95_us", "p99_us",
                    "errors");
    }
    std::vector<std::pair<Result, Result>> rows;
    for (const int n : opt.concurrency) {
        const Result direct = run_load(upstream.port(), n, opt);
        const Result proxied = run_load(proxy.port(), n, opt);
        rows.emplace_back(direct, proxied);
        for (const auto& [mode, r] : {std::pair{"direct", direct}, std::pair{"proxied", proxied}}) {
            if (opt.markdown) {
                std::printf("| %d | %s | %.0f | %.1f | %.1f | %.1f | %llu |\n", n, mode, r.rps, r.p50_us, r.p95_us,
                            r.p99_us, static_cast<unsigned long long>(r.errors));
            } else {
                std::printf("%8d  %-8s %12.0f %10.1f %10.1f %10.1f %8llu\n", n, mode, r.rps, r.p50_us, r.p95_us,
                            r.p99_us, static_cast<unsigned long long>(r.errors));
            }
        }
        std::fflush(stdout);
    }

    std::printf("\nProxy overhead (proxied minus direct, client-observed):\n");
    if (opt.markdown) {
        std::printf("| Clients | Δp50 (µs) | Δp95 (µs) | Δp99 (µs) | Throughput vs direct |\n");
        std::printf("|--------:|----------:|----------:|----------:|---------------------:|\n");
    }
    for (std::size_t i = 0; i < rows.size(); ++i) {
        const auto& [d, p] = rows[i];
        const double ratio = d.rps > 0 ? 100.0 * p.rps / d.rps : 0.0;
        if (opt.markdown) {
            std::printf("| %d | %+.1f | %+.1f | %+.1f | %.1f%% |\n", opt.concurrency[i], p.p50_us - d.p50_us,
                        p.p95_us - d.p95_us, p.p99_us - d.p99_us, ratio);
        } else {
            std::printf("%8d clients: p50 %+8.1f us  p95 %+8.1f us  p99 %+8.1f us  throughput %.1f%% of direct\n",
                        opt.concurrency[i], p.p50_us - d.p50_us, p.p95_us - d.p95_us, p.p99_us - d.p99_us, ratio);
        }
    }

    const auto inproxy = proxy.metrics().overhead_percentiles();
    std::printf(
        "\nProxy-internal overhead from /_sentinel/metrics ring (last %zu requests, time in proxy minus time "
        "waiting on upstream):\n  p50 %.0f us, p95 %.0f us, p99 %.0f us\n",
        inproxy.samples, inproxy.p50, inproxy.p95, inproxy.p99);

    std::uint64_t total_errors = 0;
    for (const auto& [d, p] : rows) {
        total_errors += d.errors + p.errors;
    }
    proxy.stop();
    upstream.stop();
    return total_errors == 0 ? 0 : 1;
}
