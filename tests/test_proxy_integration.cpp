// End-to-end tests: real mock HTTP upstreams and a real SentinelProxy, all on
// ephemeral loopback ports, exercised through real TCP connections.
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "sentinel/proxy/proxy_server.hpp"
#include "support/http_client.hpp"
#include "support/mock_upstream.hpp"

namespace st = sentinel::testing;
using sentinel::balancer::BalanceStrategy;
using sentinel::proxy::ProxyConfig;
using sentinel::proxy::ProxyServer;
using sentinel::resilience::CircuitState;
using namespace std::chrono_literals;

namespace {

ProxyConfig make_config(const std::vector<st::MockUpstream*>& upstreams) {
    ProxyConfig c;
    c.listen_address = "127.0.0.1";
    c.listen_port = 0;
    c.threads = 4;
    for (auto* m : upstreams) {
        c.upstreams.push_back({"127.0.0.1", m->port(), m->name()});
    }
    c.rate_limit.limit = 0;  // off unless a test enables it
    c.breaker.consecutive_failures = 3;
    c.breaker.failure_rate_threshold = 0.0;
    c.breaker.cooldown = 60s;
    c.health.enabled = false;
    c.drain_timeout = 3s;
    return c;
}

template <typename Pred>
bool eventually(Pred pred, std::chrono::milliseconds timeout = 5s) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) {
            return true;
        }
        std::this_thread::sleep_for(5ms);
    }
    return pred();
}

std::string upstream_of(const st::Response& r) { return r.header("X-Upstream").value_or("<none>"); }

// Joins a thread on scope exit so a failed ASSERT cannot std::terminate.
struct Joiner {
    std::thread& t;
    ~Joiner() {
        if (t.joinable()) {
            t.join();
        }
    }
};

}  // namespace

// ------------------------------------------------------------ load balancing

TEST(ProxyIntegration, RoundRobinSplitsTrafficEvenly) {
    st::MockUpstream a("A"), b("B");
    a.start();
    b.start();
    ProxyServer proxy(make_config({&a, &b}));
    proxy.start();

    st::HttpClient client(proxy.port());
    std::map<std::string, int> counts;
    for (int i = 0; i < 100; ++i) {
        const auto r = client.get("/");
        ASSERT_EQ(r.status, 200);
        ASSERT_EQ(r.body, "upstream=" + upstream_of(r));
        counts[upstream_of(r)]++;
    }
    EXPECT_EQ(counts["A"], 50);
    EXPECT_EQ(counts["B"], 50);
    EXPECT_TRUE(client.connected()) << "client connection should stay keep-alive";
}

TEST(ProxyIntegration, LeastConnectionsAvoidsBusyUpstream) {
    st::MockUpstream a("A", 2), b("B", 2);
    a.start();
    b.start();
    auto cfg = make_config({&a, &b});
    cfg.strategy = BalanceStrategy::LeastConnections;
    ProxyServer proxy(cfg);
    proxy.start();

    std::string slow_upstream;
    std::thread slow([&] {
        try {
            st::HttpClient c(proxy.port());
            slow_upstream = upstream_of(c.get("/slow?ms=1500"));
        } catch (const std::exception& e) {
            slow_upstream = e.what();
        }
    });
    Joiner join_slow{slow};
    auto& pool = proxy.pool();
    ASSERT_TRUE(eventually([&] { return pool.at(0).active_requests() + pool.at(1).active_requests() == 1; }));
    const std::string busy = pool.at(0).active_requests() == 1 ? "A" : "B";
    const std::string idle = busy == "A" ? "B" : "A";

    st::HttpClient client(proxy.port());
    for (int i = 0; i < 10; ++i) {
        const auto r = client.get("/");
        ASSERT_EQ(r.status, 200);
        EXPECT_EQ(upstream_of(r), idle) << "request " << i << " went to the busy upstream";
    }
    slow.join();
    EXPECT_EQ(slow_upstream, busy);
}

TEST(ProxyIntegration, ForwardsClientIdentityHeaders) {
    st::MockUpstream a("A");
    a.start();
    ProxyServer proxy(make_config({&a}));
    proxy.start();
    st::HttpClient client(proxy.port());
    const auto r = client.get("/headers", {{"X-Forwarded-For", "10.0.0.1"}, {"Connection", "keep-alive, X-Drop"},
                                           {"X-Drop", "secret"}});
    ASSERT_EQ(r.status, 200);
    EXPECT_NE(r.body.find("X-Forwarded-For: 10.0.0.1, 127.0.0.1\n"), std::string::npos) << r.body;
    EXPECT_NE(r.body.find("X-Forwarded-Proto: http\n"), std::string::npos) << r.body;
    EXPECT_NE(r.body.find("X-Forwarded-Host: 127.0.0.1\n"), std::string::npos) << r.body;
    EXPECT_EQ(r.body.find("X-Drop"), std::string::npos) << "Connection-nominated header leaked: " << r.body;
    EXPECT_EQ(r.body.find("Connection:"), std::string::npos) << r.body;
}

// -------------------------------------------------------------- rate limiting

TEST(ProxyIntegration, BurstBeyondLimitGets429WithRetryAfter) {
    st::MockUpstream a("A"), b("B");
    a.start();
    b.start();
    auto cfg = make_config({&a, &b});
    cfg.rate_limit.limit = 20;
    cfg.rate_limit.window = 60s;  // long window: the burst cannot straddle a boundary meaningfully
    ProxyServer proxy(cfg);
    proxy.start();

    constexpr int kThreads = 10;
    constexpr int kPerThread = 10;
    std::atomic<int> ok{0};
    std::atomic<int> limited{0};
    std::atomic<int> other{0};
    std::atomic<int> bad_retry_after{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&] {
            st::HttpClient c(proxy.port());
            for (int i = 0; i < kPerThread; ++i) {
                st::Response r;
                try {
                    r = c.get("/");
                } catch (const std::exception&) {
                    other++;
                    continue;
                }
                if (r.status == 200) {
                    ok++;
                } else if (r.status == 429) {
                    limited++;
                    const auto ra = r.header("Retry-After");
                    if (!ra || std::stoi(*ra) < 1) {
                        bad_retry_after++;
                    }
                } else {
                    other++;
                }
            }
        });
    }
    for (auto& t : threads) {
        t.join();
    }
    EXPECT_EQ(ok.load(), 20);
    EXPECT_EQ(limited.load(), kThreads * kPerThread - 20);
    EXPECT_EQ(other.load(), 0);
    EXPECT_EQ(bad_retry_after.load(), 0);
    EXPECT_EQ(proxy.metrics().rate_limited_total(), 80U);
    EXPECT_EQ(a.served() + b.served(), 20U) << "rate-limited requests must never reach an upstream";

    // The metrics endpoint itself is exempt from rate limiting.
    st::HttpClient c(proxy.port());
    const auto m = c.get("/_sentinel/metrics");
    ASSERT_EQ(m.status, 200);
    EXPECT_NE(m.body.find("\"rate_limited_429\":80"), std::string::npos) << m.body;
}

// ------------------------------------------------- circuit breaking/failover

TEST(ProxyIntegration, KilledUpstreamTripsBreakerAndAllTrafficFailsOver) {
    st::MockUpstream a("A", 2), b("B", 2);
    a.start();
    b.start();
    auto cfg = make_config({&a, &b});
    cfg.breaker.consecutive_failures = 3;
    cfg.breaker.cooldown = 60s;  // stays OPEN for the rest of the test
    ProxyServer proxy(cfg);
    proxy.start();

    struct Record {
        bool after_kill;
        int status;
        std::string upstream;
        std::string error;
    };
    std::mutex mu;
    std::vector<Record> records;
    std::atomic<bool> stop{false};
    std::atomic<bool> killed{false};
    std::atomic<int> total{0};
    std::atomic<int> after_kill{0};

    std::vector<std::thread> workers;
    for (int t = 0; t < 4; ++t) {
        workers.emplace_back([&] {
            st::HttpClient c(proxy.port());
            while (!stop.load()) {
                const bool after = killed.load(std::memory_order_acquire);
                Record rec{after, 0, {}, {}};
                try {
                    const auto r = c.get("/");
                    rec.status = r.status;
                    rec.upstream = upstream_of(r);
                } catch (const std::exception& e) {
                    rec.error = e.what();
                }
                {
                    std::lock_guard lock(mu);
                    records.push_back(std::move(rec));
                }
                total++;
                if (after) {
                    after_kill++;
                }
            }
        });
    }

    ASSERT_TRUE(eventually([&] { return total.load() >= 300; }, 20s));
    a.stop();  // crash upstream A while traffic is flowing
    killed.store(true, std::memory_order_release);
    ASSERT_TRUE(eventually([&] { return after_kill.load() >= 600; }, 30s));
    stop = true;
    for (auto& w : workers) {
        w.join();
    }

    int before_a = 0, before_b = 0, after_a = 0, after_b = 0, failures = 0;
    for (const auto& r : records) {
        if (!r.error.empty() || r.status != 200) {
            ++failures;
            ADD_FAILURE() << "dropped request: status=" << r.status << " error=" << r.error
                          << " after_kill=" << r.after_kill;
            continue;
        }
        if (r.after_kill) {
            (r.upstream == "A" ? after_a : after_b)++;
        } else {
            (r.upstream == "A" ? before_a : before_b)++;
        }
    }
    EXPECT_EQ(failures, 0) << "zero requests may be dropped across the upstream crash";
    EXPECT_GT(before_a, 0);
    EXPECT_GT(before_b, 0);
    EXPECT_EQ(after_a, 0) << "no request started after the kill may be served by A";
    EXPECT_GE(after_b, 600);

    EXPECT_EQ(proxy.pool().at(0).breaker().state(), CircuitState::Open);
    EXPECT_EQ(proxy.pool().at(1).breaker().state(), CircuitState::Closed);
    EXPECT_GE(proxy.metrics().retries_total(), 1U);

    st::HttpClient c(proxy.port());
    const auto m = c.get("/_sentinel/metrics");
    ASSERT_EQ(m.status, 200);
    EXPECT_NE(m.body.find("\"name\":\"A\",\"address\":\"127.0.0.1:" + std::to_string(a.port()) +
                          "\",\"circuit_state\":\"open\""),
              std::string::npos)
        << m.body;
    EXPECT_NE(m.body.find("\"circuit_state\":\"closed\""), std::string::npos) << m.body;
}

TEST(ProxyIntegration, BreakerHalfOpensAndClosesWhenUpstreamRecovers) {
    st::MockUpstream a("A"), b("B");
    a.start();
    b.start();
    auto cfg = make_config({&a, &b});
    cfg.breaker.consecutive_failures = 2;
    cfg.breaker.cooldown = 300ms;
    ProxyServer proxy(cfg);
    proxy.start();
    auto& breaker_a = proxy.pool().at(0).breaker();

    st::HttpClient client(proxy.port());
    a.stop();
    for (int i = 0; i < 10 && breaker_a.state() != CircuitState::Open; ++i) {
        ASSERT_EQ(client.get("/").status, 200);
    }
    ASSERT_EQ(breaker_a.state(), CircuitState::Open);

    a.start();  // same port
    std::this_thread::sleep_for(350ms);
    std::map<std::string, int> counts;
    for (int i = 0; i < 20; ++i) {
        const auto r = client.get("/");
        ASSERT_EQ(r.status, 200);
        counts[upstream_of(r)]++;
    }
    EXPECT_EQ(breaker_a.state(), CircuitState::Closed);
    EXPECT_GT(counts["A"], 0) << "recovered upstream should receive traffic again";
    EXPECT_GT(counts["B"], 0);
}

TEST(ProxyIntegration, ReturnsBadGatewayThenServiceUnavailableWhenAllUpstreamsDown) {
    st::MockUpstream a("A");
    a.start();
    auto cfg = make_config({&a});
    cfg.breaker.consecutive_failures = 3;
    ProxyServer proxy(cfg);
    proxy.start();
    a.stop();

    st::HttpClient client(proxy.port());
    for (int i = 0; i < 3; ++i) {
        EXPECT_EQ(client.get("/").status, 502) << "attempt " << i;
    }
    EXPECT_EQ(proxy.pool().at(0).breaker().state(), CircuitState::Open);
    EXPECT_EQ(client.get("/").status, 503) << "open breaker should short-circuit without connecting";
}

TEST(ProxyIntegration, UpstreamTimeoutReturns504) {
    st::MockUpstream a("A");
    a.start();
    auto cfg = make_config({&a});
    cfg.upstream_timeout = 200ms;
    ProxyServer proxy(cfg);
    proxy.start();

    st::HttpClient client(proxy.port());
    const auto t0 = std::chrono::steady_clock::now();
    const auto r = client.get("/slow?ms=2000");
    const auto elapsed = std::chrono::steady_clock::now() - t0;
    EXPECT_EQ(r.status, 504);
    EXPECT_LT(elapsed, 1500ms);
    EXPECT_EQ(client.get("/").status, 200) << "client connection remains usable after a 504";
}

// -------------------------------------------------------------- health checks

TEST(ProxyIntegration, ActiveHealthCheckRemovesAndRestoresUpstream) {
    st::MockUpstream a("A"), b("B");
    a.start();
    b.start();
    auto cfg = make_config({&a, &b});
    cfg.health.enabled = true;
    cfg.health.path = "/health";
    cfg.health.interval = 50ms;
    cfg.health.timeout = 500ms;
    cfg.health.unhealthy_threshold = 2;
    cfg.health.healthy_threshold = 1;
    ProxyServer proxy(cfg);
    proxy.start();
    auto& ua = proxy.pool().at(0);

    a.set_healthy(false);
    ASSERT_TRUE(eventually([&] { return !ua.healthy(); }));
    st::HttpClient client(proxy.port());
    for (int i = 0; i < 20; ++i) {
        const auto r = client.get("/");
        ASSERT_EQ(r.status, 200);
        EXPECT_EQ(upstream_of(r), "B");
    }
    a.set_healthy(true);
    ASSERT_TRUE(eventually([&] { return ua.healthy(); }));
    std::map<std::string, int> counts;
    for (int i = 0; i < 20; ++i) {
        counts[upstream_of(client.get("/"))]++;
    }
    EXPECT_EQ(counts["A"], 10);
    EXPECT_EQ(counts["B"], 10);
}

// ------------------------------------------------------------ HTTP semantics

TEST(ProxyIntegration, RelaysChunkedResponsesAndRequestsVerbatim) {
    st::MockUpstream a("A");
    a.start();
    ProxyServer proxy(make_config({&a}));
    proxy.start();
    st::HttpClient client(proxy.port());

    const auto r = client.get("/chunked");
    ASSERT_EQ(r.status, 200);
    EXPECT_EQ(r.body, "hello, world");
    EXPECT_EQ(r.header("Transfer-Encoding").value_or(""), "chunked");
    EXPECT_NE(r.raw_body.find("X-Trailer: yes"), std::string::npos) << "trailers must pass through";

    const std::string chunked_body = "5\r\nhello\r\n6;ext=1\r\n world\r\n0\r\n\r\n";
    client.send_raw("POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n" + chunked_body);
    const auto echo = client.read_response("POST");
    ASSERT_EQ(echo.status, 200);
    EXPECT_EQ(echo.body, chunked_body);
    EXPECT_TRUE(client.connected());
}

TEST(ProxyIntegration, ForwardsPostBodiesAndHonoursExpectContinue) {
    st::MockUpstream a("A");
    a.start();
    ProxyServer proxy(make_config({&a}));
    proxy.start();
    st::HttpClient client(proxy.port());

    const std::string big(256 * 1024, 'x');
    const auto r = client.request("POST", "/echo", big);
    ASSERT_EQ(r.status, 200);
    EXPECT_EQ(r.body.size(), big.size());
    EXPECT_EQ(r.body, big);

    client.send_raw("POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 4\r\nExpect: 100-continue\r\n\r\n");
    const auto interim = client.read_head();
    EXPECT_EQ(interim.status, 100);
    client.send_raw("ping");
    const auto echo = client.read_response("POST");
    EXPECT_EQ(echo.status, 200);
    EXPECT_EQ(echo.body, "ping");
}

TEST(ProxyIntegration, PipelinedRequestsAreAnsweredInOrder) {
    st::MockUpstream a("A");
    a.start();
    ProxyServer proxy(make_config({&a}));
    proxy.start();
    st::HttpClient client(proxy.port());
    client.send_raw(
        "GET /status/201 HTTP/1.1\r\nHost: x\r\n\r\n"
        "GET /status/202 HTTP/1.1\r\nHost: x\r\n\r\n"
        "GET /status/203 HTTP/1.1\r\nHost: x\r\n\r\n");
    EXPECT_EQ(client.read_response().status, 201);
    EXPECT_EQ(client.read_response().status, 202);
    EXPECT_EQ(client.read_response().status, 203);
}

TEST(ProxyIntegration, RejectsRequestSmugglingAttempts) {
    st::MockUpstream a("A");
    a.start();
    ProxyServer proxy(make_config({&a}));
    proxy.start();

    const std::vector<std::string> attacks = {
        "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 6\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\nG",
        "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 6\r\nContent-Length: 5\r\n\r\nhello!",
        "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding : chunked\r\n\r\n0\r\n\r\n",
        "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\nZ\r\n",
        "GET / HTTP/1.1\r\nHost: x\r\nX: a\r\n folded\r\n\r\n",
    };
    for (const auto& attack : attacks) {
        st::HttpClient client(proxy.port());
        client.send_raw(attack);
        const auto r = client.read_response();
        EXPECT_EQ(r.status, 400) << attack;
        EXPECT_EQ(r.header("Connection").value_or(""), "close") << attack;
    }
    EXPECT_EQ(a.served(), 0U) << "no smuggling attempt may reach the upstream";

    st::HttpClient client(proxy.port());
    client.send_raw("POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: gzip\r\n\r\n");
    EXPECT_EQ(client.read_response().status, 501);
}

TEST(ProxyIntegration, HandlesHttp10AndCloseDelimitedBodies) {
    st::MockUpstream a("A");
    a.start();
    ProxyServer proxy(make_config({&a}));
    proxy.start();

    st::HttpClient c10(proxy.port());
    c10.send_raw("GET /headers HTTP/1.0\r\n\r\n");
    const auto r = c10.read_response();
    EXPECT_EQ(r.status, 200);
    EXPECT_NE(r.body.find("Host: 127.0.0.1:" + std::to_string(a.port())), std::string::npos) << r.body;
    EXPECT_FALSE(c10.connected()) << "HTTP/1.0 without keep-alive must be closed";

    st::HttpClient c11(proxy.port());
    const auto close_body = c11.get("/close");
    EXPECT_EQ(close_body.status, 200);
    EXPECT_EQ(close_body.body, "until-close body");
    EXPECT_EQ(close_body.header("Connection").value_or(""), "close");
}

TEST(ProxyIntegration, EnforcesHeadAndBodyLimits) {
    st::MockUpstream a("A");
    a.start();
    auto cfg = make_config({&a});
    cfg.max_body_bytes = 1024;
    ProxyServer proxy(cfg);
    proxy.start();

    st::HttpClient c1(proxy.port());
    EXPECT_EQ(c1.request("POST", "/echo", std::string(2048, 'b')).status, 413);

    st::HttpClient c2(proxy.port());
    EXPECT_EQ(c2.get("/", {{"X-Huge", std::string(20000, 'h')}}).status, 431);

    st::HttpClient c3(proxy.port());
    c3.send_raw("GET / HTTP/2.0\r\nHost: x\r\n\r\n");
    EXPECT_EQ(c3.read_response().status, 505);
    EXPECT_EQ(a.served(), 0U);
}

TEST(ProxyIntegration, MetricsEndpointReportsTelemetry) {
    st::MockUpstream a("A");
    a.start();
    ProxyServer proxy(make_config({&a}));
    proxy.start();
    st::HttpClient client(proxy.port());
    for (int i = 0; i < 25; ++i) {
        ASSERT_EQ(client.get("/").status, 200);
    }
    const auto m = client.get("/_sentinel/metrics");
    ASSERT_EQ(m.status, 200);
    EXPECT_EQ(m.header("Content-Type").value_or(""), "application/json");
    for (const char* key : {"\"active_connections\":1", "\"requests_total\":25", "\"rps\":", "\"proxy_overhead\":",
                            "\"p50\":", "\"p95\":", "\"p99\":", "\"rate_limited_429\":0", "\"2xx\":25",
                            "\"circuit_state\":\"closed\""}) {
        EXPECT_NE(m.body.find(key), std::string::npos) << key << " missing from " << m.body;
    }
    EXPECT_EQ(proxy.metrics().overhead_percentiles().samples, 25U);
    EXPECT_EQ(client.request("POST", "/_sentinel/metrics", "x").status, 405);
    EXPECT_EQ(client.get("/_sentinel/health").body, "ok\n");
}

// ------------------------------------------------------------------ shutdown

TEST(ProxyIntegration, GracefulShutdownFinishesInFlightRequests) {
    st::MockUpstream a("A");
    a.start();
    auto proxy = std::make_unique<ProxyServer>(make_config({&a}));
    proxy->start();
    const auto port = proxy->port();

    st::HttpClient idle(port);  // an idle keep-alive connection must not block shutdown
    ASSERT_EQ(idle.get("/").status, 200);

    // The guard tracking the idle client's request may outlive its response
    // by a moment; wait for it so the next check observes the slow request.
    ASSERT_TRUE(eventually([&] { return proxy->pool().at(0).active_requests() == 0; }));
    int slow_status = 0;
    std::string slow_connection;
    std::thread slow([&] {
        try {
            st::HttpClient c(port);
            const auto r = c.get("/slow?ms=600");
            slow_status = r.status;
            slow_connection = r.header("Connection").value_or("");
        } catch (const std::exception& e) {
            slow_connection = e.what();
        }
    });
    Joiner join_slow{slow};
    ASSERT_TRUE(eventually([&] { return proxy->pool().at(0).active_requests() == 1; }));
    const auto t0 = std::chrono::steady_clock::now();
    proxy->shutdown();
    slow.join();
    proxy->wait();
    const auto elapsed = std::chrono::steady_clock::now() - t0;

    EXPECT_EQ(slow_status, 200) << "in-flight request must complete during drain";
    EXPECT_EQ(slow_connection, "close");
    EXPECT_LT(elapsed, 2500ms) << "drain should not wait for idle keep-alive connections";
    EXPECT_TRUE(idle.wait_for_close());
    st::HttpClient late(port);
    EXPECT_THROW(late.connect(), std::runtime_error) << "listener must be closed after shutdown";
}
