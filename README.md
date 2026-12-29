# SentinelProxy

A high-concurrency **L7 HTTP/1.1 reverse proxy** in C++20, built on standalone Asio with C++20 coroutines. It provides:

- **Load balancing**: round-robin and least-active-connections, with active health checks
- **Per-client rate limiting**: sliding-window counter, sharded over 64 mutex-guarded shards. Over-limit requests get `429` with `Retry-After`.
- **Per-upstream circuit breaking**: a lock-free `CLOSED → OPEN → HALF_OPEN` state machine with automatic failover
- **Lock-free telemetry**: an atomic ring buffer of latencies, served as JSON at `GET /_sentinel/metrics`
- **Strict HTTP/1.1 framing**: an in-house parser that rejects request-smuggling patterns

There are no HTTP library dependencies. The only third-party code is Asio, plus GoogleTest for the tests, both pulled in by CMake `FetchContent`.

```
client ──► [ accept ] ──► Session (coroutine on its own strand)
                            │  parse head ─► rate limit ─► read body (bounded)
                            │  select upstream (RR / LC, healthy && breaker allows)
                            │  pooled keep-alive conn ─► write request ─► stream response back
                            │  on failure: record breaker failure, retry another upstream
                            └─ watchdog coroutine (same strand) enforces all timeouts
```

## What it does

A reverse proxy sits in front of your web servers. Clients connect to one address, and the proxy chooses which server handles each request. SentinelProxy keeps the service available when a server crashes, limits clients that send too many requests, and reports live statistics.

It has no web interface: opening it in a browser shows whatever the servers behind it return.

## Quick start

This demo puts the proxy in front of two small Python servers. It needs Python 3 and the tools listed under [Building](#building). On macOS, install the Xcode Command Line Tools (`xcode-select --install`), then run `brew install cmake ninja`.

**1. Build the proxy and create two demo pages**

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build

mkdir -p build/demo/app-1 build/demo/app-2
echo "hello from app-1" > build/demo/app-1/index.html
echo "hello from app-2" > build/demo/app-2/index.html
```

**2. Start each of these in its own terminal, from the project folder**

```bash
python3 -m http.server 9301 --bind 127.0.0.1 --directory build/demo/app-1
```
```bash
python3 -m http.server 9302 --bind 127.0.0.1 --directory build/demo/app-2
```
```bash
./build/sentinel_proxy --listen 127.0.0.1:8080 \
    --upstream 127.0.0.1:9301=app-1 --upstream 127.0.0.1:9302=app-2 \
    --rate-limit 10
```

**3. Try it from a fourth terminal**

| Try | Expected result |
|---|---|
| Run `curl http://127.0.0.1:8080/` a few times | Responses alternate between `app-1` and `app-2` |
| Run the loop below | About 10 × `200`, then `429` |
| Stop `app-2` with `Ctrl+C`, then send more requests | Every request is answered by `app-1` |
| Start `app-2` again and wait at least 5 seconds | `app-2` rejoins the rotation |
| Open <http://127.0.0.1:8080/_sentinel/metrics> | Live statistics as JSON |

```bash
for i in {1..15}; do curl -s -o /dev/null -w '%{http_code} ' http://127.0.0.1:8080/; done
```

Use `http://`, not `https://`: the proxy does not support TLS. Press `Ctrl+C` in each terminal to stop the demo.

## Building

Requirements: a C++20 compiler (tested with GCC 13.3, Clang 18.1 and Apple Clang 17), CMake ≥ 3.20, and network access during configuration so FetchContent can clone Asio 1.36.0 and GoogleTest 1.17.0.

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build
ctest --test-dir build --output-on-failure
```

| CMake option | Effect |
|---|---|
| `ENABLE_ASAN` | AddressSanitizer (combine with `ENABLE_UBSAN`) |
| `ENABLE_UBSAN` | UndefinedBehaviorSanitizer, non-recoverable |
| `ENABLE_TSAN` | ThreadSanitizer (cannot be combined with ASan/UBSan) |
| `SENTINEL_BUILD_TESTS` / `SENTINEL_BUILD_BENCH` | default `ON` |

First-party targets compile with `-Wall -Wextra -Wpedantic -Werror`. Release builds use `-O3 -DNDEBUG`.

`scripts/verify.sh` runs the whole verification matrix: ASan+UBSan, TSan and Release builds, each followed by `ctest`, then the benchmark.

## Running

```bash
./build/sentinel_proxy --listen 0.0.0.0:8080 \
    --upstream 10.0.0.11:9000=app-1 --upstream 10.0.0.12:9000=app-2 \
    --strategy lc --rate-limit 200 --rate-window-ms 1000 \
    --cb-failures 5 --cb-cooldown-ms 5000 \
    --health-interval-ms 2000 --health-path /health
```

`SIGINT` and `SIGTERM` start a graceful shutdown. The proxy stops accepting connections and closes idle keep-alive connections at once. In-flight requests finish and are answered with `Connection: close`. Shutdown completes when every connection is done, or when the drain timeout (default 10 s) runs out. Run `sentinel_proxy --help` for all flags.

Docker: `docker build -t sentinel-proxy .` builds the image and runs the test suite as part of the build. To run it: `docker run -p 8080:8080 sentinel-proxy --listen 0.0.0.0:8080 --upstream host:port`.

## Design

### HTTP framing (`http/http_parser.hpp`)
- **`HeadParser`** parses a request or response head incrementally. Its search for the end of the head resumes where the last call stopped, so parsing is O(n) even when bytes arrive one at a time.
- **`BodyFramer`** is a streaming state machine for `Content-Length`, `chunked` (including extensions and trailers) and read-until-close bodies. It only reports where a body ends. The proxy relays the bytes unchanged.
- **Rejected as `400`**:
  - `Content-Length` together with `Transfer-Encoding`
  - conflicting or malformed `Content-Length`
  - whitespace before `:`
  - obs-fold, bare CR/LF, NUL and other control characters
  - missing or duplicate `Host` on HTTP/1.1
- **Other rejections**: request codings that don't end in `chunked` get `501`; oversized heads get `431`; versions other than HTTP/1.0 and 1.1 get `505`.
- **Hop-by-hop headers** are stripped in both directions, including headers named in `Connection`. `Content-Length`, `Transfer-Encoding` and `Host` can never be stripped that way.
- **Added headers**: `X-Forwarded-For`, `X-Forwarded-Proto` and `X-Forwarded-Host`.
- Also supported: `Expect: 100-continue`, interim 1xx responses, pipelining, HTTP/1.0 clients and absolute-form targets.

### Proxy core (`proxy/proxy_server.hpp`)
- **Threading**: one `asio::io_context` run by N worker threads (`--threads`).
- **Sessions**: each connection is a `std::shared_ptr<Session>` running as a coroutine on its own strand. A second coroutine on the same strand is a watchdog that enforces the connect, upstream, header, write and keep-alive timeouts. Because both coroutines share the strand, per-connection state needs no locks.
- **Watchdog wake-ups**: the watchdog never sleeps longer than the shortest configured timeout. Changing phase therefore never needs a timer cancel, which would cost a reactor interrupt on every request.
- **Request buffering**: request bodies are buffered (up to `--max-body-bytes`, default 8 MiB) so a request can be replayed on another upstream. Responses are streamed.
- **Upstream connections**: kept alive and pooled per upstream. A stale pooled connection is caught before reuse with a non-blocking `MSG_PEEK`. If one closes after reuse, the request is retried on a fresh connection, and that does not count against the upstream.
- **Failover rules**:
  - Connect failures are always retried on another upstream, since the request was never sent.
  - Failures after the request was sent are retried only for idempotent methods, and only if no response byte has reached the client.
  - If a retry isn't allowed, or every upstream has failed, the client gets `502`, or `504` for a timeout. If no upstream can take traffic, it gets `503`.

### Load balancing and health (`balancer/upstream_pool.hpp`)
- **Eligibility**: an upstream is eligible when it is healthy and its breaker admits traffic.
- **Round-robin** uses an atomic counter.
- **Least-connections** picks the upstream with the fewest in-flight requests. Ties go round-robin.
- **Health checks** are optional, one coroutine per upstream, each sending `GET <path>` with a timeout. Consecutive-failure and consecutive-success thresholds decide health. An unhealthy upstream also has its idle connection pool dropped.
- **Panic mode**: if every upstream is unhealthy, the pool ignores health and routes to any upstream whose breaker admits traffic.

### Sliding-window rate limiter (`resilience/rate_limiter.hpp`)
- **Admission rule**: a request at offset `e` into the current window `W` is admitted iff `prev·(W−e)/W + curr + 1 ≤ limit`.
- **Boundary bursts**: just after a window boundary, the previous window still counts almost fully, so a burst there cannot double the rate. The unit test `BurstAcrossWindowBoundaryCannotBypassLimit` checks this directly. A fixed-window counter would admit 20 requests where this admits 10.
- **Retry-After** gives the exact number of seconds until one more request would be admitted, rounded up.
- **Sharding**: 64 shards, each with its own `std::mutex`. Entries more than two windows old are swept lazily.
- **Key**: the TCP peer address.

### Circuit breaker (`resilience/circuit_breaker.hpp`)
- **State**: the state and its transition timestamp are packed into one `std::atomic<uint64_t>`, so every transition is a single CAS. There is no mutex anywhere.
- **Trip conditions**: `K` consecutive failures, or a failure rate at or above the threshold over a rolling window, once there are at least `min_requests` samples.
- **Rolling window**: per-second buckets, each a packed atomic word (`epoch | requests | failures`).
- **Half-open**: exactly one caller wins the `OPEN → HALF_OPEN` CAS and becomes the probe. If the probe never reports back, another is issued after one more cooldown.
- **What counts as a failure**:
  - connect errors
  - timeouts
  - resets
  - malformed responses
  - upstream `502`/`503`/`504`

### Telemetry (`metrics/ring_metrics.hpp`)
- **Hot path**: relaxed atomic increments plus one `fetch_add` and store into a fixed 16384-slot ring per series. No mutex, no allocation.
- **Series**: total latency, upstream wait, and proxy overhead (total minus upstream wait).
- **Reads**: the endpoint copies and sorts a snapshot. Requests per second come from per-second atomic buckets.

A real response from `GET /_sentinel/metrics` (two `python3 -m http.server` upstreams, rate limit 10/s; `app-2` was killed partway through):

```json
{
  "uptime_seconds": 1.66, "active_connections": 1, "total_connections": 21, "requests_total": 20,
  "rps": {"last_1s": 0.0, "avg_10s": 1.2},
  "latency_us": {
    "total":          {"p50": 689.0, "p95": 2924.0, "p99": 4851.0, "max": 4851.0, "samples": 20},
    "upstream":       {"p50": 617.0, "p95": 4714.0, "p99": 4714.0, "max": 4714.0, "samples": 18},
    "proxy_overhead": {"p50": 85.0,  "p95": 162.0,  "p99": 162.0,  "max": 162.0,  "samples": 18}
  },
  "responses": {"other": 0, "1xx": 0, "2xx": 18, "3xx": 0, "4xx": 2, "5xx": 0},
  "rate_limited_429": 2, "upstream_errors": 5, "retries": 5,
  "upstreams": [
    {"name": "app-1", "address": "127.0.0.1:9301", "circuit_state": "closed", "healthy": true,
     "active_requests": 0, "requests": 13, "failures": 0, "times_opened": 0},
    {"name": "app-2", "address": "127.0.0.1:9302", "circuit_state": "open", "healthy": true,
     "active_requests": 0, "requests": 10, "failures": 5, "times_opened": 1}
  ]
}
```

All 8 requests sent after `app-2` died returned `200`. Five of them had first tried `app-2`, failed, and been retried on `app-1`, after which the breaker opened.

## Tests

66 GoogleTest cases in 4 suites, registered with CTest through `gtest_discover_tests`:

| Suite | Cases | Covers |
|---|---:|---|
| `test_http_parser` | 22 | incremental and byte-by-byte parsing, smuggling rejections, limits, request/response framing rules, chunked edge cases, hop-by-hop stripping |
| `test_rate_limiter` | 12 | sliding-window maths, the boundary burst, exact `Retry-After`, sweeping, shard spread, 8-thread contention on one key and on 256 keys |
| `test_circuit_breaker` | 15 | K-failure and rate trips, half-open probe, lost probe, stale outcomes, 8-thread probe race (exactly one winner, 200 rounds), single trip under concurrent failures |
| `test_proxy_integration` | 17 | real mock upstreams and the proxy on ephemeral ports (see below) |

Highlights from the integration suite:
- **`KilledUpstreamTripsBreakerAndAllTrafficFailsOver`**: four client threads drive keep-alive traffic through two upstreams. Upstream A is killed abruptly (listener and every open connection destroyed) after 300 requests, while traffic is still flowing. The test then requires:
  - zero failed requests across the whole run, including those in flight during the kill
  - every one of at least 600 requests started after the kill served by B
  - A's breaker `OPEN` and B's `CLOSED`
  - `/_sentinel/metrics` reporting `"circuit_state":"open"` for A
- **`BurstBeyondLimitGets429WithRetryAfter`**: 100 concurrent requests against a 20-request limit give exactly 20 × `200` and 80 × `429`. Every `429` carries `Retry-After ≥ 1`, no limited request reaches an upstream, and the metrics show `rate_limited_429: 80`.
- **Other cases**:
  - round-robin gives an exact 50/50 split
  - least-connections avoids a busy upstream
  - the breaker goes half-open and then closed once the upstream recovers
  - `502` followed by `503` when everything is down
  - `504` on upstream timeout
  - active health checks remove and restore an upstream
  - chunked bodies and trailers relayed verbatim
  - a 256 KiB POST and `Expect: 100-continue`
  - pipelining
  - five smuggling payloads rejected before reaching an upstream
  - HTTP/1.0 and close-delimited bodies
  - `413`, `431` and `505`
  - metrics contents
  - graceful shutdown that drains an in-flight request

The test client deliberately never retries, so a dropped request always shows up as a failure.

### Observed results

All runs used the commands above, on a 2-vCPU Intel Xeon VM (Ubuntu 24.04, GCC 13.3.0):

| Configuration | Result |
|---|---|
| ASan + UBSan (`Debug`, `detect_leaks=1`, `halt_on_error=1`) | **66/66 passed** |
| TSan (`Debug`, `halt_on_error=1`) | **66/66 passed** |
| Release `-O3` (GCC) | **66/66 passed** |
| Release `-O3` (Clang 18.1.3) | **66/66 passed** |
| `test_proxy_integration --gtest_repeat=10` under ASan+UBSan and under TSan | 10/10 iterations passed each |
| `test_proxy_integration --gtest_repeat=30`, Release | 30/30 iterations passed |
| `load_bench` built with TSan, and with ASan+UBSan, at 4 and 16 clients | no sanitizer reports, 0 request errors |

Sanitizer notes:
- GCC warns (`-Wtsan`) that TSan does not model `std::atomic_thread_fence`. Asio's ref-count and fenced-block helpers use fences, and SentinelProxy's own code uses none. TSan builds with GCC therefore add `-Wno-tsan`. No TSan reports were produced.
- On kernels with 32-bit mmap ASLR entropy, TSan needs `sysctl vm.mmap_rnd_bits=28`. The CI workflow does this.

## Benchmark

`bench/load_bench.cpp` runs one mock upstream, the proxy, and N closed-loop client threads in a single process. Each client sends a keep-alive `GET /` and waits for the full response before sending the next. Every concurrency level is measured twice: first directly against the upstream, then through SentinelProxy. Each run is 500 ms of warmup followed by 3000 ms of measurement.

```bash
./build/load_bench --markdown            # defaults: --clients 1,4,8,16
```

Two consecutive runs on the same 2-vCPU VM, Release `-O3`, with 2 proxy workers and 2 upstream workers. Clients, proxy and upstream all share the same two vCPUs. Results are copied verbatim from the tool's output; Δ is proxied minus direct.

**Run 1**

| Clients | Direct req/s | Proxied req/s | Direct p50 / p95 / p99 (µs) | Proxied p50 / p95 / p99 (µs) | Δp50 | Δp95 | Δp99 |
|---:|---:|---:|---|---|---:|---:|---:|
| 1 | 34084 | 10707 | 27.7 / 45.0 / 54.8 | 91.7 / 121.2 / 141.1 | +64.0 | +76.2 | +86.3 |
| 4 | 81919 | 38936 | 43.9 / 95.4 / 125.7 | 90.0 / 175.8 / 251.4 | +46.1 | +80.4 | +125.7 |
| 8 | 77400 | 38675 | 94.4 / 172.3 / 373.3 | 184.4 / 332.2 / 475.3 | +90.0 | +159.9 | +102.0 |
| 16 | 82195 | 46696 | 189.5 / 275.1 / 556.7 | 326.4 / 478.8 / 646.7 | +136.9 | +203.7 | +89.9 |

**Run 2**

| Clients | Direct req/s | Proxied req/s | Direct p50 / p95 / p99 (µs) | Proxied p50 / p95 / p99 (µs) | Δp50 | Δp95 | Δp99 |
|---:|---:|---:|---|---|---:|---:|---:|
| 1 | 31962 | 11775 | 30.8 / 47.5 / 57.8 | 83.4 / 108.9 / 123.6 | +52.6 | +61.4 | +65.8 |
| 4 | 88512 | 47048 | 40.5 / 88.9 / 115.8 | 70.6 / 134.8 / 344.0 | +30.0 | +45.9 | +228.1 |
| 8 | 109275 | 48885 | 66.3 / 116.3 / 283.9 | 150.4 / 284.4 / 375.1 | +84.1 | +168.1 | +91.1 |
| 16 | 89309 | 43978 | 171.1 / 267.4 / 425.6 | 347.5 / 526.7 / 700.2 | +176.4 | +259.3 | +274.6 |

Both runs reported 0 errors at every level. The proxy's own `proxy_overhead` series (time inside the proxy minus time waiting on the upstream, over the last 16384 requests, which is mostly the 16-client run) had p50 / p95 / p99 of 168 / 283 / 442 µs in run 1 and 152 / 246 / 295 µs in run 2.

**How to read these numbers.** Proxied throughput was 31–57 % of direct. That is mostly structural on this machine:
- A proxied request crosses loopback twice and wakes two more processes' worth of threads.
- Every thread is competing for the same 2 vCPUs, so at 8–16 clients the extra latency is largely CPU queueing rather than proxy work.

The figures also vary noticeably between runs on this shared VM. For example, 8-client direct throughput was 77,400 req/s in one run and 109,275 in the next. Compare the direct and proxied columns within a run, not absolute numbers across machines. On a host where the clients, the proxy and the upstream each have their own cores, expect very different absolute numbers.

## Limitations

- HTTP/1.1 only: no TLS termination, no HTTP/2, and `Upgrade`/WebSocket is stripped rather than tunnelled. `CONNECT` returns `501`.
- Request bodies are buffered (bounded) to make replay possible. Response bodies are streamed.
- Rate limiting is keyed by the TCP peer address and does not trust `X-Forwarded-For`.
- Upstream hosts are resolved once at startup.
- Health-check and breaker thresholds are global, not per upstream.
- The Docker image and the GitHub Actions workflow were written but not run in this environment, because no Docker daemon was available. The same CMake build and test commands the Dockerfile uses were run directly and passed 66/66.

## Layout

```
include/sentinel/{http,balancer,resilience,metrics,proxy}/*.hpp   public headers
src/…/*.cpp, src/main.cpp                                          implementation + CLI
tests/test_*.cpp                                                   GoogleTest suites
tests/support/{mock_upstream,http_client}.hpp                      test/bench helpers
bench/load_bench.cpp                                               direct vs proxied benchmark
scripts/verify.sh                                                  ASan+UBSan / TSan / Release matrix
```
