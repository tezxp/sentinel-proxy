// Lock-free request telemetry.
//
// The hot request path only performs relaxed atomic increments and one
// fetch_add + store into a fixed-size circular latency buffer; it never takes a
// mutex or allocates. Readers (the /_sentinel/metrics endpoint) copy the ring
// and sort the copy off the hot path.
#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace sentinel::metrics {

// Multi-producer circular buffer of latency samples (microseconds). Writers
// claim a slot with fetch_add on an atomic head index and store the sample.
// Slots hold sample+1 so that 0 means "never written".
class LatencyRing {
public:
    explicit LatencyRing(std::size_t capacity_pow2 = 16384);

    void record(std::uint64_t micros) noexcept;
    // Copies up to capacity most recent samples (order unspecified).
    [[nodiscard]] std::vector<std::uint32_t> snapshot() const;
    [[nodiscard]] std::uint64_t total_recorded() const noexcept { return head_.load(std::memory_order_relaxed); }
    [[nodiscard]] std::size_t capacity() const noexcept { return mask_ + 1; }

private:
    std::size_t mask_;
    std::unique_ptr<std::atomic<std::uint32_t>[]> slots_;
    alignas(64) std::atomic<std::uint64_t> head_{0};
};

struct Percentiles {
    double p50 = 0;
    double p95 = 0;
    double p99 = 0;
    double max = 0;
    std::size_t samples = 0;
};

// Nearest-rank percentiles; sorts `samples` in place.
[[nodiscard]] Percentiles compute_percentiles(std::vector<std::uint32_t>& samples);

// Per-second request counters in a ring of packed [epoch:32 | count:32] words.
class RateCounter {
public:
    using Clock = std::chrono::steady_clock;
    static constexpr std::size_t kSlots = 64;

    RateCounter() noexcept;
    void add(Clock::time_point now) noexcept;
    // Average requests/second over the `seconds` complete seconds before `now`.
    [[nodiscard]] double rate(Clock::time_point now, unsigned seconds) const noexcept;

private:
    std::array<std::atomic<std::uint64_t>, kSlots> slots_{};
};

struct UpstreamView {
    std::string name;
    std::string address;
    std::string circuit_state;
    bool healthy = true;
    std::int64_t active_requests = 0;
    std::uint64_t requests = 0;
    std::uint64_t failures = 0;
    std::uint64_t times_opened = 0;
};

class Metrics {
public:
    using Clock = std::chrono::steady_clock;

    Metrics();

    void connection_opened() noexcept;
    void connection_closed() noexcept;

    // Records a completed proxied request. `upstream_us` is the time spent
    // waiting on the upstream (0 for locally generated responses).
    void record_request(int status, std::uint64_t total_us, std::uint64_t upstream_us, bool proxied) noexcept;
    void record_rate_limited() noexcept { rate_limited_.fetch_add(1, std::memory_order_relaxed); }
    void record_upstream_error() noexcept { upstream_errors_.fetch_add(1, std::memory_order_relaxed); }
    void record_retry() noexcept { retries_.fetch_add(1, std::memory_order_relaxed); }

    [[nodiscard]] std::int64_t active_connections() const noexcept {
        return active_connections_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::uint64_t requests_total() const noexcept { return requests_.load(std::memory_order_relaxed); }
    [[nodiscard]] std::uint64_t rate_limited_total() const noexcept {
        return rate_limited_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] std::uint64_t retries_total() const noexcept { return retries_.load(std::memory_order_relaxed); }
    [[nodiscard]] std::uint64_t upstream_errors_total() const noexcept {
        return upstream_errors_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] Percentiles overhead_percentiles() const;
    [[nodiscard]] Percentiles total_percentiles() const;

    [[nodiscard]] std::string to_json(const std::vector<UpstreamView>& upstreams) const;

private:
    Clock::time_point started_;
    alignas(64) std::atomic<std::int64_t> active_connections_{0};
    std::atomic<std::uint64_t> total_connections_{0};
    alignas(64) std::atomic<std::uint64_t> requests_{0};
    std::array<std::atomic<std::uint64_t>, 6> status_classes_{};  // index = status / 100 (1..5), 0 = other
    std::atomic<std::uint64_t> rate_limited_{0};
    std::atomic<std::uint64_t> upstream_errors_{0};
    std::atomic<std::uint64_t> retries_{0};
    LatencyRing total_latency_;
    LatencyRing upstream_latency_;
    LatencyRing overhead_latency_;
    RateCounter rps_;
};

}  // namespace sentinel::metrics
