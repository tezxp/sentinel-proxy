#include "sentinel/metrics/ring_metrics.hpp"

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdio>

namespace sentinel::metrics {

// ---------------------------------------------------------------- LatencyRing

LatencyRing::LatencyRing(std::size_t capacity_pow2)
    : mask_(std::bit_ceil(std::max<std::size_t>(capacity_pow2, 2)) - 1),
      slots_(std::make_unique<std::atomic<std::uint32_t>[]>(mask_ + 1)) {
    for (std::size_t i = 0; i <= mask_; ++i) {
        slots_[i].store(0, std::memory_order_relaxed);
    }
}

void LatencyRing::record(std::uint64_t micros) noexcept {
    const auto v = static_cast<std::uint32_t>(std::min<std::uint64_t>(micros, 0xFFFFFFFEULL) + 1);
    const auto idx = head_.fetch_add(1, std::memory_order_relaxed);
    slots_[idx & mask_].store(v, std::memory_order_relaxed);
}

std::vector<std::uint32_t> LatencyRing::snapshot() const {
    const auto n = static_cast<std::size_t>(std::min<std::uint64_t>(head_.load(std::memory_order_relaxed), mask_ + 1));
    std::vector<std::uint32_t> out;
    out.reserve(n);
    for (std::size_t i = 0; i < n; ++i) {
        const auto v = slots_[i].load(std::memory_order_relaxed);
        if (v != 0) {  // slot claimed but not yet written
            out.push_back(v - 1);
        }
    }
    return out;
}

Percentiles compute_percentiles(std::vector<std::uint32_t>& samples) {
    Percentiles p;
    p.samples = samples.size();
    if (samples.empty()) {
        return p;
    }
    std::sort(samples.begin(), samples.end());
    const auto rank = [&](double q) {
        const auto n = static_cast<double>(samples.size());
        auto idx = static_cast<std::size_t>(std::ceil(q * n));
        idx = std::clamp<std::size_t>(idx, 1, samples.size()) - 1;
        return static_cast<double>(samples[idx]);
    };
    p.p50 = rank(0.50);
    p.p95 = rank(0.95);
    p.p99 = rank(0.99);
    p.max = static_cast<double>(samples.back());
    return p;
}

// ---------------------------------------------------------------- RateCounter

namespace {
constexpr std::uint64_t epoch_second(std::chrono::steady_clock::time_point t) noexcept {
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::seconds>(t.time_since_epoch()).count());
}
}  // namespace

RateCounter::RateCounter() noexcept {
    for (auto& s : slots_) {
        s.store(0, std::memory_order_relaxed);
    }
}

void RateCounter::add(Clock::time_point now) noexcept {
    const std::uint64_t sec = epoch_second(now);
    const std::uint64_t tag = (sec & 0xFFFFFFFFULL) << 32;
    auto& slot = slots_[sec % kSlots];
    std::uint64_t old = slot.load(std::memory_order_relaxed);
    while (true) {
        const std::uint64_t desired = ((old & 0xFFFFFFFF00000000ULL) == tag) ? old + 1 : (tag | 1);
        if (slot.compare_exchange_weak(old, desired, std::memory_order_relaxed)) {
            return;
        }
    }
}

double RateCounter::rate(Clock::time_point now, unsigned seconds) const noexcept {
    seconds = std::clamp(seconds, 1U, static_cast<unsigned>(kSlots - 1));
    const std::uint64_t sec = epoch_second(now);
    std::uint64_t total = 0;
    for (unsigned i = 1; i <= seconds; ++i) {
        if (sec < i) {
            break;
        }
        const std::uint64_t s = sec - i;
        const std::uint64_t w = slots_[s % kSlots].load(std::memory_order_relaxed);
        if ((w >> 32) == (s & 0xFFFFFFFFULL)) {
            total += w & 0xFFFFFFFFULL;
        }
    }
    return static_cast<double>(total) / static_cast<double>(seconds);
}

// -------------------------------------------------------------------- Metrics

Metrics::Metrics() : started_(Clock::now()) {
    for (auto& c : status_classes_) {
        c.store(0, std::memory_order_relaxed);
    }
}

void Metrics::connection_opened() noexcept {
    active_connections_.fetch_add(1, std::memory_order_relaxed);
    total_connections_.fetch_add(1, std::memory_order_relaxed);
}

void Metrics::connection_closed() noexcept { active_connections_.fetch_sub(1, std::memory_order_relaxed); }

void Metrics::record_request(int status, std::uint64_t total_us, std::uint64_t upstream_us, bool proxied) noexcept {
    requests_.fetch_add(1, std::memory_order_relaxed);
    const int cls = status / 100;
    status_classes_[(cls >= 1 && cls <= 5) ? static_cast<std::size_t>(cls) : 0].fetch_add(1,
                                                                                         std::memory_order_relaxed);
    rps_.add(Clock::now());
    total_latency_.record(total_us);
    if (proxied) {
        upstream_latency_.record(upstream_us);
        overhead_latency_.record(total_us > upstream_us ? total_us - upstream_us : 0);
    }
}

Percentiles Metrics::overhead_percentiles() const {
    auto s = overhead_latency_.snapshot();
    return compute_percentiles(s);
}

Percentiles Metrics::total_percentiles() const {
    auto s = total_latency_.snapshot();
    return compute_percentiles(s);
}

namespace {
void append_json_string(std::string& out, std::string_view s) {
    out.push_back('"');
    for (const char c : s) {
        switch (c) {
            case '"': out.append("\\\""); break;
            case '\\': out.append("\\\\"); break;
            case '\n': out.append("\\n"); break;
            case '\r': out.append("\\r"); break;
            case '\t': out.append("\\t"); break;
            default:
                if (static_cast<unsigned char>(c) < 0x20) {
                    char buf[8];
                    std::snprintf(buf, sizeof buf, "\\u%04x", static_cast<unsigned>(static_cast<unsigned char>(c)));
                    out.append(buf);
                } else {
                    out.push_back(c);
                }
        }
    }
    out.push_back('"');
}

void append_number(std::string& out, double v) {
    char buf[32];
    std::snprintf(buf, sizeof buf, "%.2f", v);
    out.append(buf);
}

void append_percentiles(std::string& out, const Percentiles& p) {
    out.append("{\"p50\":");
    append_number(out, p.p50);
    out.append(",\"p95\":");
    append_number(out, p.p95);
    out.append(",\"p99\":");
    append_number(out, p.p99);
    out.append(",\"max\":");
    append_number(out, p.max);
    out.append(",\"samples\":");
    out.append(std::to_string(p.samples));
    out.push_back('}');
}
}  // namespace

std::string Metrics::to_json(const std::vector<UpstreamView>& upstreams) const {
    const auto now = Clock::now();
    auto total = total_latency_.snapshot();
    auto upstream = upstream_latency_.snapshot();
    auto overhead = overhead_latency_.snapshot();

    std::string out;
    out.reserve(1024 + upstreams.size() * 256);
    out.append("{\"uptime_seconds\":");
    append_number(out, std::chrono::duration<double>(now - started_).count());
    out.append(",\"active_connections\":");
    out.append(std::to_string(active_connections_.load(std::memory_order_relaxed)));
    out.append(",\"total_connections\":");
    out.append(std::to_string(total_connections_.load(std::memory_order_relaxed)));
    out.append(",\"requests_total\":");
    out.append(std::to_string(requests_.load(std::memory_order_relaxed)));
    out.append(",\"rps\":{\"last_1s\":");
    append_number(out, rps_.rate(now, 1));
    out.append(",\"avg_10s\":");
    append_number(out, rps_.rate(now, 10));
    out.append("},\"latency_us\":{\"total\":");
    append_percentiles(out, compute_percentiles(total));
    out.append(",\"upstream\":");
    append_percentiles(out, compute_percentiles(upstream));
    out.append(",\"proxy_overhead\":");
    append_percentiles(out, compute_percentiles(overhead));
    out.append("},\"responses\":{");
    static constexpr const char* kClassNames[] = {"other", "1xx", "2xx", "3xx", "4xx", "5xx"};
    for (std::size_t i = 0; i < status_classes_.size(); ++i) {
        if (i != 0) {
            out.push_back(',');
        }
        append_json_string(out, kClassNames[i]);
        out.push_back(':');
        out.append(std::to_string(status_classes_[i].load(std::memory_order_relaxed)));
    }
    out.append("},\"rate_limited_429\":");
    out.append(std::to_string(rate_limited_.load(std::memory_order_relaxed)));
    out.append(",\"upstream_errors\":");
    out.append(std::to_string(upstream_errors_.load(std::memory_order_relaxed)));
    out.append(",\"retries\":");
    out.append(std::to_string(retries_.load(std::memory_order_relaxed)));
    out.append(",\"upstreams\":[");
    for (std::size_t i = 0; i < upstreams.size(); ++i) {
        const auto& u = upstreams[i];
        if (i != 0) {
            out.push_back(',');
        }
        out.append("{\"name\":");
        append_json_string(out, u.name);
        out.append(",\"address\":");
        append_json_string(out, u.address);
        out.append(",\"circuit_state\":");
        append_json_string(out, u.circuit_state);
        out.append(",\"healthy\":");
        out.append(u.healthy ? "true" : "false");
        out.append(",\"active_requests\":");
        out.append(std::to_string(u.active_requests));
        out.append(",\"requests\":");
        out.append(std::to_string(u.requests));
        out.append(",\"failures\":");
        out.append(std::to_string(u.failures));
        out.append(",\"times_opened\":");
        out.append(std::to_string(u.times_opened));
        out.push_back('}');
    }
    out.append("]}");
    return out;
}

}  // namespace sentinel::metrics
