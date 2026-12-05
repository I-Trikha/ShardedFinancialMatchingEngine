#pragma once

#include "types.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <limits>

namespace nexus {

// ============================================================================
// LOG-LINEAR LATENCY HISTOGRAM (O(1) record, 1 KB footprint)
//   4 linear sub-buckets per power-of-2 bin, covering 0 ns .. ~4.29 seconds.
// ============================================================================
class LatencyHistogram {
private:
    static constexpr size_t NUM_POW2    = 32;
    static constexpr size_t SUB_BUCKETS = 4;
    static constexpr size_t NUM_BUCKETS = NUM_POW2 * SUB_BUCKETS; // 128

    std::array<uint64_t, NUM_BUCKETS> buckets_{};
    uint64_t count_    = 0;
    uint64_t total_ns_ = 0;
    uint64_t min_ns_   = std::numeric_limits<uint64_t>::max();
    uint64_t max_ns_   = 0;

    static size_t bucket_for(uint64_t ns) noexcept {
        if (ns < 4) return static_cast<size_t>(ns);
        const unsigned msb = static_cast<unsigned>(std::bit_width(ns) - 1);
        if (msb >= NUM_POW2) return NUM_BUCKETS - 1;
        const size_t sub = static_cast<size_t>((ns >> (msb - 2)) & 0x3ULL);
        return static_cast<size_t>(msb) * SUB_BUCKETS + sub;
    }

    static uint64_t bucket_midpoint(size_t idx) noexcept {
        if (idx < 4) return static_cast<uint64_t>(idx);
        const size_t msb = idx / SUB_BUCKETS;
        const size_t sub = idx % SUB_BUCKETS;
        const uint64_t base = 1ULL << msb;
        const uint64_t step = 1ULL << (msb - 2);
        return base + static_cast<uint64_t>(sub) * step + step / 2;
    }

public:
    void record(uint64_t ns) noexcept {
        ++buckets_[bucket_for(ns)];
        ++count_;
        total_ns_ += ns;
        if (ns < min_ns_) min_ns_ = ns;
        if (ns > max_ns_) max_ns_ = ns;
    }

    void merge(const LatencyHistogram& other) noexcept {
        if (other.count_ == 0) return;
        for (size_t i = 0; i < NUM_BUCKETS; ++i) {
            buckets_[i] += other.buckets_[i];
        }
        count_    += other.count_;
        total_ns_ += other.total_ns_;
        min_ns_    = std::min(min_ns_, other.min_ns_);
        max_ns_    = std::max(max_ns_, other.max_ns_);
    }

    uint64_t percentile(double q) const noexcept {
        if (count_ == 0) return 0;
        const double clamped = std::clamp(q, 0.0, 1.0);
        const uint64_t target = std::max<uint64_t>(
            1, static_cast<uint64_t>(clamped * static_cast<double>(count_) + 0.999999)
        );
        uint64_t cum = 0;
        for (size_t i = 0; i < NUM_BUCKETS; ++i) {
            cum += buckets_[i];
            if (cum >= target) {
                return std::min(bucket_midpoint(i), max_ns_);
            }
        }
        return max_ns_;
    }

    LatencyStats stats() const noexcept {
        if (count_ == 0) return {};
        return LatencyStats{
            count_,
            min_ns_,
            total_ns_ / count_,
            percentile(0.50),
            percentile(0.95),
            percentile(0.99),
            percentile(0.999),
            max_ns_
        };
    }

    void reset() noexcept {
        buckets_.fill(0);
        count_    = 0;
        total_ns_ = 0;
        min_ns_   = std::numeric_limits<uint64_t>::max();
        max_ns_   = 0;
    }
};

} // namespace nexus
