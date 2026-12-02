#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>

namespace asyncnet {

// Fixed-size log-linear latency histogram: each power-of-two range of
// nanoseconds is split into 8 equal sub-buckets, so any recorded value lands
// in a bucket at most 12.5% wide relative to its value. Recording is O(1)
// and never allocates. Percentiles are reported as the upper bound of the
// bucket containing them (clamped to the observed min/max) -- documented
// approximations, good enough for live server-side visibility. Precise
// client-side latency measurement is the M3 load generator's job.
class LatencyHistogram {
public:
    using Duration = std::chrono::nanoseconds;

    void record(Duration latency);

    std::uint64_t count() const { return count_; }
    Duration min() const { return Duration(count_ == 0 ? 0 : min_); }
    Duration max() const { return Duration(max_); }
    Duration mean() const;

    // `percent` in [0, 100]. Returns 0 when nothing has been recorded.
    Duration percentile(double percent) const;

    // Exposed for tests: the bucket a value lands in, and the largest value
    // that bucket can hold.
    static std::size_t bucketIndex(std::uint64_t nanos);
    static std::uint64_t bucketUpperBound(std::size_t index);

    static constexpr std::size_t kSubBucketBits = 3; // 8 sub-buckets per power of two
    static constexpr std::size_t kSubBuckets = std::size_t{1} << kSubBucketBits;
    // Values below kSubBuckets get one exact bucket each; every exponent from
    // kSubBucketBits up to 63 then gets kSubBuckets buckets.
    static constexpr std::size_t kBucketCount = kSubBuckets + (64 - kSubBucketBits) * kSubBuckets;

private:
    std::array<std::uint64_t, kBucketCount> buckets_{};
    std::uint64_t count_ = 0;
    std::uint64_t min_ = UINT64_MAX;
    std::uint64_t max_ = 0;
    // Sum kept as a long double so a long-running server can't overflow it.
    long double sumNanos_ = 0;
};

} // namespace asyncnet
