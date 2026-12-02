#include "asyncnet/latency_histogram.hpp"

#include <algorithm>
#include <bit>
#include <cmath>

namespace asyncnet {

std::size_t LatencyHistogram::bucketIndex(std::uint64_t nanos) {
    if (nanos < kSubBuckets) {
        return static_cast<std::size_t>(nanos); // exact buckets for tiny values
    }
    // exponent >= kSubBucketBits here. The top kSubBucketBits+1 bits of the
    // value (leading 1 included) pick the sub-bucket within its power of two.
    const std::size_t exponent = static_cast<std::size_t>(std::bit_width(nanos)) - 1;
    const std::size_t shift = exponent - kSubBucketBits;
    const std::size_t top = static_cast<std::size_t>(nanos >> shift); // in [kSubBuckets, 2*kSubBuckets)
    return (exponent - kSubBucketBits + 1) * kSubBuckets + (top - kSubBuckets);
}

std::uint64_t LatencyHistogram::bucketUpperBound(std::size_t index) {
    if (index < kSubBuckets) {
        return index;
    }
    const std::size_t exponent = index / kSubBuckets + kSubBucketBits - 1;
    const std::size_t shift = exponent - kSubBucketBits;
    const std::uint64_t top = index % kSubBuckets + kSubBuckets;
    // ((top + 1) << shift) - 1, written to stay in range for the very last
    // bucket, whose exclusive end would be 2^64.
    return (top << shift) + ((std::uint64_t{1} << shift) - 1);
}

void LatencyHistogram::record(Duration latency) {
    const std::uint64_t nanos =
        latency.count() < 0 ? 0 : static_cast<std::uint64_t>(latency.count());
    ++buckets_[bucketIndex(nanos)];
    ++count_;
    min_ = std::min(min_, nanos);
    max_ = std::max(max_, nanos);
    sumNanos_ += static_cast<long double>(nanos);
}

LatencyHistogram::Duration LatencyHistogram::mean() const {
    if (count_ == 0) {
        return Duration(0);
    }
    return Duration(static_cast<Duration::rep>(std::llround(sumNanos_ / count_)));
}

LatencyHistogram::Duration LatencyHistogram::percentile(double percent) const {
    if (count_ == 0) {
        return Duration(0);
    }
    percent = std::clamp(percent, 0.0, 100.0);
    // Rank of the requested sample, 1-based (nearest-rank method).
    const auto rank = std::max<std::uint64_t>(
        1, static_cast<std::uint64_t>(std::ceil(percent / 100.0 * static_cast<double>(count_))));

    std::uint64_t seen = 0;
    for (std::size_t i = 0; i < kBucketCount; ++i) {
        seen += buckets_[i];
        if (seen >= rank) {
            const std::uint64_t bound = std::clamp(bucketUpperBound(i), min_, max_);
            return Duration(static_cast<Duration::rep>(bound));
        }
    }
    return Duration(static_cast<Duration::rep>(max_)); // unreachable: seen reaches count_
}

} // namespace asyncnet
