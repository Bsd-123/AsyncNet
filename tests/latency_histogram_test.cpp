#include "asyncnet/latency_histogram.hpp"

#include <chrono>
#include <cstdint>
#include <vector>

#include <gtest/gtest.h>

using asyncnet::LatencyHistogram;
using namespace std::chrono_literals;

TEST(LatencyHistogram, EveryValueLandsInABucketThatContainsIt) {
    std::vector<std::uint64_t> values;
    for (std::uint64_t v = 0; v < 5000; ++v) values.push_back(v);
    for (int bit = 0; bit < 64; ++bit) {
        const std::uint64_t p = std::uint64_t{1} << bit;
        values.push_back(p);
        values.push_back(p - 1);
        values.push_back(p + 1);
    }
    values.push_back(UINT64_MAX);

    for (const std::uint64_t v : values) {
        const std::size_t idx = LatencyHistogram::bucketIndex(v);
        ASSERT_LT(idx, LatencyHistogram::kBucketCount) << "v=" << v;
        EXPECT_LE(v, LatencyHistogram::bucketUpperBound(idx)) << "v=" << v;
        if (idx > 0) {
            EXPECT_GT(v, LatencyHistogram::bucketUpperBound(idx - 1)) << "v=" << v;
        }
        // Bucket width bounds the reporting error to 1/8 of the value.
        if (v >= LatencyHistogram::kSubBuckets) {
            EXPECT_LE(LatencyHistogram::bucketUpperBound(idx) - v, v / 8) << "v=" << v;
        }
    }
}

TEST(LatencyHistogram, EmptyHistogramReportsZeros) {
    LatencyHistogram h;
    EXPECT_EQ(h.count(), 0u);
    EXPECT_EQ(h.min(), 0ns);
    EXPECT_EQ(h.max(), 0ns);
    EXPECT_EQ(h.mean(), 0ns);
    EXPECT_EQ(h.percentile(50), 0ns);
    EXPECT_EQ(h.percentile(99), 0ns);
}

TEST(LatencyHistogram, SingleSampleIsEveryPercentileExactly) {
    LatencyHistogram h;
    h.record(12345ns);
    // Clamping to the observed min/max makes a lone sample exact, even
    // though its bucket is wider than one nanosecond.
    EXPECT_EQ(h.percentile(0), 12345ns);
    EXPECT_EQ(h.percentile(50), 12345ns);
    EXPECT_EQ(h.percentile(100), 12345ns);
    EXPECT_EQ(h.mean(), 12345ns);
}

TEST(LatencyHistogram, PercentilesOfUniformSamplesAreWithinOneBucket) {
    LatencyHistogram h;
    for (int us = 1; us <= 1000; ++us) {
        h.record(std::chrono::microseconds(us));
    }

    EXPECT_EQ(h.count(), 1000u);
    EXPECT_EQ(h.min(), 1us);
    EXPECT_EQ(h.max(), 1000us);
    EXPECT_EQ(h.mean(), 500500ns);

    const auto withinOneBucket = [](std::chrono::nanoseconds reported,
                                    std::chrono::nanoseconds exact) {
        // Reported value is a bucket upper bound: never below the true
        // value, and at most 12.5% above it.
        return reported >= exact && reported.count() <= exact.count() + exact.count() / 8;
    };
    EXPECT_TRUE(withinOneBucket(h.percentile(50), 500us)) << h.percentile(50).count();
    EXPECT_TRUE(withinOneBucket(h.percentile(95), 950us)) << h.percentile(95).count();
    EXPECT_TRUE(withinOneBucket(h.percentile(99), 990us)) << h.percentile(99).count();
    EXPECT_EQ(h.percentile(100), 1000us);
}

TEST(LatencyHistogram, NegativeDurationIsRecordedAsZero) {
    LatencyHistogram h;
    h.record(-5ns);
    EXPECT_EQ(h.count(), 1u);
    EXPECT_EQ(h.max(), 0ns);
}
