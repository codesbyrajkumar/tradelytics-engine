#include <atomic>
#include <cstddef>

#include <gtest/gtest.h>

#include "tradelytics/core/version.hpp"

namespace {

TEST(EnvironmentSmokeTest, EngineMetadataIsValid) {
    EXPECT_EQ(tradelytics::core::engine_name(), "tradelytics-engine");
    EXPECT_EQ(tradelytics::core::engine_version(), "0.1.0");
}

TEST(EnvironmentSmokeTest, SizeTAtomicIsAlwaysLockFree) {
    EXPECT_TRUE(std::atomic<std::size_t>::is_always_lock_free);
}

TEST(EnvironmentSmokeTest, CacheLineSizeIsPowerOfTwo) {
    constexpr std::size_t kSize = tradelytics::core::kCacheLineSize;
    EXPECT_GT(kSize, 0U);
    EXPECT_EQ(kSize & (kSize - 1U), 0U);
}

}
