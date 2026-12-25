#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <thread>

#include "RingBuffer.h"

TEST(RingBufferTest, StartsEmpty) {
    RingBuffer<int, 4> buffer;

    EXPECT_TRUE(buffer.empty());
    EXPECT_FALSE(buffer.full());
    EXPECT_EQ(buffer.size(), 0u);
    EXPECT_EQ(buffer.capacity(), 4u);
    EXPECT_EQ(buffer.pop(), std::nullopt);
}

TEST(RingBufferTest, PopsInFifoOrder) {
    RingBuffer<int, 4> buffer;

    EXPECT_TRUE(buffer.push(1));
    EXPECT_TRUE(buffer.push(2));
    EXPECT_TRUE(buffer.push(3));

    EXPECT_EQ(buffer.size(), 3u);
    EXPECT_EQ(buffer.pop(), 1);
    EXPECT_EQ(buffer.pop(), 2);
    EXPECT_EQ(buffer.pop(), 3);
    EXPECT_TRUE(buffer.empty());
}

TEST(RingBufferTest, RejectsPushWhenFull) {
    RingBuffer<int, 3> buffer;

    EXPECT_TRUE(buffer.push(10));
    EXPECT_TRUE(buffer.push(20));
    EXPECT_TRUE(buffer.push(30));
    EXPECT_TRUE(buffer.full());
    EXPECT_EQ(buffer.size(), 3u);

    EXPECT_FALSE(buffer.push(40));
    EXPECT_EQ(buffer.size(), 3u);
    EXPECT_EQ(buffer.pop(), 10);
    EXPECT_EQ(buffer.pop(), 20);
    EXPECT_EQ(buffer.pop(), 30);
}

TEST(RingBufferTest, WrapsAroundTail) {
    RingBuffer<int, 3> buffer;

    EXPECT_TRUE(buffer.push(1));
    EXPECT_TRUE(buffer.push(2));
    EXPECT_EQ(buffer.pop(), 1);
    EXPECT_TRUE(buffer.push(3));
    EXPECT_TRUE(buffer.push(4)); // tail wraps to index 0

    EXPECT_TRUE(buffer.full());
    EXPECT_EQ(buffer.pop(), 2);
    EXPECT_EQ(buffer.pop(), 3);
    EXPECT_EQ(buffer.pop(), 4);
    EXPECT_TRUE(buffer.empty());
}

TEST(RingBufferTest, WrapsAroundHeadAndRejectsWhenFullAfterWrapping) {
    RingBuffer<int, 3> buffer;

    EXPECT_TRUE(buffer.push(1));
    EXPECT_TRUE(buffer.push(2));
    EXPECT_EQ(buffer.pop(), 1);
    EXPECT_EQ(buffer.pop(), 2);
    EXPECT_TRUE(buffer.empty());

    EXPECT_TRUE(buffer.push(10));
    EXPECT_TRUE(buffer.push(20));
    EXPECT_TRUE(buffer.push(30));
    EXPECT_TRUE(buffer.full());
    EXPECT_FALSE(buffer.push(40));

    EXPECT_EQ(buffer.pop(), 10);
    EXPECT_EQ(buffer.pop(), 20);
    EXPECT_EQ(buffer.pop(), 30);
    EXPECT_EQ(buffer.pop(), std::nullopt);
}

TEST(RingBufferTest, RepeatedWrapAroundPreservesOrder) {
    RingBuffer<int, 4> buffer;

    for (int i = 0; i < 100; ++i) {
        ASSERT_TRUE(buffer.push(i));
        ASSERT_FALSE(buffer.empty());
        EXPECT_EQ(buffer.pop(), i);
        EXPECT_TRUE(buffer.empty());
    }

    // Fill, drain, and refill across the wrap boundary.
    for (int round = 0; round < 10; ++round) {
        for (int i = 0; i < 4; ++i) {
            ASSERT_TRUE(buffer.push(round * 10 + i));
        }
        EXPECT_TRUE(buffer.full());
        for (int i = 0; i < 4; ++i) {
            EXPECT_EQ(buffer.pop(), round * 10 + i);
        }
        EXPECT_TRUE(buffer.empty());
    }
}

TEST(RingBufferTest, CapacityOneAlternatesEmptyAndFull) {
    RingBuffer<int, 1> buffer;

    EXPECT_TRUE(buffer.empty());
    EXPECT_TRUE(buffer.push(7));
    EXPECT_TRUE(buffer.full());
    EXPECT_FALSE(buffer.push(8));
    EXPECT_EQ(buffer.pop(), 7);
    EXPECT_TRUE(buffer.empty());
    EXPECT_EQ(buffer.pop(), std::nullopt);
}

TEST(RingBufferTest, WorksWithNonTrivialTypes) {
    RingBuffer<std::string, 2> buffer;

    EXPECT_TRUE(buffer.push(std::string("first")));
    EXPECT_TRUE(buffer.push("second"));
    EXPECT_FALSE(buffer.push("third"));

    EXPECT_EQ(buffer.pop(), "first");
    EXPECT_EQ(buffer.pop(), "second");
    EXPECT_EQ(buffer.pop(), std::nullopt);
}

TEST(RingBufferTest, MoveOnlyTypes) {
    RingBuffer<std::unique_ptr<int>, 2> buffer;

    EXPECT_TRUE(buffer.push(std::make_unique<int>(5)));
    auto value = buffer.pop();

    ASSERT_TRUE(value.has_value());
    EXPECT_EQ(**value, 5);
}

TEST(RingBufferTest, ClearResetsToEmptyAndReusable) {
    RingBuffer<int, 2> buffer;

    EXPECT_TRUE(buffer.push(1));
    EXPECT_TRUE(buffer.push(2));
    buffer.clear();

    EXPECT_TRUE(buffer.empty());
    EXPECT_FALSE(buffer.full());
    EXPECT_EQ(buffer.size(), 0u);
    EXPECT_EQ(buffer.pop(), std::nullopt);

    EXPECT_TRUE(buffer.push(3));
    EXPECT_TRUE(buffer.push(4));
    EXPECT_EQ(buffer.pop(), 3);
    EXPECT_EQ(buffer.pop(), 4);
}

TEST(RingBufferTest, ReportsConfiguredCacheLineAlignment) {
    using Buffer = RingBuffer<int, 4>;

    EXPECT_EQ(Buffer::cache_line_bytes(),
              static_cast<std::size_t>(RING_BUFFER_CACHE_LINE_BYTES));
#if RING_BUFFER_CACHE_LINE_BYTES > 0
    EXPECT_GE(alignof(Buffer), static_cast<std::size_t>(RING_BUFFER_CACHE_LINE_BYTES));
#endif
}

TEST(RingBufferTest, SpscStressDeliversTenMillionTicksInOrder) {
    constexpr std::size_t kTicks = 10'000'000;
    constexpr std::size_t kCapacity = 1024;

    RingBuffer<std::uint64_t, kCapacity> buffer;
    std::atomic<bool> producerDone{false};

    // Only the consumer thread touches these two variables.
    std::uint64_t consumed = 0;
    bool sequenceOk = true;

    auto consumeOne = [&](std::uint64_t value) {
        if (value != consumed) {
            sequenceOk = false;
        }
        ++consumed;
    };

    std::thread producer([&] {
        for (std::uint64_t tick = 0; tick < kTicks; ++tick) {
            while (!buffer.push(tick)) {
                std::this_thread::yield();
            }
        }
        producerDone.store(true, std::memory_order_release);
    });

    std::thread consumer([&] {
        while (true) {
            if (auto value = buffer.pop()) {
                consumeOne(*value);
                continue;
            }
            if (producerDone.load(std::memory_order_acquire)) {
                // Drain anything published before the producer finished.
                while (auto value = buffer.pop()) {
                    consumeOne(*value);
                }
                break;
            }
            std::this_thread::yield();
        }
    });

    producer.join();
    consumer.join();

    EXPECT_EQ(consumed, kTicks);
    EXPECT_TRUE(sequenceOk);
    EXPECT_TRUE(buffer.empty());
    EXPECT_EQ(buffer.size(), 0u);
}
