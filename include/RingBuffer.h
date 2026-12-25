#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <optional>
#include <utility>

// Bytes of alignment applied to each atomic cursor. Defaults to a 64-byte cache
// line so the producer-owned tail_ and consumer-owned head_ never share a line.
// Define RING_BUFFER_CACHE_LINE_BYTES=0 before including this header to build
// the deliberately unpadded variant used by the false-sharing experiments.
#ifndef RING_BUFFER_CACHE_LINE_BYTES
#define RING_BUFFER_CACHE_LINE_BYTES 64
#endif

// Fixed-capacity, lock-free single-producer/single-consumer (SPSC) FIFO ring buffer.
//
// Threading contract:
// - At most one thread may call push() at a time (the producer).
// - At most one thread may call pop() at a time (the consumer).
// - Producer and consumer may run concurrently with each other.
// - clear() must only be called while no other thread is accessing the buffer.
//
// head_ and tail_ are monotonically increasing counters. Using counters instead
// of wrapped indices lets us distinguish full (tail - head == Capacity) from
// empty (tail - head == 0) while using every slot in the buffer.
template <typename T, std::size_t Capacity>
class RingBuffer {
    static_assert(Capacity > 0, "RingBuffer capacity must be greater than zero");

public:
    using value_type = T;

    // Producer only. Returns false if the buffer is full.
    bool push(const T& value) {
        const std::size_t tail = tail_.load(std::memory_order_relaxed);
        // Acquire pairs with the consumer's release store of head_, so the
        // consumer's move out of this slot happens-before we overwrite it.
        if (tail - head_.load(std::memory_order_acquire) == Capacity) {
            return false;
        }
        data_[index(tail)] = value;
        // Release publishes the write to data_ before the slot becomes visible.
        tail_.store(tail + 1, std::memory_order_release);
        return true;
    }

    // Producer only. Returns false if the buffer is full.
    bool push(T&& value) {
        const std::size_t tail = tail_.load(std::memory_order_relaxed);
        if (tail - head_.load(std::memory_order_acquire) == Capacity) {
            return false;
        }
        data_[index(tail)] = std::move(value);
        tail_.store(tail + 1, std::memory_order_release);
        return true;
    }

    // Consumer only. Removes and returns the oldest element, or std::nullopt if empty.
    std::optional<T> pop() {
        const std::size_t head = head_.load(std::memory_order_relaxed);
        // Acquire pairs with the producer's release store of tail_, so the
        // producer's write to data_ happens-before we read it.
        if (head == tail_.load(std::memory_order_acquire)) {
            return std::nullopt;
        }
        T value = std::move(data_[index(head)]);
        // Release publishes the removal before the slot can be reused.
        head_.store(head + 1, std::memory_order_release);
        return value;
    }

    // The observers below are safe to call concurrently, but return approximate
    // snapshots when the producer or consumer is active.
    bool empty() const noexcept {
        const std::size_t head = head_.load(std::memory_order_acquire);
        return head == tail_.load(std::memory_order_acquire);
    }

    bool full() const noexcept {
        const std::size_t head = head_.load(std::memory_order_acquire);
        const std::size_t tail = tail_.load(std::memory_order_acquire);
        return tail - head >= Capacity;
    }

    std::size_t size() const noexcept {
        const std::size_t head = head_.load(std::memory_order_acquire);
        const std::size_t tail = tail_.load(std::memory_order_acquire);
        const std::size_t count = tail - head;
        return count < Capacity ? count : Capacity;
    }

    static constexpr std::size_t capacity() noexcept { return Capacity; }
    static constexpr std::size_t cache_line_bytes() noexcept {
        return static_cast<std::size_t>(RING_BUFFER_CACHE_LINE_BYTES);
    }

    // Not thread-safe: only call when no producer or consumer is active.
    void clear() noexcept {
        head_.store(0, std::memory_order_relaxed);
        tail_.store(0, std::memory_order_relaxed);
    }

private:
    static constexpr std::size_t index(std::size_t counter) noexcept {
        return counter % Capacity;
    }

    std::array<T, Capacity> data_{};
    // Each atomic lives on its own cache line to avoid false sharing between
    // the producer (tail_) and the consumer (head_). Set
    // RING_BUFFER_CACHE_LINE_BYTES=0 to intentionally place them side by side
    // for the false-sharing benchmark.
#if RING_BUFFER_CACHE_LINE_BYTES > 0
    alignas(RING_BUFFER_CACHE_LINE_BYTES) std::atomic<std::size_t> head_{0}; // next read counter, consumer-owned
    alignas(RING_BUFFER_CACHE_LINE_BYTES) std::atomic<std::size_t> tail_{0}; // next write counter, producer-owned
#else
    std::atomic<std::size_t> head_{0}; // next read counter, consumer-owned
    std::atomic<std::size_t> tail_{0}; // next write counter, producer-owned
#endif
};
