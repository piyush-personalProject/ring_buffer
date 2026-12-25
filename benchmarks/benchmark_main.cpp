#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "RingBuffer.h"

namespace {

constexpr std::size_t kCapacity = 1024;

struct TimedMessage {
    std::uint64_t sequence = 0;
    std::uint64_t produced_ns = 0;
};

struct ThroughputResult {
    double messages_per_second = 0.0;
    std::uint64_t errors = 0;
};

struct LatencyResult {
    std::uint64_t p50_ns = 0;
    std::uint64_t p99_ns = 0;
    std::uint64_t p999_ns = 0;
    std::uint64_t max_ns = 0;
    std::uint64_t errors = 0;
};

inline std::uint64_t nowNs() noexcept {
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count());
}

inline void cpuRelax() noexcept {
#if defined(__x86_64__) || defined(__i386__)
    __builtin_ia32_pause();
#elif defined(__aarch64__)
    asm volatile("yield" ::: "memory");
#else
    std::this_thread::yield();
#endif
}

inline void waitForStart(std::atomic<int>& ready, const std::atomic<bool>& go) {
    ready.fetch_add(1, std::memory_order_release);
    while (!go.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
}

template <typename T>
class RingAdapter {
public:
    bool tryPush(const T& value) { return ring_.push(value); }

    bool tryPop(T& out) {
        auto value = ring_.pop();
        if (!value) {
            return false;
        }
        out = std::move(*value);
        return true;
    }

private:
    RingBuffer<T, kCapacity> ring_;
};

// Canonical blocking queue: std::mutex + condition_variable over fixed storage.
template <typename T>
class BlockingMutexQueue {
public:
    bool tryPush(const T& value) {
        std::unique_lock lock(mutex_);
        not_full_.wait(lock, [&] { return tail_ - head_ < kCapacity; });
        data_[tail_ % kCapacity] = value;
        ++tail_;
        lock.unlock();
        not_empty_.notify_one();
        return true;
    }

    bool tryPop(T& out) {
        std::unique_lock lock(mutex_);
        not_empty_.wait(lock, [&] { return head_ != tail_; });
        out = data_[head_ % kCapacity];
        ++head_;
        lock.unlock();
        not_full_.notify_one();
        return true;
    }

private:
    std::mutex mutex_;
    std::condition_variable not_empty_;
    std::condition_variable not_full_;
    std::array<T, kCapacity> data_{};
    std::size_t head_ = 0;
    std::size_t tail_ = 0;
};

// Busy-wait mutex queue: same ring storage as the lock-free buffer, but every
// access needs the mutex. Used as a fairness control for the spinning ring.
template <typename T>
class SpinMutexQueue {
public:
    bool tryPush(const T& value) {
        std::unique_lock lock(mutex_, std::try_to_lock);
        if (!lock.owns_lock() || tail_ - head_ == kCapacity) {
            return false;
        }
        data_[tail_ % kCapacity] = value;
        ++tail_;
        return true;
    }

    bool tryPop(T& out) {
        std::unique_lock lock(mutex_, std::try_to_lock);
        if (!lock.owns_lock() || head_ == tail_) {
            return false;
        }
        out = data_[head_ % kCapacity];
        ++head_;
        return true;
    }

private:
    std::mutex mutex_;
    std::array<T, kCapacity> data_{};
    std::size_t head_ = 0;
    std::size_t tail_ = 0;
};

template <typename Adapter>
ThroughputResult runThroughput(std::size_t messages, std::uint64_t& errors) {
    Adapter queue;
    const std::uint64_t total = static_cast<std::uint64_t>(messages);
    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    std::uint64_t consumerErrors = 0;
    std::chrono::steady_clock::time_point finish{};

    std::thread producer([&] {
        waitForStart(ready, go);
        for (std::uint64_t sequence = 0; sequence < total; ++sequence) {
            while (!queue.tryPush(sequence)) {
                cpuRelax();
            }
        }
    });

    std::thread consumer([&] {
        waitForStart(ready, go);
        std::uint64_t expected = 0;
        for (std::uint64_t i = 0; i < total; ++i) {
            std::uint64_t value = 0;
            while (!queue.tryPop(value)) {
                cpuRelax();
            }
            if (value != expected) {
                ++consumerErrors;
            }
            ++expected;
        }
        finish = std::chrono::steady_clock::now();
    });

    while (ready.load(std::memory_order_acquire) < 2) {
        std::this_thread::yield();
    }

    const auto start = std::chrono::steady_clock::now();
    go.store(true, std::memory_order_release);

    producer.join();
    consumer.join();

    const double seconds = std::chrono::duration<double>(finish - start).count();
    errors += consumerErrors;
    return {static_cast<double>(messages) / seconds / 1e6, consumerErrors};
}

std::uint64_t percentile(const std::vector<std::uint64_t>& sorted, double p) {
    if (sorted.empty()) {
        return 0;
    }
    const double rank = std::ceil(p * static_cast<double>(sorted.size()));
    const auto index = static_cast<std::size_t>(
        std::max(0.0, std::min(rank - 1.0, static_cast<double>(sorted.size() - 1))));
    return sorted[index];
}

template <typename Adapter>
LatencyResult runLatency(std::size_t messages, std::uint64_t& errors) {
    Adapter queue;
    const std::uint64_t total = static_cast<std::uint64_t>(messages);
    std::vector<std::uint64_t> latencies(messages);
    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    std::uint64_t consumerErrors = 0;
    std::chrono::steady_clock::time_point finish{};

    std::thread producer([&] {
        waitForStart(ready, go);
        for (std::uint64_t sequence = 0; sequence < total; ++sequence) {
            const TimedMessage message{sequence, nowNs()};
            while (!queue.tryPush(message)) {
                cpuRelax();
            }
        }
    });

    std::thread consumer([&] {
        waitForStart(ready, go);
        for (std::uint64_t i = 0; i < total; ++i) {
            TimedMessage message;
            while (!queue.tryPop(message)) {
                cpuRelax();
            }
            if (message.sequence != i) {
                ++consumerErrors;
            }
            const std::uint64_t done = nowNs();
            latencies[static_cast<std::size_t>(i)] =
                done >= message.produced_ns ? done - message.produced_ns : 0;
        }
        finish = std::chrono::steady_clock::now();
    });

    while (ready.load(std::memory_order_acquire) < 2) {
        std::this_thread::yield();
    }

    go.store(true, std::memory_order_release);
    producer.join();
    consumer.join();
    (void)finish;

    std::sort(latencies.begin(), latencies.end());
    const LatencyResult result{
        percentile(latencies, 0.50),
        percentile(latencies, 0.99),
        percentile(latencies, 0.999),
        latencies.empty() ? 0 : latencies.back(),
        consumerErrors,
    };
    errors += consumerErrors;
    return result;
}

template <template <typename> class Queue>
void benchmarkImplementation(const char* implementation,
                             std::size_t messages,
                             std::size_t warmup,
                             int trials) {
    if (warmup > 0) {
        std::uint64_t ignoredErrors = 0;
        (void)runLatency<Queue<TimedMessage>>(warmup, ignoredErrors);
    }

    for (int trial = 1; trial <= trials; ++trial) {
        std::uint64_t errors = 0;
        const ThroughputResult throughput =
            runThroughput<Queue<std::uint64_t>>(messages, errors);
        const LatencyResult latency =
            runLatency<Queue<TimedMessage>>(messages, errors);

        std::printf("cpp,%s,%zu,%d,%.3f,%llu,%llu,%llu,%llu,%llu\n",
                    implementation,
                    messages,
                    trial,
                    throughput.messages_per_second,
                    static_cast<unsigned long long>(latency.p50_ns),
                    static_cast<unsigned long long>(latency.p99_ns),
                    static_cast<unsigned long long>(latency.p999_ns),
                    static_cast<unsigned long long>(latency.max_ns),
                    static_cast<unsigned long long>(errors));
        std::fflush(stdout);
    }
}

void printUsage(const char* program) {
    std::printf(
        "Usage: %s [--messages N] [--warmup N] [--trials N] "
        "[--impl all|ring|mutex_blocking|mutex_spin]\n"
        "Outputs CSV: language,implementation,messages,trial,throughput_mps,"
        "p50_ns,p99_ns,p999_ns,max_ns,errors\n",
        program);
}

bool parsePositive(const char* text, std::size_t& out) {
    if (text == nullptr || *text == '\0') {
        return false;
    }
    char* end = nullptr;
    const unsigned long long value = std::strtoull(text, &end, 10);
    if (end == text || *end != '\0' || value == 0) {
        return false;
    }
    out = static_cast<std::size_t>(value);
    return true;
}

bool parseInt(const char* text, int& out) {
    if (text == nullptr || *text == '\0') {
        return false;
    }
    char* end = nullptr;
    const long value = std::strtol(text, &end, 10);
    if (end == text || *end != '\0' || value <= 0) {
        return false;
    }
    out = static_cast<int>(value);
    return true;
}

} // namespace

int main(int argc, char** argv) {
    std::size_t messages = 2'000'000;
    std::size_t warmup = 200'000;
    int trials = 5;
    std::string implementation = "all";

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        auto nextValue = [&](const char* name) -> const char* {
            if (i + 1 >= argc) {
                std::fprintf(stderr, "Missing value for %s\n", name);
                std::exit(2);
            }
            return argv[++i];
        };

        if (arg == "--help" || arg == "-h") {
            printUsage(argv[0]);
            return 0;
        }
        if (arg == "--messages") {
            if (!parsePositive(nextValue("--messages"), messages)) {
                std::fprintf(stderr, "Invalid --messages value\n");
                return 2;
            }
        } else if (arg == "--warmup") {
            if (!parsePositive(nextValue("--warmup"), warmup)) {
                std::fprintf(stderr, "Invalid --warmup value\n");
                return 2;
            }
        } else if (arg == "--trials") {
            if (!parseInt(nextValue("--trials"), trials)) {
                std::fprintf(stderr, "Invalid --trials value\n");
                return 2;
            }
        } else if (arg == "--impl") {
            implementation = nextValue("--impl");
            if (implementation != "all" && implementation != "ring" &&
                implementation != "mutex_blocking" &&
                implementation != "mutex_spin") {
                std::fprintf(stderr, "Unknown --impl value: %s\n", implementation.c_str());
                return 2;
            }
        } else {
            std::fprintf(stderr, "Unknown argument: %s\n", arg.c_str());
            printUsage(argv[0]);
            return 2;
        }
    }

#if RING_BUFFER_CACHE_LINE_BYTES > 0
    constexpr const char* kRingImplementation = "ring_padded";
#else
    constexpr const char* kRingImplementation = "ring_unpadded";
#endif

    std::printf(
        "language,implementation,messages,trial,throughput_mps,p50_ns,p99_ns,"
        "p999_ns,max_ns,errors\n");

    if (implementation == "all" || implementation == "ring") {
        benchmarkImplementation<RingAdapter>(
            kRingImplementation, messages, warmup, trials);
    }
    if (implementation == "all" || implementation == "mutex_blocking") {
        benchmarkImplementation<BlockingMutexQueue>(
            "mutex_blocking", messages, warmup, trials);
    }
    if (implementation == "all" || implementation == "mutex_spin") {
        benchmarkImplementation<SpinMutexQueue>(
            "mutex_spin", messages, warmup, trials);
    }

    return 0;
}
