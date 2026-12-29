import java.lang.invoke.MethodHandles;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import jdk.internal.vm.annotation.Contended;
import java.lang.invoke.VarHandle;
import java.util.Arrays;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Java comparison harness for the C++ SPSC ring buffer benchmark.
 *
 * The protocol mirrors benchmarks/benchmark_main.cpp:
 *   1. throughput phase: N messages, payload = sequence number, no timestamps
 *   2. latency phase:    N messages, payload = System.nanoTime() timestamp
 *   3. warmup once, then --trials measured trials per implementation
 *
 * Run one implementation per JVM (--impl ring, ring_contended_cached, ring_offheap_cached or mutex) for monomorphic
 * call sites and the cleanest JIT profile.
 */
public final class RingBufferBench {
    private static final int CAPACITY = 1024;

    private RingBufferBench() {}

    static final class LongBox {
        long value;
    }

    interface LongQueue {
        boolean tryPush(long value);
        boolean tryPop(LongBox out);
    }

    /**
     * Lock-free SPSC ring buffer using VarHandle acquire/release accesses.
     * head and tail live in the same long[] but 16 elements (128 bytes) apart
     * so they sit on different cache lines.
     */
    static final class SpscRingBuffer implements LongQueue {
        private static final VarHandle LONGS =
                MethodHandles.arrayElementVarHandle(long[].class);
        private static final int HEAD = 0;
        private static final int TAIL = 16;

        private final long[] data;
        private final long[] counters = new long[32]; // padded counter arena
        private final int mask;

        SpscRingBuffer(int capacity) {
            if (Integer.bitCount(capacity) != 1) {
                throw new IllegalArgumentException("capacity must be a power of two");
            }
            data = new long[capacity];
            mask = capacity - 1;
        }

        @Override
        public boolean tryPush(long value) {
            final long tail = (long) LONGS.getAcquire(counters, TAIL);
            if (tail - (long) LONGS.getAcquire(counters, HEAD) >= data.length) {
                return false;
            }
            data[(int) (tail & mask)] = value;
            LONGS.setRelease(counters, TAIL, tail + 1);
            return true;
        }

        @Override
        public boolean tryPop(LongBox out) {
            final long head = (long) LONGS.getAcquire(counters, HEAD);
            if (head == (long) LONGS.getAcquire(counters, TAIL)) {
                return false;
            }
            out.value = data[(int) (head & mask)];
            LONGS.setRelease(counters, HEAD, head + 1);
            return true;
        }
    }


    /** Sequence object padded by the JVM with @Contended (needs -XX:-RestrictContended). */
    static final class Sequence {
        @Contended
        volatile long value;
    }

    /**
     * Improved Java SPSC ring: @Contended head/tail sequences, cached opposite
     * index on each side, primitive long[] storage. Producer only reloads head
     * when the ring appears full from its cache; consumer only reloads tail
     * when the ring appears empty from its cache. This cuts acquire loads and
     * coherence traffic in the common case.
     */
    static final class ContendedCachedRingBuffer implements LongQueue {
        private static final VarHandle VALUE;
        static {
            try {
                VALUE = MethodHandles.lookup().findVarHandle(Sequence.class, "value", long.class);
            } catch (ReflectiveOperationException e) {
                throw new ExceptionInInitializerError(e);
            }
        }
        private final long[] data;
        private final int mask;
        private final Sequence head = new Sequence();
        private final Sequence tail = new Sequence();
        private long producerTail;
        private long cachedHead;
        private long consumerHead;
        private long cachedTail;

        ContendedCachedRingBuffer(int capacity) {
            if (Integer.bitCount(capacity) != 1) throw new IllegalArgumentException("capacity must be a power of two");
            data = new long[capacity];
            mask = capacity - 1;
        }
        @Override public boolean tryPush(long value) {
            long tailLocal = producerTail;
            if (tailLocal - cachedHead >= data.length) {
                cachedHead = (long) VALUE.getAcquire(head);
                if (tailLocal - cachedHead >= data.length) return false;
            }
            data[(int) (tailLocal & mask)] = value;
            producerTail = tailLocal + 1;
            VALUE.setRelease(tail, tailLocal + 1);
            return true;
        }
        @Override public boolean tryPop(LongBox out) {
            long headLocal = consumerHead;
            if (headLocal == cachedTail) {
                cachedTail = (long) VALUE.getAcquire(tail);
                if (headLocal == cachedTail) return false;
            }
            out.value = data[(int) (headLocal & mask)];
            consumerHead = headLocal + 1;
            VALUE.setRelease(head, headLocal + 1);
            return true;
        }
    }

    /**
     * Off-heap variant: payload slots in a direct ByteBuffer, @Contended
     * sequences, cached opposite index. VarHandle byte-buffer view gives
     * acquire/release access to off-heap longs without Unsafe.
     */
    static final class OffHeapCachedRingBuffer implements LongQueue {
        private static final VarHandle VALUE;
        private static final VarHandle LONGS = MethodHandles.byteBufferViewVarHandle(long[].class, ByteOrder.nativeOrder());
        static {
            try {
                VALUE = MethodHandles.lookup().findVarHandle(Sequence.class, "value", long.class);
            } catch (ReflectiveOperationException e) {
                throw new ExceptionInInitializerError(e);
            }
        }
        private final ByteBuffer data;
        private final int capacity;
        private final int mask;
        private final Sequence head = new Sequence();
        private final Sequence tail = new Sequence();
        private long producerTail;
        private long cachedHead;
        private long consumerHead;
        private long cachedTail;

        OffHeapCachedRingBuffer(int capacity) {
            if (Integer.bitCount(capacity) != 1) throw new IllegalArgumentException("capacity must be a power of two");
            this.capacity = capacity;
            this.mask = capacity - 1;
            this.data = ByteBuffer.allocateDirect(capacity * Long.BYTES).order(ByteOrder.nativeOrder());
        }
        @Override public boolean tryPush(long value) {
            long tailLocal = producerTail;
            if (tailLocal - cachedHead >= capacity) {
                cachedHead = (long) VALUE.getAcquire(head);
                if (tailLocal - cachedHead >= capacity) return false;
            }
            LONGS.setRelease(data, (int) ((tailLocal & mask) * Long.BYTES), value);
            producerTail = tailLocal + 1;
            VALUE.setRelease(tail, tailLocal + 1);
            return true;
        }
        @Override public boolean tryPop(LongBox out) {
            long headLocal = consumerHead;
            if (headLocal == cachedTail) {
                cachedTail = (long) VALUE.getAcquire(tail);
                if (headLocal == cachedTail) return false;
            }
            out.value = (long) LONGS.getAcquire(data, (int) ((headLocal & mask) * Long.BYTES));
            consumerHead = headLocal + 1;
            VALUE.setRelease(head, headLocal + 1);
            return true;
        }
    }

    /** Standard blocking queue: ReentrantLock + two Conditions over fixed storage. */
    static final class MutexQueue implements LongQueue {
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition notEmpty = lock.newCondition();
        private final Condition notFull = lock.newCondition();
        private final long[] data = new long[CAPACITY];
        private final int mask = CAPACITY - 1;
        private int head = 0;
        private int tail = 0;
        private int size = 0;

        @Override
        public boolean tryPush(long value) {
            lock.lock();
            try {
                while (size == data.length) {
                    notFull.awaitUninterruptibly();
                }
                data[tail] = value;
                tail = (tail + 1) & mask;
                ++size;
                notEmpty.signal();
                return true;
            } finally {
                lock.unlock();
            }
        }

        @Override
        public boolean tryPop(LongBox out) {
            lock.lock();
            try {
                while (size == 0) {
                    notEmpty.awaitUninterruptibly();
                }
                out.value = data[head];
                head = (head + 1) & mask;
                --size;
                notFull.signal();
                return true;
            } finally {
                lock.unlock();
            }
        }
    }

    private record ThroughputResult(double throughputMps, long errors) {}
    private record LatencyResult(long p50Ns, long p99Ns, long p999Ns, long maxNs) {}

    private static LongQueue newQueue(String implementation) {
        return switch (implementation) {
            case "ring" -> new SpscRingBuffer(CAPACITY);
            case "ring_contended_cached" -> new ContendedCachedRingBuffer(CAPACITY);
            case "ring_offheap_cached" -> new OffHeapCachedRingBuffer(CAPACITY);
            case "mutex" -> new MutexQueue();
            default -> throw new IllegalArgumentException("unknown implementation: " + implementation);
        };
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        boolean interrupted = false;
        while (true) {
            try {
                latch.await();
                break;
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static ThroughputResult runThroughput(LongQueue queue, int messages)
            throws InterruptedException {
        final CountDownLatch ready = new CountDownLatch(2);
        final CountDownLatch go = new CountDownLatch(1);
        final long[] errors = new long[1];
        final long[] finish = new long[1];
        final LongBox box = new LongBox();

        final Thread producer = new Thread(() -> {
            ready.countDown();
            awaitUninterruptibly(go);
            for (long i = 0; i < messages; ++i) {
                while (!queue.tryPush(i)) {
                    Thread.onSpinWait();
                }
            }
        }, "ring-buffer-producer");

        final Thread consumer = new Thread(() -> {
            ready.countDown();
            awaitUninterruptibly(go);
            long localErrors = 0;
            long expected = 0;
            for (int i = 0; i < messages; ++i) {
                while (!queue.tryPop(box)) {
                    Thread.onSpinWait();
                }
                if (box.value != expected) {
                    ++localErrors;
                }
                ++expected;
            }
            errors[0] = localErrors;
            finish[0] = System.nanoTime();
        }, "ring-buffer-consumer");

        producer.start();
        consumer.start();
        awaitUninterruptibly(ready);
        final long start = System.nanoTime();
        go.countDown();
        producer.join();
        consumer.join();

        final double seconds = (finish[0] - start) / 1_000_000_000.0;
        return new ThroughputResult(messages / seconds / 1_000_000.0, errors[0]);
    }

    private static LatencyResult runLatency(LongQueue queue, int messages)
            throws InterruptedException {
        final CountDownLatch ready = new CountDownLatch(2);
        final CountDownLatch go = new CountDownLatch(1);
        final long[] samples = new long[messages];
        final LongBox box = new LongBox();

        final Thread producer = new Thread(() -> {
            ready.countDown();
            awaitUninterruptibly(go);
            for (int i = 0; i < messages; ++i) {
                final long producedAt = System.nanoTime();
                while (!queue.tryPush(producedAt)) {
                    Thread.onSpinWait();
                }
            }
        }, "ring-buffer-latency-producer");

        final Thread consumer = new Thread(() -> {
            ready.countDown();
            awaitUninterruptibly(go);
            for (int i = 0; i < messages; ++i) {
                while (!queue.tryPop(box)) {
                    Thread.onSpinWait();
                }
                final long done = System.nanoTime();
                samples[i] = Math.max(0L, done - box.value);
            }
        }, "ring-buffer-latency-consumer");

        producer.start();
        consumer.start();
        awaitUninterruptibly(ready);
        go.countDown();
        producer.join();
        consumer.join();

        Arrays.sort(samples);
        return new LatencyResult(
                percentile(samples, 0.50),
                percentile(samples, 0.99),
                percentile(samples, 0.999),
                samples.length == 0 ? 0 : samples[samples.length - 1]);
    }

    private static long percentile(long[] sorted, double p) {
        if (sorted.length == 0) {
            return 0;
        }
        final int index = (int) Math.ceil(p * sorted.length) - 1;
        return sorted[Math.max(0, Math.min(index, sorted.length - 1))];
    }

    private static void benchmarkImplementation(
            String implementation, int messages, int warmup, int trials)
            throws InterruptedException {
        if (warmup > 0) {
            runLatency(newQueue(implementation), warmup);
        }

        final String label = implementation.equals("ring") ? "ring_padded" : implementation;
        for (int trial = 1; trial <= trials; ++trial) {
            final ThroughputResult throughput =
                    runThroughput(newQueue(implementation), messages);
            final LatencyResult latency =
                    runLatency(newQueue(implementation), messages);

            System.out.printf(Locale.ROOT,
                    "java,%s,%d,%d,%.3f,%d,%d,%d,%d,%d%n",
                    label,
                    messages,
                    trial,
                    throughput.throughputMps(),
                    latency.p50Ns(),
                    latency.p99Ns(),
                    latency.p999Ns(),
                    latency.maxNs(),
                    throughput.errors());
            System.out.flush();
        }
    }

    private static void usage(String program) {
        System.out.printf(
                "Usage: %s [--messages N] [--warmup N] [--trials N] "
                        + "[--impl all|ring|ring_contended_cached|ring_offheap_cached|mutex]%n",
                program);
    }

    private static int positiveInt(String name, String value) {
        try {
            final int parsed = Integer.parseInt(value);
            if (parsed <= 0) {
                throw new NumberFormatException("must be positive");
            }
            return parsed;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid " + name + " value: " + value);
        }
    }

    public static void main(String[] args) throws Exception {
        int messages = 1_000_000;
        int warmup = 100_000;
        int trials = 3;
        String implementation = "all";

        for (int i = 0; i < args.length; ++i) {
            switch (args[i]) {
                case "--help", "-h" -> {
                    usage("RingBufferBench");
                    return;
                }
                case "--messages" -> {
                    if (++i >= args.length) {
                        throw new IllegalArgumentException("Missing value for --messages");
                    }
                    messages = positiveInt("--messages", args[i]);
                }
                case "--warmup" -> {
                    if (++i >= args.length) {
                        throw new IllegalArgumentException("Missing value for --warmup");
                    }
                    warmup = positiveInt("--warmup", args[i]);
                }
                case "--trials" -> {
                    if (++i >= args.length) {
                        throw new IllegalArgumentException("Missing value for --trials");
                    }
                    trials = positiveInt("--trials", args[i]);
                }
                case "--impl" -> {
                    if (++i >= args.length) {
                        throw new IllegalArgumentException("Missing value for --impl");
                    }
                    implementation = args[i];
                    if (!implementation.equals("all")
                            && !implementation.equals("ring")
                            && !implementation.equals("ring_contended_cached")
                            && !implementation.equals("ring_offheap_cached")
                            && !implementation.equals("mutex")) {
                        throw new IllegalArgumentException(
                                "Unknown --impl value: " + implementation);
                    }
                }
                default -> throw new IllegalArgumentException("Unknown argument: " + args[i]);
            }
        }

        System.out.println(
                "language,implementation,messages,trial,throughput_mps,"
                        + "p50_ns,p99_ns,p999_ns,max_ns,errors");
        if (implementation.equals("all") || implementation.equals("ring")) {
            benchmarkImplementation("ring", messages, warmup, trials);
        }
        if (implementation.equals("all") || implementation.equals("ring_contended_cached")) {
            benchmarkImplementation("ring_contended_cached", messages, warmup, trials);
        }
        if (implementation.equals("all") || implementation.equals("ring_offheap_cached")) {
            benchmarkImplementation("ring_offheap_cached", messages, warmup, trials);
        }
        if (implementation.equals("all") || implementation.equals("mutex")) {
            benchmarkImplementation("mutex", messages, warmup, trials);
        }
    }
}
