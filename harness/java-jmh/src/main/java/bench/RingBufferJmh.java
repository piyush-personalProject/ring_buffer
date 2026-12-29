package bench;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.concurrent.TimeUnit;
import jdk.internal.vm.annotation.Contended;
import org.openjdk.jmh.annotations.*;
import org.openjdk.jmh.infra.Blackhole;

/**
 * JMH microbenchmarks for Java SPSC ring variants.
 *
 * Two views, do not mix them:
 * 1) pushPopPair: single-thread per-operation pair cost.
 * 2) spscGroup: one producer thread + one consumer thread; JMH counts
 *    producer ops + consumer ops, so messages/sec = reported ops/sec / 2.
 *
 * Saturated queue-residence latency remains in harness/java/RingBufferBench.java.
 */
@BenchmarkMode({Mode.Throughput, Mode.SampleTime})
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 2, jvmArgsAppend = {"-XX:-RestrictContended", "--add-exports", "java.base/jdk.internal.vm.annotation=ALL-UNNAMED"})
@State(Scope.Benchmark)
public class RingBufferJmh {
    static final int CAPACITY = 1024;

    public interface LongQueue { boolean tryPush(long v); boolean tryPop(long[] out); }

    static final class Sequence { @Contended volatile long value; }

    static final class Baseline implements LongQueue {
        static final VarHandle LONGS = MethodHandles.arrayElementVarHandle(long[].class);
        final long[] data = new long[CAPACITY]; final long[] counters = new long[32]; final int mask = CAPACITY - 1;
        public boolean tryPush(long v) { long tail=(long)LONGS.getAcquire(counters,16); if(tail-(long)LONGS.getAcquire(counters,0)>=CAPACITY)return false; data[(int)(tail&mask)]=v; LONGS.setRelease(counters,16,tail+1); return true; }
        public boolean tryPop(long[] out) { long head=(long)LONGS.getAcquire(counters,0); if(head==(long)LONGS.getAcquire(counters,16))return false; out[0]=data[(int)(head&mask)]; LONGS.setRelease(counters,0,head+1); return true; }
    }

    static class ContendedCached implements LongQueue {
        static final VarHandle VALUE;
        static { try { VALUE=MethodHandles.lookup().findVarHandle(Sequence.class,"value",long.class); } catch(ReflectiveOperationException e){throw new ExceptionInInitializerError(e);} }
        final long[] data = new long[CAPACITY]; final int mask = CAPACITY - 1;
        final Sequence head=new Sequence(), tail=new Sequence();
        long producerTail,cachedHead,consumerHead,cachedTail;
        public boolean tryPush(long v){ long t=producerTail; if(t-cachedHead>=CAPACITY){cachedHead=(long)VALUE.getAcquire(head); if(t-cachedHead>=CAPACITY)return false;} data[(int)(t&mask)]=v; producerTail=t+1; VALUE.setRelease(tail,t+1); return true; }
        public boolean tryPop(long[] out){ long h=consumerHead; if(h==cachedTail){cachedTail=(long)VALUE.getAcquire(tail); if(h==cachedTail)return false;} out[0]=data[(int)(h&mask)]; consumerHead=h+1; VALUE.setRelease(head,h+1); return true; }
    }

    static final class OffHeapCached extends ContendedCached {
        static final VarHandle LONGS = MethodHandles.byteBufferViewVarHandle(long[].class, ByteOrder.nativeOrder());
        final ByteBuffer buffer = ByteBuffer.allocateDirect(CAPACITY*Long.BYTES).order(ByteOrder.nativeOrder());
        @Override public boolean tryPush(long v){ long t=producerTail; if(t-cachedHead>=CAPACITY){cachedHead=(long)VALUE.getAcquire(head); if(t-cachedHead>=CAPACITY)return false;} LONGS.setRelease(buffer,(int)((t&mask)*Long.BYTES),v); producerTail=t+1; VALUE.setRelease(tail,t+1); return true; }
        @Override public boolean tryPop(long[] out){ long h=consumerHead; if(h==cachedTail){cachedTail=(long)VALUE.getAcquire(tail); if(h==cachedTail)return false;} out[0]=(long)LONGS.getAcquire(buffer,(int)((h&mask)*Long.BYTES)); consumerHead=h+1; VALUE.setRelease(head,h+1); return true; }
    }

    @Param({"baseline","contended_cached","offheap_cached"})
    public String impl;
    LongQueue queue; long seq; final long[] out = new long[1];

    @Setup(Level.Trial)
    public void setup() {
        queue = switch (impl) {
            case "baseline" -> new Baseline();
            case "contended_cached" -> new ContendedCached();
            case "offheap_cached" -> new OffHeapCached();
            default -> throw new IllegalArgumentException(impl);
        };
        seq = 0;
    }

    @Benchmark
    public void pushPopPair(Blackhole bh) {
        while (!queue.tryPush(seq++)) Thread.onSpinWait();
        while (!queue.tryPop(out)) Thread.onSpinWait();
        bh.consume(out[0]);
    }

    @Benchmark @Group("spsc") @GroupThreads(1)
    public void producer() { while (!queue.tryPush(seq++)) Thread.onSpinWait(); }

    @Benchmark @Group("spsc") @GroupThreads(1)
    public void consumer(Blackhole bh) { while (!queue.tryPop(out)) Thread.onSpinWait(); bh.consume(out[0]); }
}
