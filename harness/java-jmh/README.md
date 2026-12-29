# Java JMH benchmark

JMH microbenchmarks for Java SPSC ring variants: baseline padded counters,
`@Contended` + cached opposite index, and off-heap direct `ByteBuffer` +
`@Contended` + cached opposite index.

Build and run (Java 21, Maven):

```bash
cd harness/java-jmh
mvn -q package
java -jar target/benchmarks.jar RingBufferJmh -rf json -rff results.json
```

Quick smoke run:

```bash
java -jar target/benchmarks.jar RingBufferJmh.pushPopPair -p impl=contended_cached -wi 1 -i 1 -f 1
```

Reading results:

- `pushPopPair` is single-thread per-operation pair cost.
- `spsc` group uses one producer + one consumer thread; JMH counts producer
  ops + consumer ops, so messages/sec = reported ops/sec / 2.
- Saturated queue-residence latency is measured separately by
  `harness/java/RingBufferBench.java`; do not mix JMH per-operation numbers
  with saturated queue-residence numbers in one chart.
