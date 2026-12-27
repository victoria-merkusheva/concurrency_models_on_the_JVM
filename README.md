# concurrency-bench

Project Reactor vs Java virtual threads vs Kotlin coroutines.

Stage 1 (this module): in-process JMH microbenchmarks + heap footprint.
Stage 2 (planned): Spring Boot HTTP apps under k6 load with a
non-blocking downstream mock and a local MySQL container.

Latest microbenchmark results and conclusions: [RESULTS.md](RESULTS.md)
and [RESULTS2.md](RESULTS2.md) (rerun). Realistic scenario:
[REALISTIC-RESULTS-1.md](REALISTIC-RESULTS-1.md) (`io` and `cpu` workloads) and
[REALISTIC-RESULTS-2.md](REALISTIC-RESULTS-2.md) (rerun with memory metrics).

## Scenarios (`jmh-bench`)

| Benchmark | What it shows | Variants |
|---|---|---|
| `NonBlockingWaitBenchmark` | N tasks each waiting 10 ms using the model's native wait | VT `Thread.sleep`, `Mono.delay` via `flatMap` and via `Mono.when`, `delay()` |
| `BlockingIoBenchmark` | N tasks doing a *blocking* 10 ms call (legacy JDBC/HTTP client) | Tomcat-like pool of 200, VT, Reactor `boundedElastic`, `Dispatchers.IO`, VT-backed coroutine dispatcher |
| `FanOutBenchmark` | R requests, each calling 3 downstreams (10/20/30 ms) in parallel | VT + futures, `Mono.zip`, `async/await` |
| `CpuBoundBenchmark` | 1000 CPU-only tasks (control: no model should win) | pool per core, VT, `Schedulers.parallel`, `Dispatchers.Default` |
| `PinningBenchmark` | Blocking inside `synchronized` vs `ReentrantLock` on VTs | JDK 21 pins the carrier; JDK 24+ (JEP 491) should not |
| `CancellationBenchmark` | Start N parked tasks, cancel all, wait for cleanup | `shutdownNow`, `dispose()`, `cancelAndJoin()` |
| `Footprint` (main) | Heap retained by 1M parked tasks, platform thread count | VT, Reactor, coroutines |

All scores are `ms/op` (lower is better); one op = the whole batch.
`-prof gc` adds `gc.alloc.rate.norm` = bytes allocated per batch.

## Realistic scenario (`bench.realistic`)

An open-model load test that is closer to a real service than the
microbenchmarks. It is not JMH: requests arrive at a fixed rate, and the
result is tail latency (p99), not batch time.

Each request (`GET /profile`) does what a typical handler does:

1. **DB:** a blocking "JDBC" call through a pool of 50 connections
   (10 ms query, 2 s acquire timeout). This stands in for HikariCP.
2. **Two HTTP calls in parallel** over real sockets to a downstream
   service in a separate JVM: `user` (20 ms, 1 KB) and `offers`
   (40 ms, 8 KB).
3. **Render:** CPU work over both payloads (SHA-256), which stands in for
   mapping and JSON serialisation. How much depends on the workload
   (`-Pworkload`):

| Workload | Render per request | Default rates | Bottleneck | What it compares |
|---|---|---|---|---|
| `io` (default) | ~95 µs (20 rounds) | 500–4000 rps | DB pool (~3100 rps) | concurrency and queueing around blocking I/O |
| `cpu` | ~5 ms (1000 rounds) | 250–1250 rps | CPU (~1000 rps on the reference laptop) | scheduling of CPU-heavy work, latency when cores are saturated |

- **`io`:** rendering is about 2.4% of 12 cores at 3000 rps, so almost all
  of the CPU a model uses is the stack's own overhead (HTTP client,
  schedulers, GC). Read its CPU numbers as framework overhead in an
  I/O-bound service, not as CPU efficiency.
- **`cpu`:** every model renders on a pool with one thread per core:
  virtual threads on their carrier threads, coroutines on
  `Dispatchers.Default`, Reactor on `Schedulers.parallel()`. In `io`,
  Reactor renders on the Netty event loop, but 5 ms of work there would
  stall I/O, which WebFlux guidance warns against. So in `cpu` Reactor
  adds `publishOn(Schedulers.parallel())`, and the code differs only in
  that step.
- **Caveats for `cpu`:** the reference laptop (i5-1235U) has 2
  hyperthreaded performance cores and 8 slower efficiency cores, and it
  throttles under all-core load. A render that takes ~5 ms on one thread
  takes much longer when all cores are busy, and results depend on how
  Windows spreads threads across core types, so expect more noise than in
  `io`. The load generator competes for the same cores, so check
  `genLagP99Ms` before trusting the high-rate tails. Recalibrate the rate
  levels (`-Prps`) on other hardware.

| Model | Mimics | Request runs on | DB call | HTTP client |
|---|---|---|---|---|
| `virtualThreads` | Spring MVC + `spring.threads.virtual.enabled` | VT per request, child VTs for the parallel calls | blocking, on the VT | JDK `HttpClient.send`, client executor = VTs |
| `virtualThreadsDefaultHttpExecutor` | same, without tuning the client | same | same | JDK `HttpClient.send`, default executor (cached platform pool) |
| `reactor` | Spring WebFlux | Netty event loop | `fromCallable` on a 50-thread bounded-elastic scheduler | Reactor Netty (WebClient's engine), pool 2000 |
| `coroutines` | Ktor / plain Kotlin services | `Dispatchers.Default` | `withContext` on `Dispatchers.IO.limitedParallelism(50)` | JDK `HttpClient.sendAsync().await()` |
| `coroutinesNetty` | Spring WebFlux + suspend controllers | `Dispatchers.Default` | same as `coroutines` | the same Reactor Netty client and pool as `reactor`, via `awaitSingle()` |

What is equal across models and what is not:

- **DB threads:** `reactor` and both coroutine models run the blocking call
  on exactly 50 threads (one per DB connection) with an unbounded task
  queue. The library defaults differ (`boundedElastic` = 10 × cores,
  `Dispatchers.IO` = 64), so they are overridden. Virtual threads have no
  such pool: every request reaches the DB pool's semaphore directly.
- **HTTP stack:** `reactor` and `coroutinesNetty` share the HTTP client
  and pool, so they differ only in how they compose the request.
  `virtualThreads` and `coroutines` use the JDK client, which has no
  connection limit and cannot be given one. Virtual threads call the
  blocking `send()`. Coroutines call `sendAsync()`, whose returned future
  completes through `ForkJoinPool.commonPool`, an extra hand-off that
  `send()` does not have. That is part of how the JDK client works with
  coroutines.
- **HTTP deadline:** every HTTP call has the same overall 10 s deadline,
  from issuing it to having the whole body, enforced in the model code:
  a timed `Future.get` for virtual threads, `timeout()` for Reactor Netty,
  `withTimeoutOrNull` for coroutines with the JDK client. A missed deadline
  cancels the call and fails it as `HttpDeadlineExceeded` in every model.
  The clients' own timeouts mean different things (JDK `timeout` runs
  until the headers arrive, Netty `responseTimeout` is idle time between
  reads), so they are set to 15 s as backstops only.
- **Downstream address:** server and clients both use `127.0.0.1`
  explicitly, so IPv6 `::1` can never be picked by one side only.
- **Where overload queues:** with virtual threads, at the DB pool, where
  the 2 s acquire timeout rejects the excess. With the other models, in
  the 50-thread executor in front of the pool, where no timeout applies.
  This is how each stack behaves by default, so the results describe the
  whole stack, not the concurrency model alone.

How it runs:

- `Realistic.kt` starts the downstream JVM (`DownstreamServer.kt`, JDK
  `HttpServer` on virtual threads). Then, **for each model and rate
  level, it starts two new JVMs**, with a 2 s pause between levels:
  - the **model host** (`ModelHost.kt`, `-Xmx2g`), which runs the model
    under test;
  - the **load generator** (`LoadGenerator.kt`, `-Xmx1g`), which schedules
    requests and measures them.

  JIT, heap, pools and leftover requests never carry over from one level
  to the next. The generator's heap, GC, JIT and threads never mix with
  the model's. Both JVMs still share the machine's cores; the generator is
  not pinned to its own core.
- **Transport:** generator and host talk over **one persistent loopback
  socket** with small binary frames: a request id going out; the id, an
  ok flag and the error type coming back. There are no per-request
  connections, so overload cannot exhaust ports here, and the path is
  identical for every model. In the host, a reader thread calls
  `model.handle()`. The completion callback only puts the result on a
  queue, and one writer thread sends results back in batches. This adds
  two platform threads to every model's count.
- Each pair runs a 10 s warmup that is not recorded, then a 60 s measured
  window. Requests start on a fixed schedule even while earlier ones are
  still in flight. Latency is measured in the generator, from the
  scheduled start until the result arrives. It includes the loopback hop,
  and queueing anywhere is never hidden (no coordinated omission).
- **Valid levels only:** after each phase the generator waits up to 30 s
  (`-Pdrain`) for the backlog to reach zero. A phase is valid only if it
  got there before the deadline and the host then reports no request and
  no DB call in progress. Requests that finish later do not make it valid
  again. If the
  warmup does not drain, the measured phase is skipped
  (`invalidReason=warmupDrainTimeout`). If the measured phase does not
  drain, its row is kept but marked `valid=false` (`drainTimeout`). Before
  measuring, the generator asks the host to confirm that no request and no
  DB call is still running (`hostBusyAfterWarmup` otherwise). That check
  is what the DB statistics rely on, so the assumption is enforced, not
  just documented. Leave invalid rows out of comparisons.
- **Latency:** `ok*` columns are percentiles of successful requests only.
  Failed requests get their own `errP50Ms` / `errP99Ms` / `errMaxMs`, so
  that fast failures under overload neither hide nor flatter the
  successful ones.
- **Throughput:** `scheduled = completedOk + errors + unfinished`.
  `achievedRps = completedOk / measuredSeconds`, where `measuredSeconds`
  is the sending window plus the time the backlog took to drain. Errors
  and unfinished requests never count as throughput.
- **CPU:** `cpuPct` is the **model host process only**, over the
  measured interval (sending + drain). `sendCpuPct` is the host over the
  sending window. `genCpuPct` is the generator process over the sending
  window. The generator busy-spins between requests, because Windows
  cannot sleep for less than 15.6 ms, so it keeps one core busy (about 8%
  of 12 cores). That core is no longer counted in `cpuPct`, but it still
  competes for the CPU. `genLagP99Ms` / `genLagMaxMs` show how late it
  sent requests. GC and peak platform threads are the host's.
- **Memory (model host, measured interval):**
  - `allocKbPerRequest` / `allocMbPerSec`: bytes allocated on the heap by
    all threads, per request and per second. Virtual threads are counted
    through their carrier threads (checked: within 2% of a known
    allocation). This is the realistic counterpart of JMH's
    `gc.alloc.rate.norm`.
  - `heapAfterGcMaxMb`: the largest heap occupancy right after a GC,
    i.e. what survived collection, such as queued requests. This is the
    number for retained memory. It is empty if no GC ran in the window.
  - `heapPeakMb`: the largest occupancy right before a GC. It is mostly
    set by how far G1 lets the young generation grow, so it says little
    about what a model needs.

  Both heap values come from the JVM's GC notifications, exact per
  collection, with no sampling thread.
- **Generator pauses:** `genGcCount` / `genGcMs` are the generator JVM's
  GC over the measured interval. Every generator JVM also writes its
  safepoint log (`-Xlog:safepoint`, GC pauses included) to
  `<csv name>-generator-safepoints/<model>-<rps>.log`. A lag spike that
  matches a long safepoint ("Reaching safepoint" or "Total") was the
  generator's own pause. A spike with no matching safepoint came from
  outside the JVM, such as OS scheduling or other programs.
- **DB pool:** statistics cover events that ended inside the measured
  interval, and hold time is clipped to it, so `dbUtilPct` has matching
  numerator and denominator. `dbAvgWaitMs` covers queries that got a
  connection. `dbAcquireTimeouts` counts those that gave up, and
  `dbAvgWaitAllMs` averages the wait over all attempts. Wait times are
  counted in full in the window where the wait ended, even if it began
  earlier. In a valid level nothing is in flight when the window opens, so
  every counted wait began inside it. Recording an event and closing the
  window share one lock, so an event is either fully counted or not at all.
- **Unbounded queues on purpose:** the DB executors and Reactor Netty's
  pending-connection queue (`NETTY_PENDING_ACQUIRE_MAX = -1`) are
  unbounded, like the JDK client, so no model sheds load except at the DB
  pool's 2 s acquire timeout. The 10 s HTTP deadline bounds Netty's
  pending-connection wait, but it starts only when the HTTP call is
  issued. It does not limit time spent queued for a DB executor thread.
- **Ephemeral ports:** the JDK HTTP client has no connection limit, so
  under overload `virtualThreads` and `coroutines` can open thousands of
  downstream connections. Closed connections keep their port in
  TIME_WAIT (120 s on Windows, out of 16,384 ports). Before each level,
  `Realistic` therefore waits, for up to 5 minutes, until at most 1000
  sockets are in TIME_WAIT (`-PmaxTimeWait`), so that one level's
  connections are unlikely to make the next one fail. This is a
  best-effort safeguard, not a guarantee: it counts sockets machine-wide,
  including other programs', and continues with a printed warning if the
  count is still too high after 5 minutes. It also cannot help within a
  single level:
  `coroutines` at 5000 rps exhausted the ports on its own, even from a
  clean start, and every request failed. If `errorTypes` shows
  `ConnectException`, the level measured port exhaustion, not the model.
- Also reported: peak in-flight requests, GC count and time, peak
  platform threads, and error counts by type.

```bash
./gradlew realistic                                   # io workload, 500..4000 rps, all models
./gradlew realistic -Pworkload=cpu                    # cpu workload, 250..1250 rps, all models
./gradlew realistic -Prps=1000,2000 -Pmodels=reactor,coroutinesNetty -Pduration=60 -Pwarmup=10
./gradlew realistic "-PrunnerJvmArgs=-XX:StartFlightRecording=filename=vt.jfr"   # JVM args for the model host
```

Results: `jmh-bench/build/results/realistic/realistic-<workload>-jdk<N>-<timestamp>.csv`
(a new file per run).

On Windows, every sleep is rounded up to the 15.6 ms timer, so the
latency floor is about 16 (DB) + 48 (offers) ≈ 64 ms. DB capacity is
about 50 / 16 ms ≈ 3,100 queries per second, so the 4,000 rps level is
an overload on purpose.

## Run

```bash
./gradlew jmh                                   # full suite, JDK 21
./gradlew jmh -Pbench=Pinning                   # regex filter
./gradlew jmh -PjavaVersion=25                  # same suite on JDK 25
./gradlew footprint -PfootprintTasks=1000000    # heap per parked task
```

Results:
- `jmh-bench/build/results/jmh/results-jdk<N>.json` — open in
  https://jmh.morethan.io
- `jmh-bench/build/results/jmh/human-jdk<N>.txt`
- `jmh-bench/build/results/footprint/footprint-jdk<N>.csv`

JDK toolchains other than the installed one are auto-downloaded via the
foojay resolver.

## Caveats

- A laptop is noisy: close IDEs/browsers, plug in power, repeat runs.
- `fork = 1`, 2 warmup + 3 measured iterations: fine for comparing
  orders of magnitude, not for small percentage differences.
- Microbenchmarks measure scheduling overhead only — real services are
  dominated by drivers, connection pools and serialization (stage 2).
