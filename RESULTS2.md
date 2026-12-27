# Results — run 2

Run date: 2026-11-08. Previous run: [RESULTS.md](RESULTS.md) (2026-10-25).

This is a rerun of the same suite on the same laptop and JDK, to check
which conclusions from run 1 hold up.

## Environment

Same as run 1:

| | |
|---|---|
| OS | Windows 11 Enterprise (10.0.26200) |
| CPU | 12 logical cores |
| RAM | 40 GB |
| JDK | OpenJDK 21.0.12.1 (Microsoft build) |
| Libraries | Reactor 3.7.6, kotlinx-coroutines 1.10.2, Kotlin 2.1.21, JMH 1.37 |
| JMH settings | `fork = 1`, 2 × 2 s warmup, 3 × 3 s measurement, `-Xms2g -Xmx2g`, `-prof gc` |

```bash
./gradlew jmh                                  # 15 min 50 s
./gradlew footprint -PfootprintTasks=1000000
```

Code changes since run 1 only rename things (`tomcatLikePool` →
`platformThreadPool`, `NEVER` → `CANCELLATION_WAIT`). Benchmark behaviour
is unchanged. `reactorMonoWhen` is now part of the main run (in run 1 it
was measured separately).

After the main run, two variants were added to `BlockingIoBenchmark` and
that benchmark was run again on its own (`./gradlew jmh
-Pbench=BlockingIoBenchmark`, 9.5 min); see
[Same pool size](#same-pool-size-200-threads-for-every-model):

- `reactorBoundedElastic200`: `Schedulers.newBoundedElastic(200,
  Int.MAX_VALUE, …)`
- `coroutinesDispatchersIo200`: `Dispatchers.IO.limitedParallelism(200)`.
  A `limitedParallelism` view of `IO` is not limited by IO's default
  64 threads.

On 2026-11-14, `CancellationBenchmark.reactor` was changed to wait until
every inner task has finished cancelling, as the other two models already
did, and `CancellationBenchmark` was run again on its own (`./gradlew jmh
-Pbench=CancellationBenchmark`); see [Cancellation](#6-cancellation).

## How the benchmarks work

### What one measurement is

Each `@Benchmark` method starts a **batch** of N tasks and returns only
when all of them have finished. JMH runs the method repeatedly and reports
the average time per batch (`ms/op`, lower is better). As a result, the
score includes creating, scheduling, waiting for and cleaning up every task
in the batch.

`-prof gc` also reports `gc.alloc.rate.norm`, the number of bytes
allocated per batch. Dividing it by N gives the allocation cost per task.

### How each model waits

| | Virtual threads | Coroutines | Reactor |
|---|---|---|---|
| Unit of work | `Thread` object (heap) | `Continuation` state machine | Subscriber chain |
| Runs on | JDK `ForkJoinPool`, 12 carrier threads | `Dispatchers.Default` (12) / `IO` (64) | `parallel` (12) / `boundedElastic` (120) |
| Non-blocking wait | `Thread.sleep` → unmount, timer re-mounts | `delay()` → suspend, timer resumes | `Mono.delay` → timer emits signal |
| Waiting for N tasks | `executor.use { }` (`close()` joins all) | `runBlocking { launch … }` | `blockLast()` / `block()` |

For virtual threads, `Thread.sleep` does not block an OS thread. The JDK
copies the thread's stack frames to the heap, frees the carrier thread and
sets a timer. When the timer fires, the virtual thread is scheduled again
on any free carrier.

### The 10 ms floor on Windows

The default Windows timer resolution is about 15.6 ms, so a 10 ms sleep
actually takes about 15.6 ms. No batch that waits 10 ms can finish faster
than about 16 ms.

### Bounded pools are predictable

When every task blocks a thread for 15.6 ms on a pool of P threads, the
batch takes about `N / P × 15.6 ms`. The blocking table below matches
this formula almost exactly:

| Pool | P | Predicted for 100k | Measured |
|---|---|---|---|
| Fixed pool | 200 | 7,800 ms | 7,799 ms |
| Reactor `boundedElastic` (10 × cores) | 120 | 13,000 ms | 13,046 ms |
| Coroutines `Dispatchers.IO` | 64 | 24,375 ms | 24,192 ms |
| Reactor `newBoundedElastic(200, …)` | 200 | 7,800 ms | 8,124 ms |
| Coroutines `IO.limitedParallelism(200)` | 200 | 7,800 ms | 8,043 ms |
| VTs pinned inside `synchronized` (10k tasks) | 12 carriers | 13,000 ms | 13,492 ms |

So these results are not noise. They are the cost of a fixed thread count
when the work blocks.

## 1. Waiting without blocking a thread

Each task waits 10 ms using the model's own non-blocking wait.

| Tasks | Virtual threads | Coroutines | Reactor `Mono.when` | Reactor `flatMap` |
|---|---|---|---|---|
| 1k | 17 ms | 25 ms | 16 ms | 16 ms |
| 10k | 32 ms | 83 ms | 21 ms | 111 ms |
| 100k | 224 ms | 685 ms | **71 ms** | 4,603 ms (3,600–6,566) |
| Run 1, 100k | 241 ms | 416 ms | 39 ms | 4,734–5,584 ms |

Allocation per task at 100k: virtual threads ~890 B, coroutines ~440 B,
`Mono.when` ~220 B, `flatMap` ~740 B.

- The ranking is unchanged: `Mono.when` is fastest, followed by virtual
  threads and then coroutines.
- `flatMap` with concurrency 100k is still quadratic. Each inner
  subscription that finishes is removed by copying an array.
- In this run, coroutines and `Mono.when` were 1.6–1.8× slower than in
  run 1. Virtual threads did not change. See [Repeatability](#repeatability).

## 2. Blocking calls

Each task makes a blocking 10 ms call, which simulates JDBC or a blocking
HTTP client.

| Tasks | Virtual threads | Coroutines on VT dispatcher | 200-thread pool | Reactor `boundedElastic` | Coroutines `Dispatchers.IO` |
|---|---|---|---|---|---|
| 1k | 16 ms | 16 ms | 78 ms | 140 ms | 250 ms |
| 10k | 31 ms | 33 ms | 786 ms | 1,309 ms | 2,431 ms |
| 100k | **148 ms** | 380 ms | 7,799 ms | 13,046 ms | 24,192 ms |
| Run 1, 100k | 136 ms | 224 ms | 7,815 ms | 13,087 ms | 26,931 ms |

This is the most stable result in the suite: every bounded pool is within
2% of run 1. At 100k tasks, virtual threads are **50–160× faster** than
any bounded pool. Coroutines on the VT dispatcher come second, but they
vary a lot at 100k (352–420 ms in this run, 224 ms in run 1).

### Same pool size: 200 threads for every model

The default pools have different sizes: 200 threads for the fixed pool,
120 for `boundedElastic` and 64 for `Dispatchers.IO`. To check whether
the gap between Reactor and coroutines comes from the model or only from
the thread count, both were given a 200-thread pool. All variants in this
table come from the same separate run, so they are directly comparable.

| Tasks | Virtual threads | 200-thread pool | Reactor `boundedElastic` 200 | Coroutines `IO` 200 | Reactor `boundedElastic` (120) | Coroutines `IO` (64) |
|---|---|---|---|---|---|---|
| 1k | 17 ms | 84 ms | 80 ms | 79 ms | 146 ms | 250 ms |
| 10k | 33 ms | 833 ms | 799 ms | 783 ms | 1,373 ms | 2,467 ms |
| 100k | **172 ms** | 8,297 ms | 8,124 ms | 8,043 ms | 13,428 ms | 24,412 ms |

- With 200 threads each, the fixed pool, Reactor and coroutines are
  **equal within about 3%**. All three match `N / 200 × 15.6 ms`.
  Neither Reactor nor coroutines adds measurable overhead for blocking
  work. The earlier 1.7× and 3× gaps came only from the default pool
  sizes (120 and 64).
- A bigger pool scales linearly but does not change the picture: at 100k
  tasks, virtual threads are still about **47× faster**. Matching virtual
  threads with a pool would need about one thread per concurrent blocking
  call, which costs an OS thread (about 1 MB of reserved stack) per task.
- Allocation per batch is the same for the default and 200-thread pools
  (about 28 MB for Reactor and 25 MB for coroutines at 100k tasks). The
  pool size changes only how long tasks wait in the queue.
- Raising the limit is a trade-off in a real service. More threads give
  more parallel blocking calls, but the downstream (for example a JDBC
  connection pool) usually has its own, smaller limit.

## 3. Fan-out

Each request calls 3 downstreams (10/20/30 ms) in parallel, so the ideal
time is about 30 ms (about 31 ms on Windows).

| Requests | Virtual threads | Reactor `Mono.zip` | Coroutines `async` |
|---|---|---|---|
| 1k | 41 ms | 42 ms | 41 ms |
| 10k | 152 ms | 288 ms | **88 ms** |
| Run 1, 10k | 78 ms | 141 ms | 58 ms |

At 1k requests, all three models are equal. At 10k requests, the order is
the same as in run 1 (coroutines, then virtual threads, then Reactor), but
all three are about 1.5–2× slower than in run 1. Reactor's slowdown comes
from the same `flatMap(…, requests)` effect as in section 1.

## 4. CPU-bound work (control)

1000 tasks of `Blackhole.consumeCPU(100000)`.

| | Pool per core | Virtual threads | Reactor `parallel` | Coroutines `Default` |
|---|---|---|---|---|
| Run 2 | 31 ms | 46 ms | 60 ms (50–75) | 30 ms |
| Run 1 | 27 ms | 30 ms | 40 ms | 33 ms |

This benchmark is the control: no model should win, because the work never
waits. In run 1, all four results were within noise of each other. In this
run, virtual threads and Reactor were up to 1.5× slower and Reactor's error
bar was very wide. The CPU work itself did not change, so this shows how
much the laptop's background load moved between runs.

## 5. Pinning on JDK 21

Virtual threads sleep 10 ms while holding a per-task lock.

| Tasks | `synchronized` | `ReentrantLock` |
|---|---|---|
| 1k | 1,351 ms | 17 ms |
| 10k | **13,492 ms** | 32 ms |

This matches run 1 within 1%. A virtual thread that sleeps inside
`synchronized` cannot unmount, so it keeps its carrier thread. Only 12
tasks (one per carrier) can sleep at the same time, and the batch takes
`10,000 / 12 × 15.6 ms ≈ 13 s`. With `ReentrantLock`, the virtual thread
unmounts normally. The result is about **420× slower**.

## 6. Cancellation

Start N tasks that wait for 1 hour, cancel them all, then wait until every
task has finished cancelling.

In the main run, the Reactor benchmark stopped right after `dispose()` and
did not wait for anything, while the other two models waited for every task
(`awaitTermination`, `cancelAndJoin`). Reactive Streams cancellation sends a
signal and does not confirm that it has finished, so the benchmark now adds
`doFinally` to each inner `Mono` and waits until all of them have run. The
table shows the rerun of 2026-11-14. All three models were measured in the
same session.

| Tasks | Virtual threads `shutdownNow` + `awaitTermination` | Reactor `dispose` + wait for every `doFinally` | Coroutines `cancelAndJoin` |
|---|---|---|---|
| 10k | 28 ms | **8.5 ms** (3.9–11.1) | 139 ms |
| 100k | 298 ms (291–313) | **54 ms** (53–54) | 1,635 ms (1,396–1,871) |
| Main run 2, 100k | 466 ms | 47 ms (`dispose` only) | 499 ms |
| Run 1, 100k | 400–4,200 ms (unstable) | 41 ms (`dispose` only) | 442 ms |

Waiting for every task barely changed Reactor: 47 → 54 ms at 100k.
`dispose()` already did almost all the work on the calling thread. The
cancel signal goes through `flatMap` to each `Mono.delay`, which cancels its
timer. No task has to be woken up. Virtual threads and coroutines must wake
each task, deliver an interrupt or cancellation, and wait for it to finish.
Reactor is about 5× faster than virtual threads here.

The rerun was noisier than the main run for code that did not change.
Coroutines were about 3× slower (499 → 1,635 ms at 100k), while virtual
threads were faster (466 → 298 ms). At 10k, one Reactor iteration took
3.9 ms and the other two took 10–11 ms. Read the ranking as solid (Reactor
cheapest by a wide margin) and the exact gap between virtual threads and
coroutines as soft.

## 7. Memory for 1M parked tasks

Heap retained after GC while 1M tasks wait (`Footprint.kt`).

| | Virtual threads | Reactor | Coroutines |
|---|---|---|---|
| Retained heap | 826 MB | 336 MB | 295 MB |
| Per task | 865 B | 352 B | 309 B |
| Start-up for 1M | 1.2 s | 0.6 s | 4.9 s |
| OS threads | 45 | 45 | 45 |
| Run 1, per task | 898 B | 335 B | 217 B |

Per-task memory is consistent with run 1: virtual threads use about
2.5–3× more than the other two models. The extra space holds the saved
stack frames. Coroutine footprint moved between 217 and 309 B across runs
and start-up time is still noisy (10.5 s in run 1, 4.9 s now), so treat
both as rough figures.

## Repeatability

Run 2 against run 1, by group of benchmarks:

| Group | Change | Why |
|---|---|---|
| Blocking pools, pinning, VT blocking/waits at ≤10k, VT and Reactor memory | within ±5% | Time is set by `N / threads × 15.6 ms`, not by CPU speed |
| Coroutine `delay`, fan-out at 10k, CPU control | 1.4–2× slower | These depend on scheduler and CPU time, and the CPU control slowed down as well, so the machine was busier |
| VT cancellation at 100k | 4× faster and stable | The run 1 result was an outlier |
| Coroutine cancellation, rerun of 2026-11-14 against the main run | about 3× slower | Code unchanged; noise between sessions |

**Conclusions that held:** virtual threads win at blocking work by orders
of magnitude; Reactor `flatMap` at very high concurrency is quadratic;
`synchronized` pinning on JDK 21; Reactor has the cheapest cancellation,
also when the benchmark waits for every task to finish cancelling;
virtual threads use about 3× more memory per parked task.

**Conclusions to treat as soft:** exact rankings among the three models
for non-blocking waits and fan-out. The order stayed the same, but the
gaps changed by up to 2× between runs on the same machine.

Raw data: `jmh-bench/build/results/jmh/results-jdk21.json`,
`human-jdk21.txt`, `footprint/footprint-jdk21.csv`; the separate
blocking run with 200-thread pools is in `results-jdk21-blocking200.json`
and `human-jdk21-blocking200.txt`; the cancellation rerun is in
`results-jdk21-cancellation.json` and `human-jdk21-cancellation.txt`. Open the JSON in
https://jmh.morethan.io.
