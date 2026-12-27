# Results: realistic scenario, run 1

Run date: 2026-11-21. Code: package `bench.realistic` (see the
[README](README.md#realistic-scenario-benchrealistic)).

> **See also [run 2](REALISTIC-RESULTS-2.md)**, which repeats both
> workloads and adds memory metrics. Three conclusions below did not
> reproduce there: the model ranking at CPU saturation (1000 rps,
> `cpu`), "virtual threads use the least CPU", and "virtual threads hold
> DB connections no longer than Reactor". Everything else held.

This is the first run with the corrected setup: equal DB thread pools,
one HTTP deadline for every client, the load generator and the model in
separate JVMs, and a fresh pair of JVMs for every model and rate. Earlier
results used an unequal setup and were removed.

## Summary

- **Below saturation, all four models perform the same.** In both
  workloads, medians are within a few ms of each other. Most tail
  differences in this run trace back to stalls of the load generator,
  not to the models (see [Generator stalls](#generator-stalls)).
- **Virtual threads have the cleanest profile under I/O load:** a flat
  p99 of 73–76 ms up to 3000 rps, 22 platform threads, and the lowest
  CPU. With the same equal DB pools, they no longer hold DB connections
  longer than the others.
- **Under I/O overload (4000 rps), the models differ in *where* requests
  wait, not in throughput** (3,167–3,281 rps for the three healthy
  models). Virtual threads reject at the DB pool's 2 s timeout (18% of
  requests fail). Reactor and `coroutinesNetty` queue without limit, and
  their p99 reaches 12.7 s and 15.1 s.
- **Under CPU saturation (1000 rps, `cpu` workload), virtual threads had
  the best latency** (p99 290 ms), `coroutinesNetty` kept up (p99 1.2 s),
  and Reactor fell behind (918 rps achieved, p99 8.2 s). Past
  saturation, CPU-bound work on virtual threads delays the threads
  holding DB connections, so DB hold time rises from 18 to 42 ms and the
  DB pool starts rejecting requests.
- **`coroutines` with the JDK HTTP client collapsed from 2000 rps (`io`)
  and 1000 rps (`cpu`).** The cause is the JDK client's default executor,
  not coroutines: the same coroutine code on Reactor Netty
  (`coroutinesNetty`) is healthy, and virtual threads on the JDK client
  collapse in the same way once they use its default executor. See
  [The JDK-client collapse](#the-jdk-client-collapse).

## Environment

| | |
|---|---|
| Machine | Laptop, Windows 11 Enterprise, Intel i5-1235U (2 hyperthreaded performance cores + 8 efficiency cores = 12 logical cores), 40 GB, on AC power |
| JDK | OpenJDK 21.0.12.1 (Microsoft build) |
| Libraries | Reactor 3.7.6, Reactor Netty 1.2.6, kotlinx-coroutines 1.10.2, Kotlin 2.1.21 |
| JVMs per level | model host `-Xms2g -Xmx2g`, load generator `-Xms1g -Xmx1g`; one downstream JVM `-Xmx1g` for the whole run |
| Load per level | 10 s warmup + 60 s measured, 30 s drain limit |
| `io` workload | ~95 µs of rendering per request; 500, 1000, 2000, 3000, 4000 rps |
| `cpu` workload | ~5 ms of rendering per request (single thread); 250, 500, 750, 1000, 1250 rps |

```bash
./gradlew realistic                  # io: about 40 min
./gradlew realistic -Pworkload=cpu   # cpu: about 40 min
```

Every request does the same three steps: a blocking DB call (pool of 50,
10 ms query, 2 s acquire timeout), two parallel HTTP calls to a
downstream JVM (20 ms and 40 ms), then rendering. On Windows every sleep
rounds up to the 15.6 ms timer, so the latency floor is about 64 ms and
DB capacity is about 3,100 queries per second.

How to read the tables:

- Latencies are for **successful requests only** and include the time a
  request waited before being sent (they are measured from its scheduled
  start).
- **CPU** is the model host process only, as a share of all 12 logical
  cores, over the measured interval. The generator's CPU is reported
  separately.
- **Gen lag max** is the longest delay between a request's scheduled
  start and its actual sending. Rows where it exceeds about 20 ms are
  marked †: their tail latency was partly caused by the generator.
- All 40 rows are valid (every phase drained, and the host reported no
  work still running).

## 1. `io` workload

### Normal load (500–3000 rps)

| rps | Model | p50 | p99 | p99.9 | CPU | Platform threads | Gen lag max |
|---|---|---|---|---|---|---|---|
| 500 | Virtual threads | 64 ms | 73 ms | 74 ms | 1.7% | 22 | 1 ms |
| 500 | Reactor | 65 ms | 73 ms | 82 ms | 1.8% | 84 | 31 ms † |
| 500 | Coroutines (JDK client) | 64 ms | 74 ms | 96 ms | 3.2% | 445 | 31 ms † |
| 500 | Coroutines (Netty) | 65 ms | 81 ms | 166 ms | 4.4% | 95 | 110 ms † |
| 1000 | Virtual threads | 64 ms | 73 ms | 74 ms | 3.6% | 22 | 3 ms |
| 1000 | Reactor | 64 ms | 208 ms | 422 ms | 5.1% | 84 | 169 ms † |
| 1000 | Coroutines (JDK client) | 65 ms | 239 ms | 529 ms | 8.8% | 480 | 233 ms † |
| 1000 | Coroutines (Netty) | 65 ms | 83 ms | 136 ms | 8.7% | 95 | 57 ms † |
| 2000 | Virtual threads | 65 ms | 75 ms | 76 ms | 10.0% | 22 | 5 ms |
| 2000 | Reactor | 69 ms | 89 ms | 167 ms | 11.2% | 84 | 104 ms † |
| 2000 | Coroutines (JDK client) | **1,288 ms** | **7,921 ms** | 9,662 ms | 23.7% | 1,738 | collapsed |
| 2000 | Coroutines (Netty) | 65 ms | 394 ms | 523 ms | 13.3% | 99 | 465 ms † |
| 3000 | Virtual threads | 66 ms | 76 ms | 88 ms | 9.7% | 22 | 5 ms |
| 3000 | Reactor | 73 ms | 165 ms | 184 ms | 15.7% | 84 | 16 ms |
| 3000 | Coroutines (JDK client) | **3,892 ms** | **7,930 ms** | 8,896 ms | 35.7% | 1,622 | collapsed |
| 3000 | Coroutines (Netty) | 64 ms | 89 ms | 101 ms | 12.2% | 108 | 32 ms † |

No request failed at these rates, except 458 `HttpDeadlineExceeded`
errors for coroutines on the JDK client at 2000 rps.

- **Medians are the same for every healthy model**: 64–73 ms, at the
  ~64 ms floor.
- **Virtual threads are the only model with a flat tail at every rate**
  (p99 73–76 ms), and also the only one whose generator never stalled
  (gen lag max ≤ 6 ms). Every other heavy tail in this table coincides
  with a generator stall, except Reactor at 3000 rps (p99 165 ms with a
  16 ms stall). That level also logged three dropped `Connection refused`
  errors while Netty opened new connections, which may be related, but
  this was not verified. At its least disturbed levels (1000 and
  3000 rps, stalls of 32–57 ms), `coroutinesNetty` had a p99 of
  83–89 ms.
- **Virtual threads use the least CPU and the fewest OS threads**: 22
  platform threads at every rate, against 84–124 for the Netty-based
  models and 445–2,750 for coroutines on the JDK client.

### Database pool

| rps | Model | Wait for connection | Connection held | Pool utilisation |
|---|---|---|---|---|
| 2000 | Virtual threads | 0.02 ms | 17.7 ms | 71% |
| 2000 | Reactor | 0.00 ms | 17.9 ms | 71% |
| 2000 | Coroutines (Netty) | 0.00 ms | 16.2 ms | 65% |
| 3000 | Virtual threads | 2.6 ms | 15.2 ms | 91% |
| 3000 | Reactor | 0.00 ms | 15.4 ms | 92% |
| 3000 | Coroutines (Netty) | 0.00 ms | 14.9 ms | 89% |

With equal DB thread pools, **virtual threads hold a connection about as
long as Reactor** (within 0.3 ms). The 1–2 ms extra hold time reported
in earlier runs does not reproduce in this setup. Only virtual threads
wait for a connection at 3000 rps: they have no executor in front of the
pool, so they queue at the pool itself.

### Overload (4000 rps, above DB capacity)

| Model | Achieved rps | p50 | p99 | Errors | Max in flight | Where requests wait |
|---|---|---|---|---|---|---|
| Virtual threads | 3,167 | 2,059 ms | 2,082 ms | **43,391** (18%), all DB acquire timeouts | 8,325 | DB pool (avg wait 1,834 ms) |
| Reactor | 3,281 | 6,546 ms | **12,731 ms** | 0 | 43,126 | DB executor queue |
| Coroutines (Netty) | 3,188 | 7,627 ms | **15,094 ms** | 0 | 48,281 | DB executor queue |
| Coroutines (JDK client) | 2,994 | 11,533 ms | 19,879 ms | 0 | 61,805 | collapsed HTTP client |

Throughput is set by the DB pool for every healthy model. **The
difference is where the excess waits:**

- **Virtual threads** reach the DB pool directly. Its 2 s acquire
  timeout caps latency at about 2 s and rejects the excess.
- **Reactor and coroutines** queue in the 50-thread DB executor in front
  of the pool, where no timeout applies. Over a 60 s window the queue
  holds more than 40,000 requests, and p99 reaches 12–15 s. Over a longer
  overload it would keep growing.

## 2. `cpu` workload

### Below saturation (250–750 rps)

| rps | Model | p50 | p99 | p99.9 | CPU | Gen lag max |
|---|---|---|---|---|---|---|
| 250 | Virtual threads | 72 ms | 366 ms | 570 ms | 18.1% | 244 ms † |
| 250 | Reactor | 70 ms | 79 ms | 81 ms | 12.9% | 1 ms |
| 250 | Coroutines (JDK client) | 70 ms | 80 ms | 113 ms | 14.6% | 58 ms † |
| 250 | Coroutines (Netty) | 70 ms | 79 ms | 93 ms | 10.5% | 18 ms |
| 500 | Virtual threads | 73 ms | 84 ms | 101 ms | 32.6% | 33 ms † |
| 500 | Reactor | 72 ms | 94 ms | 124 ms | 34.2% | 43 ms † |
| 500 | Coroutines (JDK client) | 72 ms | 84 ms | 96 ms | 34.6% | 13 ms |
| 500 | Coroutines (Netty) | 70 ms | 83 ms | 98 ms | 30.1% | 10 ms |
| 750 | Virtual threads | 78 ms | 107 ms | 139 ms | 49.5% | 21 ms † |
| 750 | Reactor | 72 ms | 109 ms | 135 ms | 61.0% | 31 ms † |
| 750 | Coroutines (JDK client) | 76 ms | 100 ms | 111 ms | 60.6% | 30 ms † |
| 750 | Coroutines (Netty) | 77 ms | 105 ms | 123 ms | 56.2% | 46 ms † |

**All models are equal below saturation**: p50 70–78 ms (the I/O floor
plus 5 ms of rendering), p99 79–109 ms. The one outlier, virtual threads
at 250 rps, is a generator artefact: a 244 ms generator stall with no
matching generator safepoint, so it came from outside the generator JVM.
At 750 rps virtual threads used the least CPU (49.5% against 56–61%),
but on this hybrid CPU a single run is not enough to call that a model
property.

### Saturation and overload (1000 and 1250 rps)

| rps | Model | Achieved rps | p50 | p99 | Errors | DB hold | CPU |
|---|---|---|---|---|---|---|---|
| 1000 | Virtual threads | **998** | **143 ms** | **290 ms** | 0 | 25.2 ms | 79.6% |
| 1000 | Reactor | 918 | 207 ms | 8,197 ms | 0 | 17.8 ms | 77.4% |
| 1000 | Coroutines (Netty) | 998 | 200 ms | 1,237 ms | 0 | 19.3 ms | 79.4% |
| 1000 | Coroutines (JDK client) | 713 | 3,160 ms | 11,441 ms | 8,832 | 18.6 ms | 66.5% |
| 1250 | Virtual threads | 1,001 | 3,030 ms | 10,162 ms | 6,940 (5,431 DB timeouts, 1,509 HTTP deadline) | **41.8 ms** | 85.9% |
| 1250 | Reactor | 878 | 1,695 ms | **31,159 ms** | 0 | 18.2 ms | 71.1% |
| 1250 | Coroutines (Netty) | **1,081** | 5,144 ms | 9,333 ms | 0 | 21.0 ms | 86.4% |
| 1250 | Coroutines (JDK client) | 200 | 4,569 ms | 8,658 ms | 60,972 | 17.0 ms | 35.6% |

CPU saturates at about 1000 rps on this laptop.

- **Virtual threads had the best latency at saturation** (p99 290 ms).
  But all their work, including resuming after the DB query, runs on 12
  carrier threads that are now busy with 5 ms renders, and a virtual
  thread is never preempted. So a thread that holds a DB connection
  waits longer to get a carrier back and release it: DB hold time rose
  from 18 ms to 25 ms at 1000 rps and 42 ms at 1250 rps. At 1250 rps that
  turned the DB pool into a second bottleneck, with 5,431 acquire
  timeouts. In the other models the DB call runs on its own platform
  threads, which the OS does preempt, so their hold time stayed at
  17–21 ms.
- **`coroutinesNetty` kept up at 1000 rps and had the highest throughput
  at 1250 rps** (1,081 rps, no errors), at the cost of a queue (p99
  9.3 s).
- **Reactor fell behind first**: 918 rps at 1000, and only 878 at 1250,
  less than at 1000, with p99 31 s. It renders on `Schedulers.parallel()`,
  while virtual threads and coroutines render on work-stealing pools. A
  likely explanation, not verified here, is that tasks queued behind a
  busy or slow (efficiency-core) worker are not taken over by idle ones.
- **Coroutines on the JDK client collapsed again**, this time with
  `ConnectException` (port exhaustion) and HTTP deadline errors. Read
  those rows as the JDK-client problem below, not as CPU scheduling.

## The JDK-client collapse

Coroutines on the JDK client collapsed at 2000 rps in the `io` workload,
far below the DB limit. A targeted investigation, each step a separate
30 s run at 2000 rps, found:

| Run | Configuration | p50 | p99 | Platform threads | TIME_WAIT sockets after |
|---|---|---|---|---|---|
| A | `coroutines`, as benchmarked | 1,302 ms | 4,095 ms | 1,258 | about 6,000 |
| B | A without the HTTP deadline wrapper | 1,415 ms | 4,801 ms | 1,583 | 6,340 |
| C1 | `virtualThreadsDefaultHttpExecutor` (JDK client, default executor) | 1,008 ms | 5,169 ms | 615 | 5,343 |
| C2 | `virtualThreads` (JDK client, virtual-thread executor) | 66 ms | 75 ms | 22 | 20 |
| D | A plus a busy-spinning thread in the model JVM | 1,371 ms | 4,528 ms | 1,852 | not measured |
| E1 | A, built from the original code before this round of changes | 1,355 ms | 4,604 ms | 1,225 | not measured |
| E2 | C1, built from the original code | 67 ms | 135 ms | 728 | not measured |

- **The cause is the JDK client's default executor**, a growing pool of
  platform threads. With it, the client stops reusing connections under
  load (thousands of sockets in TIME_WAIT per run), its thread pool
  grows to hundreds or thousands of threads, and latency runs away. The
  same blocking virtual-thread code is healthy with a virtual-thread
  executor (C2) and collapses with the default one (C1).
- **It is not caused by coroutines** (`coroutinesNetty` is healthy), by
  the HTTP deadline wrapper (B), by the generator moving to its own JVM
  (D), or by any change in this round: the original code collapses the
  same way (E1), and its default-executor virtual-thread variant is
  already strained (E2: p99 135 ms, 728 threads).
- **Open question:** on 2026-11-14 the same code handled 3000 rps on this
  machine without collapsing, so something in the environment changed.
  The machine was idle during the investigation. A VPN client
  (`OpenVPNConnect`) was running, and VPN network filters make every new
  connection more expensive, which is exactly what this failure mode
  depends on. This was not tested.

Practical takeaway: when using the JDK `HttpClient` under load, give it
an explicit executor. Its default does not hold up here.

## Generator stalls

The load generator busy-spins in its own JVM. Its lag (how late it sends
a request) is reported per level and is already included in latency.
Lag above about 20 ms appeared at most levels except the virtual-thread
`io` levels († in the tables).

For the `cpu` run, the generator also logged its GC and safepoints:

- **No generator GC happened in any level** (`genGcCount` = 0).
- **Every long safepoint was time spent *reaching* the safepoint**, in
  steps of about 16, 32, 47 and 63 ms: whole multiples of Windows' 15.6 ms
  scheduler tick. A generator thread was ready to run, but the OS did not
  schedule it.
- **Some lag spikes have no matching safepoint at all.** For example,
  virtual threads at 250 rps (`cpu`) had a 244 ms lag spike, while the
  longest generator safepoint in that level was 16 ms.

So the stalls are OS scheduling delays and outside interference, not
work inside the generator. Even at low CPU load the generator thread
competes for cores with the model host and the downstream JVM. The `io`
run predates this logging, so its stalls can only be seen in the lag
columns.

## Limits

- **One run per workload.** Tails at the 100 ms scale moved between runs
  in earlier rounds; treat tail differences below that as unconfirmed.
- **Generator stalls** distort many tail values (marked †). Medians and
  overload behaviour are not affected.
- **One laptop, hybrid CPU**: the load generator, the model host and the
  downstream JVM share 12 logical cores, two of them on fast
  performance cores. The `cpu` workload is especially sensitive to how
  Windows places threads on core types.
- **Ephemeral ports**: overload levels using the JDK client leave up to
  16,000 sockets in TIME_WAIT. The runner waited up to 2 minutes before
  each such next level. Within a level, coroutines on the JDK client ran
  out of ports in the `cpu` workload (`ConnectException`).
- **The database is simulated** (a semaphore plus a sleep), and Windows'
  15.6 ms timer rounds every wait up.

## Raw data

In `jmh-bench/build/results/realistic/`:

- `run1-io.csv`, `run1-io.log`: the `io` run.
- `run1-cpu.csv`, `run1-cpu.log`, `run1-cpu-generator-safepoints/`: the
  `cpu` run, with one generator safepoint log per level.
- `investigation-coroutines/`: the runs A–D from the investigation.
