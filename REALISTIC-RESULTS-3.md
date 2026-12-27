# Results: realistic scenario, run 3

Run date: 2026-11-22, 09:57–10:48. Code: package `bench.realistic` (see the
[README](README.md#realistic-scenario-benchrealistic)), unchanged since
[run 2](REALISTIC-RESULTS-2.md). This run repeats both workloads with the
same settings as [run 1](REALISTIC-RESULTS-1.md) and run 2.

> **Power source changed during this run.** The laptop was on battery from
> 09:52:53 to 10:36:49 (Windows `Kernel-Power` event 105) and on AC power
> otherwise. Runs 1 and 2 were on AC, apart from a 3-minute battery spell
> in run 2's `cpu` run, between levels. So:
>
> | Part of run 3 | Power |
> |---|---|
> | `io`, all 20 levels | battery |
> | `cpu`, virtual threads and Reactor (10 levels) | battery |
> | `cpu`, coroutines at 250 rps | switched to AC during the level |
> | `cpu`, rest of coroutines and `coroutinesNetty` | AC |
>
> Read run 3's CPU numbers and its `cpu`-workload capacity with that in
> mind. Latency below saturation is not affected.

## Summary

- **Below saturation, all healthy models are equal again**: medians at the
  ~64 ms floor (`io`) and 70–85 ms (`cpu`), p99 under 90 ms in `io` up to
  3000 rps.
- **Virtual threads in `io` are clean again** (p99 74–79 ms up to
  3000 rps, generator lag ≤ 18 ms), as in run 1. Run 2's bad virtual-thread
  levels (1000 rps with 122 `ConnectException`s, 2000 rps with p99 286 ms)
  did not reproduce, which supports reading them as environment noise.
- **Overload at 4000 rps (`io`) reproduced for the second time**: Reactor
  and `coroutinesNetty` queue without limit (p99 11.5 s and 14.9 s), and
  virtual threads reject at the DB pool's 2 s timeout. On battery,
  virtual threads rejected far more (32% instead of 17–18%) and achieved
  only 2,614 rps, while the DB pool sat at 87% utilisation. See
  [Overload](#overload-4000-rps).
- **In the `cpu` workload, 1250 rps was not an overload this time.** All
  four models kept up (1,201–1,247 rps, no errors), while in runs 1 and 2
  no model reached more than 1,081 rps. The machine had more usable CPU
  capacity in this run, on battery and on AC alike, so **run 3's `cpu`
  rows cannot be used to rank models at saturation.** The cause was not
  identified (see [Limits](#limits)).
- **Two results held in all three runs:**
  1. **Under CPU load, virtual threads hold DB connections longest**:
     31.8 ms at 1250 rps (`cpu`), against 16.6–20.7 ms for the other
     models.
  2. **Coroutines on the JDK HTTP client break down in `io` from
     2000 rps** (p99 4.3 s). This time it was already degrading at
     1000 rps (p99 329 ms).
- **Allocation per request is stable across runs 2 and 3**: Reactor
  ~30 KB, `coroutinesNetty` ~31 KB, coroutines on the JDK client ~52 KB,
  virtual threads ~57–59 KB.
- **Host CPU in `io` was up to 2.7× higher than in run 2** for the same
  rate, most likely because of the lower clock on battery. Across three
  runs the models' CPU ranking in `io` changed every time, so **no CPU
  ranking can be claimed for `io`**.

## Environment

| | |
|---|---|
| Machine | Laptop, Windows 11 Enterprise, Intel i5-1235U (2 hyperthreaded performance cores + 8 efficiency cores = 12 logical cores), 40 GB. **Battery for `io` and half of `cpu`**, see above. Power plan "Balanced". |
| Other programs | IntelliJ IDEA, Chrome, RustDesk running (not idle) |
| JDK | OpenJDK 21 (Microsoft build), as in runs 1–2 |
| Libraries | Reactor 3.7.6, Reactor Netty 1.2.6, kotlinx-coroutines 1.10.2, Kotlin 2.1.21 |
| JVMs per level | model host `-Xms2g -Xmx2g`, load generator `-Xms1g -Xmx1g`; one downstream JVM `-Xmx1g` for the whole run |
| Load per level | 10 s warmup + 60 s measured, 30 s drain limit |
| `io` workload | ~95 µs of rendering per request; 500, 1000, 2000, 3000, 4000 rps |
| `cpu` workload | ~5 ms of rendering per request (single thread); 250, 500, 750, 1000, 1250 rps |

```bash
./gradlew realistic                  # io: 27 min
./gradlew realistic -Pworkload=cpu   # cpu: 25 min
```

How to read the tables (same as runs 1 and 2):

- Latencies are for **successful requests only**, measured from each
  request's scheduled start.
- **CPU** is the model host process only, as a share of all 12 logical
  cores, over the measured interval.
- **Gen lag max** is the longest delay between a request's scheduled start
  and its sending. Rows where it exceeds 20 ms are marked †.
- All 40 rows are valid (every phase drained, and the host reported no
  work still running). No generator GC happened in any level.

## 1. `io` workload (all on battery)

### Normal load (500–3000 rps)

| rps | Model | p50 | p99 | p99.9 | p99 run 2 | CPU | Platform threads | Gen lag max |
|---|---|---|---|---|---|---|---|---|
| 500 | Virtual threads | 64 ms | 74 ms | 75 ms | 81 ms | 4.0% | 22 | 18 ms |
| 500 | Reactor | 64 ms | 73 ms | 81 ms | 73 ms | 3.8% | 84 | 6 ms |
| 500 | Coroutines (JDK client) | 65 ms | 80 ms | 108 ms | 74 ms | 8.7% | 827 | 20 ms † |
| 500 | Coroutines (Netty) | 62 ms | 73 ms | 90 ms | 73 ms | 2.5% | 95 | 32 ms † |
| 1000 | Virtual threads | 66 ms | 75 ms | 79 ms | 1,612 ms | 7.6% | 22 | 16 ms |
| 1000 | Reactor | 62 ms | 73 ms | 92 ms | 73 ms | 6.6% | 84 | 3 ms |
| 1000 | Coroutines (JDK client) | 81 ms | **329 ms** | 389 ms | 76 ms | 17.8% | 619 | 25 ms † |
| 1000 | Coroutines (Netty) | 65 ms | 74 ms | 99 ms | 74 ms | 4.8% | 95 | 32 ms † |
| 2000 | Virtual threads | 66 ms | 77 ms | 86 ms | 286 ms | 16.4% | 22 | 7 ms |
| 2000 | Reactor | 64 ms | 75 ms | 103 ms | 73 ms | 11.5% | 84 | 15 ms |
| 2000 | Coroutines (JDK client) | **867 ms** | **4,344 ms** | 6,619 ms | 3,761 ms | 21.5% | 1,258 | collapsed |
| 2000 | Coroutines (Netty) | 64 ms | 85 ms | 122 ms | 82 ms | 10.7% | 102 | 64 ms † |
| 3000 | Virtual threads | 66 ms | 79 ms | 90 ms | 75 ms | 23.9% | 22 | 8 ms |
| 3000 | Reactor | 62 ms | 84 ms | 89 ms | 81 ms | 22.0% | 84 | 10 ms |
| 3000 | Coroutines (JDK client) | **1,001 ms** | **3,266 ms** | 4,230 ms | 2,934 ms | 24.6% | 2,502 | collapsed |
| 3000 | Coroutines (Netty) | 67 ms | 87 ms | 99 ms | 83 ms | 14.4% | 102 | 30 ms † |

No request failed at these rates.

- **Virtual threads, Reactor and `coroutinesNetty` are equivalent**: p50
  62–67 ms, p99 73–87 ms at every rate. Their p99 differences are under
  15 ms and change order between runs.
- **Virtual threads and Reactor had the quietest generator** (lag ≤ 18 ms
  at every level). Every `coroutinesNetty` level had a 30–64 ms generator
  stall, as in runs 1 and 2. This is a repeating pattern now, but whether
  the model causes it (for example by competing for cores with the
  generator) was not tested.
- **Coroutines on the JDK client** were already degrading at 1000 rps
  (p99 329 ms, 619 platform threads, 1 GB heap after GC) and collapsed
  from 2000 rps, as in runs 1 and 2. The cause is the JDK client's default
  executor (see [run 1](REALISTIC-RESULTS-1.md#the-jdk-client-collapse)).
- **CPU:** all models used more CPU than in run 2 at the same rate
  (Reactor 9.0% → 22.0% at 3000 rps, virtual threads 10.4% → 23.9%),
  except coroutines on the JDK client. The work per request did not change
  (allocation per request is the same), so the most likely cause is the
  lower clock on battery. The CPU ranking at 3000 rps was:

  | Run | Lowest → highest CPU at 3000 rps |
  |---|---|
  | 1 | virtual threads 9.7%, Netty coroutines 12.2%, Reactor 15.7% |
  | 2 | Reactor 9.0%, virtual threads 10.4%, Netty coroutines 11.0% |
  | 3 | Netty coroutines 14.4%, Reactor 22.0%, virtual threads 23.9% |

  Each model came first in one run, so CPU differences in `io` are within
  noise on this machine.

### Overload (4000 rps)

| Model | Achieved rps | p50 | p99 | Errors | Max in flight | DB util | CPU | Run 2: rps / p99 / errors |
|---|---|---|---|---|---|---|---|---|
| Virtual threads | **2,614** | 2,064 ms | 2,094 ms | **77,766 (32%)**, all DB acquire timeouts | 8,327 | **87%** | 43.8% | 3,200 / 2,071 ms / 17% |
| Reactor | 3,338 | 5,907 ms | 11,535 ms | 0 | 39,127 | 98% | 24.6% | 3,289 / 12,673 ms / 0 |
| Coroutines (Netty) | 3,197 | 7,444 ms | 14,924 ms | 0 | 47,649 | 100% | 15.3% | 3,196 / 14,927 ms / 0 |
| Coroutines (JDK client) | 3,165 | 8,646 ms | 16,053 ms | 0 | 51,872 | 99% | 24.9% | 3,140 / 17,105 ms / 0 |

- **Reactor and both coroutine models reproduced run 2 almost exactly**:
  throughput is set by the DB pool, and the excess queues in the
  50-thread DB executor until p99 reaches 11.5–16 s.
- **Virtual threads lost more than in runs 1 and 2.** The DB pool's 2 s
  timeout still caps latency, but the pool itself was only 87% busy while
  77,766 requests timed out waiting for it. Runs 1 and 2 show the same
  effect on a smaller scale: 93–95% utilisation for virtual threads,
  against 98–99% for the models that queue in an executor. A likely
  explanation, not verified here: with 8,000 virtual threads parked on the
  pool's semaphore, every released connection must wake a waiter and get
  it onto a carrier thread before the connection is used again, and on a
  slower (battery) CPU that hand-off costs more. The host's CPU at this
  level (43.8%, against 16–22% in runs 1–2) fits that explanation.

## 2. `cpu` workload

Virtual threads and Reactor ran on battery, the two coroutine models on
AC (see the note at the top).

| rps | Model | Achieved rps | p50 | p99 | p99.9 | Errors | DB hold | CPU | Gen lag max |
|---|---|---|---|---|---|---|---|---|---|
| 250 | Virtual threads | 250 | 74 ms | 88 ms | 92 ms | 0 | 17.8 ms | 21.7% | 32 ms † |
| 250 | Reactor | 250 | 71 ms | 81 ms | 101 ms | 0 | 17.4 ms | 15.4% | 31 ms † |
| 250 | Coroutines (JDK client) | 250 | 71 ms | 80 ms | 83 ms | 0 | 17.3 ms | 13.7% | 2 ms |
| 250 | Coroutines (Netty) | 250 | 69 ms | 78 ms | 89 ms | 0 | 17.3 ms | 11.5% | 31 ms † |
| 500 | Virtual threads | 499 | 75 ms | 88 ms | 95 ms | 0 | 17.8 ms | 39.9% | 15 ms |
| 500 | Reactor | 499 | 70 ms | 82 ms | 91 ms | 0 | 17.2 ms | 28.4% | 37 ms † |
| 500 | Coroutines (JDK client) | 499 | 71 ms | 82 ms | 97 ms | 0 | 17.1 ms | 30.7% | 30 ms † |
| 500 | Coroutines (Netty) | 499 | 71 ms | 83 ms | 95 ms | 0 | 17.2 ms | 33.3% | 12 ms |
| 750 | Virtual threads | 749 | 75 ms | 152 ms | 184 ms | 0 | 19.3 ms | 49.3% | 32 ms † |
| 750 | Reactor | 749 | 70 ms | 91 ms | 98 ms | 0 | 17.8 ms | 44.1% | 15 ms |
| 750 | Coroutines (JDK client) | 749 | 75 ms | 98 ms | 111 ms | 0 | 18.3 ms | 49.4% | 19 ms |
| 750 | Coroutines (Netty) | 749 | 72 ms | 95 ms | 107 ms | 0 | 18.6 ms | 46.9% | 29 ms † |
| 1000 | Virtual threads | 998 | 84 ms | 228 ms | 325 ms | 0 | 20.7 ms | 68.2% | 33 ms † |
| 1000 | Reactor | 998 | 78 ms | 154 ms | 292 ms | 0 | 16.8 ms | 74.3% | 23 ms † |
| 1000 | Coroutines (JDK client) | 998 | 77 ms | 116 ms | 136 ms | 0 | 18.2 ms | 68.0% | 36 ms † |
| 1000 | Coroutines (Netty) | 998 | 81 ms | 129 ms | 164 ms | 0 | 19.9 ms | 62.9% | 33 ms † |
| 1250 | Virtual threads | 1,235 | 700 ms | 1,425 ms | 1,804 ms | 0 | **31.8 ms** | 85.1% | 73 ms † |
| 1250 | Reactor | **1,247** | **80 ms** | **412 ms** | 586 ms | 0 | 16.6 ms | 80.3% | 41 ms † |
| 1250 | Coroutines (JDK client) | 1,201 | 767 ms | 2,673 ms | 2,739 ms | 0 | 19.4 ms | 85.5% | 47 ms † |
| 1250 | Coroutines (Netty) | 1,244 | 404 ms | 680 ms | 830 ms | 0 | 20.7 ms | 83.5% | 39 ms † |

### Comparison with runs 1 and 2 at the top rates

| rps | Model | Run 1: rps / p99 | Run 2: rps / p99 | Run 3: rps / p99 |
|---|---|---|---|---|
| 1000 | Virtual threads | 998 / 290 ms | 990 / 1,112 ms | 998 / 228 ms |
| 1000 | Reactor | 918 / 8,197 ms | 998 / 128 ms | 998 / 154 ms |
| 1000 | Coroutines (JDK client) | 713 / 11,441 ms (collapsed) | 995 / 393 ms | 998 / 116 ms |
| 1000 | Coroutines (Netty) | 998 / 1,237 ms | 998 / 275 ms | 998 / 129 ms |
| 1250 | Virtual threads | 1,001 / 10,162 ms, 6,940 errors | 882 / 10,876 ms, 18,894 errors | 1,235 / 1,425 ms, 0 errors |
| 1250 | Reactor | 878 / 31,159 ms | 935 / 28,262 ms | 1,247 / 412 ms |
| 1250 | Coroutines (JDK client) | 200 / 8,658 ms (collapsed) | 990 / 16,114 ms | 1,201 / 2,673 ms |
| 1250 | Coroutines (Netty) | 1,081 / 9,333 ms | 1,075 / 9,783 ms | 1,244 / 680 ms |

- **1250 rps was below saturation in run 3**, for both the battery half
  (virtual threads, Reactor) and the AC half (coroutines). In runs 1 and 2
  the same level was an overload for every model. The machine gave this
  run more CPU throughput than the earlier ones, so the saturation
  ranking cannot be compared across runs. Which model "wins" at 1000 and
  1250 rps changed in every run: virtual threads in run 1, Reactor in
  run 2 at 1000 rps, Reactor in run 3 at 1250 rps.
- **Virtual threads' DB hold time grows with CPU load, in every run**:
  31.8 ms at 1250 rps here (25–42 ms in runs 1–2), against 16.6–20.7 ms
  for the others. A virtual thread that finishes its DB query needs a free
  carrier thread to release the connection, and carriers are busy with
  5 ms renders that are never preempted. This is the most robust
  model-specific result of the `cpu` workload. Here it did not yet cause
  DB timeouts, because the pool still had headroom (hold 31.8 ms × 1235 rps
  ≈ 39 of 50 connections).
- **Below 1000 rps all models are equal** (p99 78–98 ms), except virtual
  threads at 750 rps (p99 152 ms, with a 32 ms generator stall). That
  outlier did not appear in runs 1 or 2.
- **Coroutines on the JDK client did not collapse in `cpu`** (no
  `ConnectException`, unlike run 1), as in run 2.
- One `Connection refused` from the Reactor Netty client was logged and
  dropped during Reactor at 500 rps (`onErrorDropped`, not a failed
  request; it does not appear in the row's errors). Run 1 logged the same
  kind of error for Reactor at 3000 rps (`io`).

## 3. Memory (model host)

| Model | Alloc per request, `io` (runs 2 → 3) | Heap after GC, `io` 3000 rps (runs 2 → 3) | Heap after GC, `io` 4000 rps (runs 2 → 3) |
|---|---|---|---|
| Virtual threads | 56.6–60.2 → 56.9–58.3 KB | 295 → 353 MB | 461 → 435 MB |
| Reactor | 29.8–30.7 → 29.9–30.3 KB | 194 → 252 MB | 507 → 519 MB |
| Coroutines (JDK client) | 51.8–53.2 → 51.6–53.2 KB | 1,655 → 1,484 MB | 1,661 → 1,502 MB |
| Coroutines (Netty) | 30.9–31.9 → 31.0–31.9 KB | 60 → 55 MB | 136 → 100 MB |

- **Allocation per request reproduces within 3%** for every model, and
  does not depend on power source or workload. Netty-based models allocate
  about half as much per request as the JDK-client models.
- **`coroutinesNetty` retains the least heap** at every rate (≤ 100 MB even
  with 47,000 queued requests at 4000 rps). Reactor, which queues the same
  number of requests, retained 519 MB. Coroutines on the JDK client
  retained 0.5 GB already at 500 rps and 1.5 GB from 2000 rps.

## Limits

- **Mixed power source.** See the note at the top. Run 3's host CPU
  numbers in `io` are not comparable with runs 1 and 2, and its `cpu`
  rows at 1000–1250 rps describe a machine with more capacity than in
  runs 1 and 2.
- **Unexplained capacity change in `cpu`.** The coroutine levels, run on
  AC, also kept up at 1250 rps, so the battery alone does not explain
  it. The machine's thermal state (run 3 started on a machine that had
  been idle overnight; run 2's `cpu` came right after its `io` run),
  turbo behaviour and background load are all possible causes. None was
  measured: the runner does not record CPU frequency or temperature.
- **Generator stalls** (†) remain at 20–73 ms in many levels, mostly in
  `cpu` and in `coroutinesNetty` (`io`). Medians and overload behaviour
  are not affected.
- **One laptop, hybrid CPU, other programs running.** The generator,
  model host and downstream JVM share 12 logical cores.
- **The database is simulated** (a semaphore plus a sleep), and Windows'
  15.6 ms timer rounds every wait up.

## Raw data

In `jmh-bench/build/results/realistic/`:

- `run3-io.csv`, `run3-io.log`, `run3-io-generator-safepoints/`: the `io`
  run (the CSV is a copy of `realistic-io-jdk21-20261122-095657.csv`).
- `run3-cpu.csv`, `run3-cpu.log`, `run3-cpu-generator-safepoints/`: the
  `cpu` run (copy of `realistic-cpu-jdk21-20261122-102333.csv`).
- The modification times of the safepoint logs give each level's end
  time, which was used to match levels to the power-source changes.
