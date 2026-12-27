# Results

Run date: 2026-10-25

## Environment

| | |
|---|---|
| OS | Windows 11 Enterprise (10.0.26200) |
| CPU | 12 logical cores |
| RAM | 40 GB |
| JDK | OpenJDK 21.0.12.1 (Microsoft build) |
| Libraries | Reactor 3.7.6, kotlinx-coroutines 1.10.2, Kotlin 2.1.21, JMH 1.37 |
| JMH settings | `fork = 1`, 2 × 2 s warmup, 3 × 3 s measurement, `-Xms2g -Xmx2g`, `-prof gc` |

Commands:

```bash
./gradlew jmh
./gradlew footprint -PfootprintTasks=1000000
```

All JMH scores are `ms/op`, lower is better; one op = the whole batch of
tasks. On Windows a 10 ms sleep actually lasts ~15.6 ms (timer
resolution), so ~16 ms is the floor for any batch with a 10 ms wait.

## 1. Waiting without blocking a thread

Each task waits 10 ms using the model's native wait.

| Tasks | Virtual threads | Coroutines | Reactor `Mono.when` | Reactor `flatMap` |
|---|---|---|---|---|
| 1k | 17 ms | 18 ms | — | 16 ms |
| 10k | 32 ms | 44 ms | 20 ms | 102–111 ms |
| 100k | 241 ms | 416 ms | **39 ms** | 4,734–5,584 ms |

Reactor's own scheduling is the fastest. `flatMap` with a concurrency of
100k becomes quadratic: finished inner subscriptions are removed from an
array by copying it. Waiting on the same `Mono.delay` calls with
`Mono.when` confirms the slowdown comes from the operator, not from
Reactor's timers.

`Mono.when` was added after the main run and measured in a separate run
(10k and 100k only); it is not in `results-jdk21.json`.

## 2. Blocking calls

Each task makes a blocking 10 ms call (simulates JDBC or a blocking HTTP
client).

| Tasks | Virtual threads | Coroutines on VT dispatcher | 200-thread pool | Reactor `boundedElastic` | Coroutines `Dispatchers.IO` |
|---|---|---|---|---|---|
| 1k | 16 ms | 16 ms | 82 ms | 142 ms | 249 ms |
| 10k | 32 ms | 31 ms | 805 ms | 1,347 ms | 2,448 ms |
| 100k | **136 ms** | 224 ms | 7,815 ms | 13,087 ms | 26,931 ms |

With blocking code, virtual threads are 50–200× faster. Bounded pools
(200 threads, `boundedElastic` = 10 × cores, `Dispatchers.IO` = 64)
degrade linearly with the number of tasks. Coroutines keep up only when
blocking work runs on a virtual-thread dispatcher.

## 3. Fan-out

Each request calls 3 downstreams (10/20/30 ms) in parallel; ideal ≈ 30 ms.

| Requests | Virtual threads | Reactor `Mono.zip` | Coroutines `async` |
|---|---|---|---|
| 1k | 45 ms | 46 ms | 44 ms |
| 10k | 78 ms | 141 ms | **58 ms** |

Reactor's slowdown at 10k is the same `flatMap` effect as in section 1.

## 4. CPU-bound work (control)

1000 tasks of `Blackhole.consumeCPU(100000)`.

| Pool per core | Virtual threads | Reactor `parallel` | Coroutines `Default` |
|---|---|---|---|
| 27 ms | 30 ms | 40 ms | 33 ms |

All within noise: none of the models speeds up CPU work, as expected.

## 5. Pinning on JDK 21

Virtual threads sleeping 10 ms while holding a per-task lock.

| Tasks | `synchronized` | `ReentrantLock` |
|---|---|---|
| 1k | 1,348 ms | 17 ms |
| 10k | **13,341 ms** | 33 ms |

Blocking inside `synchronized` pins the carrier thread, so only 12 tasks
(one per carrier) make progress at a time — about 400× slower at 10k.
Any library that blocks inside `synchronized` silently removes the
benefit of virtual threads on JDK 21. JDK 24+ (JEP 491) should fix this;
not measured yet.

## 6. Cancellation

Start N tasks parked for 1 hour, cancel all, wait until cleaned up.

| Tasks | Virtual threads `shutdownNow` | Reactor `dispose` | Coroutines `cancelAndJoin` |
|---|---|---|---|
| 10k | 41 ms | **2.5 ms** | 37 ms |
| 100k | 400–4,200 ms (unstable) | **41 ms** | 442 ms |

The virtual-thread result at 100k swung by 10× between iterations and is
not reliable yet.

## 7. Memory for 1M parked tasks

Heap retained after GC while 1M tasks wait (`Footprint.kt`), two runs.

| | Virtual threads | Reactor | Coroutines |
|---|---|---|---|
| Retained heap | ~857 MB | ~320–336 MB | ~210–300 MB |
| Per task | ~900 B | ~335–350 B | ~220–310 B |
| OS threads | 45 | 45 | 45 |

None of the models creates OS threads per task. Start-up time varied a
lot between runs (coroutines: 1 s vs 10 s), so it is not reported.

## Summary

- **Blocking code:** virtual threads win by 50–200×. Reactor and
  coroutines need their blocking work moved onto virtual threads to
  keep up.
- **Non-blocking code:** all three are in the same range; Reactor's
  scheduler is the fastest, coroutines win the fan-out.
- **Operator choice matters:** Reactor `flatMap` with very high
  concurrency is quadratic; `Mono.when`/`Mono.zip` over a collection is
  not.
- **JDK 21 pinning** is the main virtual-thread risk.
- **Memory:** virtual threads use ~3–4× more heap per parked task than
  Reactor or coroutines.

## Limits

- Single fork on a laptop; several results have wide error bars. Good
  for comparing orders of magnitude, not differences of a few percent.
- Measures scheduling overhead only. Database drivers, connection pools
  and serialization dominate real services (planned HTTP stage).

## Next steps

1. Run on JDK 25 (`./gradlew jmh -PjavaVersion=25`) to check JEP 491.
2. Add Reactor on a virtual-thread scheduler
   (`Schedulers.fromExecutorService`) and `StructuredTaskScope` fan-out.
3. Rerun with `fork = 3`, ideally on a quiet Linux machine.
4. HTTP stage: WebFlux vs MVC + virtual threads vs suspend controllers
   under k6 load, with a delay mock and a local MySQL.
