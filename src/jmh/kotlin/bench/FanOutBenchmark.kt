package bench

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.openjdk.jmh.annotations.Benchmark
import org.openjdk.jmh.annotations.BenchmarkMode
import org.openjdk.jmh.annotations.Mode
import org.openjdk.jmh.annotations.OutputTimeUnit
import org.openjdk.jmh.annotations.Param
import org.openjdk.jmh.annotations.Scope
import org.openjdk.jmh.annotations.State
import org.openjdk.jmh.infra.Blackhole
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import java.time.Duration
import java.util.concurrent.Callable
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
class FanOutBenchmark {

    @Param("1000", "10000")
    var requests = 0

    @Benchmark
    fun virtualThreads(bh: Blackhole) {
        val done = CountDownLatch(requests)
        Executors.newVirtualThreadPerTaskExecutor().use { executor ->
            repeat(requests) {
                executor.execute {
                    val calls = DOWNSTREAM_DELAYS_MS.map { ms ->
                        executor.submit(Callable { Thread.sleep(ms); ms })
                    }
                    bh.consume(calls.sumOf { it.get() })
                    done.countDown()
                }
            }
            done.await()
        }
    }

    @Benchmark
    fun reactor(bh: Blackhole) {
        Flux.range(0, requests)
            .flatMap({
                Mono.zip(
                    DOWNSTREAM_DELAYS_MS.map { ms ->
                        Mono.delay(Duration.ofMillis(ms)).thenReturn(ms)
                    }
                ) { results -> results.sumOf { it as Long } }
            }, requests)
            .doOnNext(bh::consume)
            .blockLast()
    }

    @Benchmark
    fun coroutines(bh: Blackhole) = runBlocking(Dispatchers.Default) {
        repeat(requests) {
            launch {
                val total = coroutineScope {
                    DOWNSTREAM_DELAYS_MS
                        .map { ms -> async { delay(ms); ms } }
                        .sumOf { it.await() }
                }
                bh.consume(total)
            }
        }
    }

    private companion object {
        val DOWNSTREAM_DELAYS_MS = listOf(10L, 20L, 30L)
    }
}
