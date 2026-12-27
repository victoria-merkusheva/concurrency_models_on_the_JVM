package bench

import kotlinx.coroutines.Dispatchers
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
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import java.time.Duration
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
class NonBlockingWaitBenchmark {

    @Param("1000", "10000", "100000")
    var tasks = 0

    @Param("10")
    var delayMs = 0L

    @Benchmark
    fun virtualThreads() {
        Executors.newVirtualThreadPerTaskExecutor().use { executor ->
            repeat(tasks) { executor.execute { Thread.sleep(delayMs) } }
        }
    }

    @Benchmark
    fun reactor() {
        Flux.range(0, tasks)
            .flatMap({ Mono.delay(Duration.ofMillis(delayMs)) }, tasks)
            .blockLast()
    }

    @Benchmark
    fun reactorMonoWhen() {
        Mono.`when`(List(tasks) { Mono.delay(Duration.ofMillis(delayMs)) })
            .block()
    }

    @Benchmark
    fun coroutines() = runBlocking(Dispatchers.Default) {
        repeat(tasks) { launch { delay(delayMs) } }
    }
}
