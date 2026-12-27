package bench

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.openjdk.jmh.annotations.Benchmark
import org.openjdk.jmh.annotations.BenchmarkMode
import org.openjdk.jmh.annotations.Mode
import org.openjdk.jmh.annotations.OutputTimeUnit
import org.openjdk.jmh.annotations.Param
import org.openjdk.jmh.annotations.Scope
import org.openjdk.jmh.annotations.Setup
import org.openjdk.jmh.annotations.State
import org.openjdk.jmh.annotations.TearDown
import org.openjdk.jmh.infra.Blackhole
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import reactor.core.scheduler.Schedulers
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
class CpuBoundBenchmark {

    @Param("1000")
    var tasks = 0

    @Param("100000")
    var cpuTokens = 0L

    private lateinit var corePool: ExecutorService

    @Setup
    fun setup() {
        corePool = Executors.newFixedThreadPool(
            Runtime.getRuntime().availableProcessors()
        )
    }

    @TearDown
    fun tearDown() {
        corePool.shutdownNow()
    }

    @Benchmark
    fun platformThreadPoolPerCore() {
        val done = CountDownLatch(tasks)
        repeat(tasks) {
            corePool.execute {
                Blackhole.consumeCPU(cpuTokens)
                done.countDown()
            }
        }
        done.await()
    }

    @Benchmark
    fun virtualThreads() {
        Executors.newVirtualThreadPerTaskExecutor().use { executor ->
            repeat(tasks) { executor.execute { Blackhole.consumeCPU(cpuTokens) } }
        }
    }

    @Benchmark
    fun reactorParallel() {
        Flux.range(0, tasks)
            .flatMap({
                Mono.fromRunnable<Unit> { Blackhole.consumeCPU(cpuTokens) }
                    .subscribeOn(Schedulers.parallel())
            }, tasks)
            .blockLast()
    }

    @Benchmark
    fun coroutinesDefault() = runBlocking(Dispatchers.Default) {
        repeat(tasks) { launch { Blackhole.consumeCPU(cpuTokens) } }
    }
}
