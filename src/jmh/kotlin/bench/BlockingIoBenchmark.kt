package bench

import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExecutorCoroutineDispatcher
import kotlinx.coroutines.asCoroutineDispatcher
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
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import reactor.core.scheduler.Scheduler
import reactor.core.scheduler.Schedulers
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
class BlockingIoBenchmark {

    @Param("1000", "10000", "100000")
    var tasks = 0

    @Param("10")
    var delayMs = 0L

    private lateinit var platformThreadPool: ExecutorService
    private lateinit var virtualThreadDispatcher: ExecutorCoroutineDispatcher
    private lateinit var boundedElastic200: Scheduler
    private lateinit var dispatchersIo200: CoroutineDispatcher

    @Setup
    fun setup() {
        platformThreadPool = Executors.newFixedThreadPool(POOL_MAX_THREADS)
        virtualThreadDispatcher = Executors.newVirtualThreadPerTaskExecutor()
            .asCoroutineDispatcher()
        boundedElastic200 = Schedulers.newBoundedElastic(
            POOL_MAX_THREADS, Int.MAX_VALUE, "boundedElastic200"
        )
        // A limitedParallelism view of IO is not capped by IO's default 64 threads.
        dispatchersIo200 = Dispatchers.IO.limitedParallelism(POOL_MAX_THREADS)
    }

    @TearDown
    fun tearDown() {
        platformThreadPool.shutdownNow()
        virtualThreadDispatcher.close()
        boundedElastic200.dispose()
    }

    @Benchmark
    fun platformThreadPool200() {
        val done = CountDownLatch(tasks)
        repeat(tasks) {
            platformThreadPool.execute {
                Thread.sleep(delayMs)
                done.countDown()
            }
        }
        done.await()
    }

    @Benchmark
    fun virtualThreads() {
        Executors.newVirtualThreadPerTaskExecutor().use { executor ->
            repeat(tasks) { executor.execute { Thread.sleep(delayMs) } }
        }
    }

    @Benchmark
    fun reactorBoundedElastic() {
        Flux.range(0, tasks)
            .flatMap({
                Mono.fromRunnable<Unit> { Thread.sleep(delayMs) }
                    .subscribeOn(Schedulers.boundedElastic())
            }, tasks)
            .blockLast()
    }

    @Benchmark
    fun reactorBoundedElastic200() {
        Flux.range(0, tasks)
            .flatMap({
                Mono.fromRunnable<Unit> { Thread.sleep(delayMs) }
                    .subscribeOn(boundedElastic200)
            }, tasks)
            .blockLast()
    }

    @Benchmark
    fun coroutinesDispatchersIo() = runBlocking {
        repeat(tasks) { launch(Dispatchers.IO) { Thread.sleep(delayMs) } }
    }

    @Benchmark
    fun coroutinesDispatchersIo200() = runBlocking {
        repeat(tasks) { launch(dispatchersIo200) { Thread.sleep(delayMs) } }
    }

    @Benchmark
    fun coroutinesVirtualThreadDispatcher() = runBlocking {
        repeat(tasks) {
            launch(virtualThreadDispatcher) { Thread.sleep(delayMs) }
        }
    }

    private companion object {
        const val POOL_MAX_THREADS = 200
    }
}
