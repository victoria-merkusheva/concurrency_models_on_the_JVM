package bench

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.cancelAndJoin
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
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
class CancellationBenchmark {

    @Param("10000", "100000")
    var tasks = 0

    @Benchmark
    fun virtualThreads() {
        val started = CountDownLatch(tasks)
        val executor = Executors.newVirtualThreadPerTaskExecutor()
        repeat(tasks) {
            executor.submit(Runnable {
                started.countDown()
                Thread.sleep(CANCELLATION_WAIT)
            })
        }
        started.await()
        executor.shutdownNow()
        executor.awaitTermination(1, TimeUnit.MINUTES)
    }

    @Benchmark
    fun reactor() {
        val started = CountDownLatch(tasks)
        val cancelled = CountDownLatch(tasks)
        val subscription = Flux.range(0, tasks)
            .flatMap({
                Mono.delay(CANCELLATION_WAIT)
                    .doOnSubscribe { started.countDown() }
                    // Fires after the cancel signal has reached Mono.delay and its timer task was cancelled.
                    .doFinally { cancelled.countDown() }
            }, tasks)
            .subscribe()
        started.await()
        subscription.dispose()
        // Analogue of awaitTermination / cancelAndJoin: wait until every inner task has observed cancellation.
        cancelled.await()
    }

    @Benchmark
    fun coroutines() = runBlocking {
        val started = CountDownLatch(tasks)
        val parent = launch(Dispatchers.Default) {
            repeat(tasks) {
                launch {
                    started.countDown()
                    delay(CANCELLATION_WAIT.toMillis())
                }
            }
        }
        started.await()
        parent.cancelAndJoin()
    }

    private companion object {
        val CANCELLATION_WAIT: Duration = Duration.ofHours(1)
    }
}
