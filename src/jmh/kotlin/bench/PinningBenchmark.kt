package bench

import org.openjdk.jmh.annotations.Benchmark
import org.openjdk.jmh.annotations.BenchmarkMode
import org.openjdk.jmh.annotations.Mode
import org.openjdk.jmh.annotations.OutputTimeUnit
import org.openjdk.jmh.annotations.Param
import org.openjdk.jmh.annotations.Scope
import org.openjdk.jmh.annotations.State
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
class PinningBenchmark {

    @Param("1000", "10000")
    var tasks = 0

    @Param("10")
    var delayMs = 0L

    @Benchmark
    fun virtualThreadsSleepInsideSynchronized() {
        Executors.newVirtualThreadPerTaskExecutor().use { executor ->
            repeat(tasks) {
                val lock = Any()
                executor.execute { synchronized(lock) { Thread.sleep(delayMs) } }
            }
        }
    }

    @Benchmark
    fun virtualThreadsSleepInsideReentrantLock() {
        Executors.newVirtualThreadPerTaskExecutor().use { executor ->
            repeat(tasks) {
                val lock = ReentrantLock()
                executor.execute { lock.withLock { Thread.sleep(delayMs) } }
            }
        }
    }
}
