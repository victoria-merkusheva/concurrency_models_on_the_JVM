package bench

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import java.io.File
import java.lang.management.ManagementFactory
import java.time.Duration
import java.util.Locale
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

private val PARKED: Duration = Duration.ofHours(1)
private const val MB = 1024.0 * 1024.0

private fun interface Model {
    fun park(tasks: Int, started: CountDownLatch): AutoCloseable
}

private val models = linkedMapOf(
    "virtualThreads" to Model { tasks, started ->
        val executor = Executors.newVirtualThreadPerTaskExecutor()
        repeat(tasks) {
            executor.submit(Runnable {
                started.countDown()
                Thread.sleep(PARKED)
            })
        }
        AutoCloseable {
            executor.shutdownNow()
            executor.awaitTermination(1, TimeUnit.MINUTES)
        }
    },
    "reactor" to Model { tasks, started ->
        val subscription = Flux.range(0, tasks)
            .flatMap({
                Mono.delay(PARKED).doOnSubscribe { started.countDown() }
            }, tasks)
            .subscribe()
        AutoCloseable { subscription.dispose() }
    },
    "coroutines" to Model { tasks, started ->
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        repeat(tasks) {
            scope.launch {
                started.countDown()
                delay(PARKED.toMillis())
            }
        }
        AutoCloseable { runBlocking { scope.coroutineContext.job.cancelAndJoin() } }
    },
)

private fun usedHeapAfterGc(): Long {
    repeat(3) {
        System.gc()
        Thread.sleep(200)
    }
    val runtime = Runtime.getRuntime()
    return runtime.totalMemory() - runtime.freeMemory()
}

private fun measure(name: String, model: Model, tasks: Int): String {
    val threads = ManagementFactory.getThreadMXBean()
    val baseline = usedHeapAfterGc()
    val started = CountDownLatch(tasks)
    val startNanos = System.nanoTime()
    val handle = model.park(tasks, started)
    started.await()
    val startMs = (System.nanoTime() - startNanos) / 1_000_000
    val retained = usedHeapAfterGc() - baseline
    val platformThreads = threads.threadCount
    handle.close()
    return "%s,%d,%.1f,%d,%d,%d".format(
        Locale.ROOT,
        name, tasks, retained / MB, retained / tasks, startMs, platformThreads
    )
}

fun main(args: Array<String>) {
    val tasks = args.getOrNull(0)?.toInt() ?: 1_000_000
    val output = args.getOrNull(1)?.let(::File)
    val header = "model,tasks,retainedMb,bytesPerTask,startMs,platformThreads"

    models.forEach { (name, model) -> measure(name, model, tasks / 10) }
    val rows = models.map { (name, model) -> measure(name, model, tasks) }

    println(header)
    rows.forEach(::println)
    output?.run {
        parentFile.mkdirs()
        writeText((listOf(header) + rows).joinToString("\n", postfix = "\n"))
    }
}
