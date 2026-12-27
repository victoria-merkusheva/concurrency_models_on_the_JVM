package bench.realistic

import java.io.BufferedInputStream
import java.io.BufferedOutputStream
import java.io.DataInputStream
import java.io.DataOutputStream
import java.io.EOFException
import com.sun.management.GarbageCollectionNotificationInfo
import java.lang.management.ManagementFactory
import java.lang.management.MemoryType
import java.lang.management.MemoryUsage
import java.net.InetAddress
import java.net.ServerSocket
import java.util.Locale
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import javax.management.NotificationEmitter
import javax.management.openmbean.CompositeData
import kotlin.system.exitProcess

/**
 * Frames between the load generator (`LoadGenerator.kt`) and the model host (this file)
 * over one persistent loopback socket. One connection for all requests, so the transport never
 * opens thousands of sockets under overload (Windows has ~16k ephemeral ports), and it
 * costs every model the same.
 *
 * Generator → host: a command byte, then `RUN` carries a `long` request id.
 * Host → generator: `RESULT` = id, ok flag, and for failures the error's simple class name
 * and message; `REPLY` = one `key=value;...` string answering a control command.
 */
internal object Wire {
    const val RUN: Int = 1
    const val STATUS: Int = 2
    const val START_WINDOW: Int = 3
    const val SEND_END: Int = 4
    const val END_WINDOW: Int = 5
    const val SHUTDOWN: Int = 6

    const val RESULT: Int = 11
    const val REPLY: Int = 12

    const val BUFFER_BYTES = 64 * 1024
    const val MAX_MESSAGE_CHARS = 300

    fun encode(values: Map<String, Any>) = values.entries.joinToString(";") { "${it.key}=${it.value}" }
    fun decode(text: String) = text.split(';').filter { it.isNotEmpty() }
        .associate { it.substringBefore('=') to it.substringAfter('=') }
}

private class Result(val id: Long, val error: Throwable?)
private class Reply(val text: String)

/**
 * Hosts one concurrency model in its own JVM, apart from the load generator, so that the
 * generator's heap, GC, JIT and threads never mix with the model's and the model's CPU
 * can be measured alone. (Both JVMs still share the machine's cores.)
 *
 * The request path is deliberately thin and the same for every model: a reader thread
 * calls [ConcurrencyModel.handle] for each `RUN` frame; the completion callback only
 * enqueues the result; one writer thread sends results back in batches.
 *
 * Args: `model=<name> workload=io|cpu port=<downstream port>`. Prints `READY <port>`
 * once listening, serves exactly one generator connection, exits on `SHUTDOWN` or when
 * the connection closes.
 */
fun main(args: Array<String>) {
    val opts = parseArgs(args)
    val workload = Workload.of(opts.getValue("workload"))
    val model = createModel(opts.getValue("model"), opts.getValue("port").toInt(), workload)

    val listener = ServerSocket(0, 1, InetAddress.getByName(Scenario.DOWNSTREAM_HOST))
    println("READY ${listener.localPort}")
    System.out.flush()
    val socket = listener.accept()
    listener.close()
    socket.tcpNoDelay = true
    val input = DataInputStream(BufferedInputStream(socket.getInputStream(), Wire.BUFFER_BYTES))
    val output = DataOutputStream(BufferedOutputStream(socket.getOutputStream(), Wire.BUFFER_BYTES))

    val outbox = LinkedBlockingQueue<Any>()
    val inFlight = AtomicInteger()
    startWriter(outbox, output)
    val window = HostWindow(inFlight)

    try {
        while (true) {
            when (input.readByte().toInt()) {
                Wire.RUN -> {
                    val id = input.readLong()
                    inFlight.incrementAndGet()
                    window.requests++
                    model.handle { error ->
                        inFlight.decrementAndGet()
                        outbox.put(Result(id, error))
                    }
                }
                Wire.STATUS -> outbox.put(Reply(Wire.encode(window.status())))
                Wire.START_WINDOW -> outbox.put(Reply(Wire.encode(window.start())))
                Wire.SEND_END -> outbox.put(Reply(Wire.encode(window.sendEnd())))
                Wire.END_WINDOW -> outbox.put(Reply(Wire.encode(window.end())))
                Wire.SHUTDOWN -> break
                else -> error("Unknown command")
            }
        }
    } catch (e: EOFException) {
        // Generator gone: nothing left to serve.
    }
    // No model.close(): work may still be in flight; exiting stops everything at once.
    exitProcess(0)
}

private fun startWriter(outbox: LinkedBlockingQueue<Any>, output: DataOutputStream) {
    val writer = Thread({
        fun write(item: Any) = when (item) {
            is Result -> {
                output.writeByte(Wire.RESULT)
                output.writeLong(item.id)
                output.writeBoolean(item.error == null)
                item.error?.let {
                    output.writeUTF(it.javaClass.simpleName)
                    output.writeUTF((it.message ?: "").take(Wire.MAX_MESSAGE_CHARS))
                }
            }
            is Reply -> {
                output.writeByte(Wire.REPLY)
                output.writeUTF(item.text)
            }
            else -> error("Unknown outbox item")
        }
        try {
            while (true) {
                write(outbox.take())
                while (true) write(outbox.poll() ?: break)
                output.flush()
            }
        } catch (e: Exception) {
            exitProcess(0) // connection closed
        }
    }, "host-writer")
    writer.isDaemon = true
    writer.start()
}

/**
 * The host's side of one measurement window: model process CPU, GC, threads, memory, DB pool.
 *
 * Memory:
 * - `allocMbPerSec`, `allocKbPerRequest`: bytes allocated on the heap by all threads
 *   (virtual threads included, via their carriers) during the window, per second and per
 *   request received. The realistic counterpart of JMH's `gc.alloc.rate.norm`.
 * - `heapAfterGcMaxMb`: the largest heap occupancy right after a GC in the window, i.e.
 *   what survived collection, such as requests waiting in a queue. Empty if no GC ran.
 * - `heapPeakMb`: the largest heap occupancy right before a GC (or at the window's end).
 *   Mostly set by how far G1 lets the young generation grow, so it says little about
 *   what a model needs; use `heapAfterGcMaxMb` for that.
 * Both heap values come from GC notifications (exact per collection, no sampling thread).
 */
private class HostWindow(private val inFlight: AtomicInteger) {
    private val os = ManagementFactory.getOperatingSystemMXBean() as com.sun.management.OperatingSystemMXBean
    private val threads = ManagementFactory.getThreadMXBean() as com.sun.management.ThreadMXBean
    private val gcs = ManagementFactory.getGarbageCollectorMXBeans()
    private val memory = ManagementFactory.getMemoryMXBean()
    private val heapPools = ManagementFactory.getMemoryPoolMXBeans()
        .filter { it.type == MemoryType.HEAP }.map { it.name }.toSet()
    private val cores = Runtime.getRuntime().availableProcessors()

    private var start = 0L
    private var cpuStart = 0L
    private var gcCountStart = 0L
    private var gcMsStart = 0L
    private var allocStart = 0L
    private var sendNanos = 0L
    private var sendCpu = 0L
    /** `RUN` frames received in the window. Touched only on the reader thread. */
    var requests = 0L

    @Volatile private var open = false
    private val heapPeak = AtomicLong()
    private val heapAfterGcMax = AtomicLong(-1)

    init {
        for (gc in gcs) {
            (gc as? NotificationEmitter)?.addNotificationListener({ notification, _ ->
                if (open && notification.type == GarbageCollectionNotificationInfo.GARBAGE_COLLECTION_NOTIFICATION) {
                    val info = GarbageCollectionNotificationInfo.from(notification.userData as CompositeData)
                    // G1's concurrent cycle reports no stop-the-world collection; skip it.
                    if (!info.gcName.contains("Concurrent")) {
                        heapPeak.accumulateAndGet(heapUsed(info.gcInfo.memoryUsageBeforeGc), ::maxOf)
                        heapAfterGcMax.accumulateAndGet(heapUsed(info.gcInfo.memoryUsageAfterGc), ::maxOf)
                    }
                }
            }, null, null)
        }
    }

    private fun heapUsed(usage: Map<String, MemoryUsage>) =
        usage.filterKeys { it in heapPools }.values.sumOf { it.used }

    fun status() = mapOf("inFlight" to inFlight.get(), "dbActive" to DbStats.activeCalls())

    fun start(): Map<String, Any> {
        val status = status()
        threads.resetPeakThreadCount()
        gcCountStart = gcs.sumOf { it.collectionCount }
        gcMsStart = gcs.sumOf { it.collectionTime }
        heapPeak.set(memory.heapMemoryUsage.used)
        heapAfterGcMax.set(-1)
        requests = 0
        allocStart = threads.totalThreadAllocatedBytes
        cpuStart = os.processCpuTime
        start = System.nanoTime()
        open = true
        DbStats.startWindow(start)
        return status
    }

    /** All `RUN` frames before this one have been read, so the sending window is over. */
    fun sendEnd(): Map<String, Any> {
        sendNanos = System.nanoTime() - start
        sendCpu = os.processCpuTime - cpuStart
        return emptyMap()
    }

    fun end(): Map<String, Any> {
        val end = System.nanoTime()
        val db = DbStats.endWindow(end)
        val cpu = os.processCpuTime - cpuStart
        val allocated = threads.totalThreadAllocatedBytes - allocStart
        open = false
        heapPeak.accumulateAndGet(memory.heapMemoryUsage.used, ::maxOf)
        val seconds = (end - start) / 1e9
        return status() + mapOf(
            "cpuPct" to f(100.0 * cpu / ((end - start).toDouble() * cores), 1),
            "sendCpuPct" to f(100.0 * sendCpu / (sendNanos.toDouble() * cores), 1),
            "gcCount" to gcs.sumOf { it.collectionCount } - gcCountStart,
            "gcMs" to gcs.sumOf { it.collectionTime } - gcMsStart,
            "peakPlatformThreads" to threads.peakThreadCount,
            "dbQueries" to db.queries,
            "dbAvgWaitMs" to f(db.avgWaitMs, 2),
            "dbAvgHoldMs" to f(db.avgHoldMs, 2),
            "dbAcquireTimeouts" to db.acquireTimeouts,
            "dbAvgWaitAllMs" to f(db.avgWaitAllMs, 2),
            "dbUtilPct" to f(db.utilPct, 1),
            "allocMbPerSec" to f(allocated / 1e6 / seconds, 1),
            "allocKbPerRequest" to if (requests == 0L) "" else f(allocated / 1e3 / requests, 1),
            "heapPeakMb" to f(heapPeak.get() / 1e6, 0),
            "heapAfterGcMaxMb" to heapAfterGcMax.get().let { if (it < 0) "" else f(it / 1e6, 0) },
        )
    }

    private fun f(value: Double, decimals: Int) = "%.${decimals}f".format(Locale.ROOT, value)
}
