package bench.realistic

import java.io.BufferedInputStream
import java.io.BufferedOutputStream
import java.io.DataInputStream
import java.io.DataOutputStream
import java.io.IOException
import java.io.File
import java.lang.management.ManagementFactory
import java.net.Socket
import java.util.Locale
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import kotlin.math.ceil
import kotlin.system.exitProcess

/**
 * Column groups:
 * - `ok*` latencies: successful requests only. `err*` latencies: failed requests only.
 * - `cpuPct`: model host process over the measured interval (sending + drain).
 *   `sendCpuPct`: model host process over the sending window only.
 *   `genCpuPct`: generator process over the sending window only.
 * - `gcCount`, `gcMs`, `peakPlatformThreads`: model host process.
 * - `db*`: model host; events that ended inside the measured interval, hold time clipped to it.
 * - `genGcCount`, `genGcMs`: generator process, over the measured interval. Its safepoint
 *   pauses (GC included) are logged per level by `Realistic.kt`.
 * - `alloc*`, `heap*`: model host memory, over the measured interval (see `HostWindow` in
 *   `ModelHost.kt`). `heapAfterGcMaxMb` is the one that reflects retained memory.
 */
const val CSV_HEADER = "workload,model,targetRps,valid,invalidReason," +
    "scheduled,completedOk,errors,unfinished,sendSeconds,measuredSeconds,achievedRps," +
    "okP50Ms,okP90Ms,okP99Ms,okP999Ms,okMaxMs,errP50Ms,errP99Ms,errMaxMs,errorTypes," +
    "maxInFlight,cpuPct,sendCpuPct,genCpuPct,genLagP99Ms,genLagMaxMs," +
    "gcCount,gcMs,peakPlatformThreads," +
    "dbQueries,dbAvgWaitMs,dbAvgHoldMs,dbAcquireTimeouts,dbAvgWaitAllMs,dbUtilPct," +
    "genGcCount,genGcMs," +
    "allocMbPerSec,allocKbPerRequest,heapPeakMb,heapAfterGcMaxMb"

/** Host columns, in CSV order, as named in the host's `END_WINDOW` reply. */
private val HOST_COLUMNS = listOf(
    "gcCount", "gcMs", "peakPlatformThreads",
    "dbQueries", "dbAvgWaitMs", "dbAvgHoldMs", "dbAcquireTimeouts", "dbAvgWaitAllMs", "dbUtilPct",
)

/** Host memory columns, appended after the generator GC columns. */
private val HOST_MEMORY_COLUMNS = listOf("allocMbPerSec", "allocKbPerRequest", "heapPeakMb", "heapAfterGcMaxMb")

private const val DEFAULT_DRAIN_SECONDS = 30L
private const val CONTROL_TIMEOUT_SECONDS = 120L

/**
 * Open-model load generator for one concurrency model at one rate. Runs in its own JVM
 * and sends requests to the model, hosted in another JVM (`ModelHost.kt`), over one
 * loopback socket (see [Wire]).
 *
 * Requests are started on a fixed schedule (`rps`), regardless of how many are still in
 * flight, as real clients do. Latency is measured here, from the *scheduled* start time to
 * the moment the result arrives, so a slow generator, the transport or a backed-up model
 * is never hidden (no coordinated omission).
 *
 * A phase whose backlog does not drain within `drain` seconds (default 30) leaves work
 * running that would distort what follows. If that happens in the warmup, the measured
 * phase is skipped; if it happens in the measured phase, its row is marked invalid.
 * Before measuring, the host must also report no request and no DB call in progress.
 * Either way both JVMs exit right after, which stops any leftover work.
 *
 * Args: `model= workload= rps= warmup= duration= hostPort= out=`, optional `drain=`.
 */
fun main(args: Array<String>) {
    val opts = parseArgs(args)
    val modelName = opts.getValue("model")
    val workload = Workload.of(opts.getValue("workload"))
    val rps = opts.getValue("rps").trim().toInt()
    val warmupSeconds = opts.getValue("warmup").toInt()
    val durationSeconds = opts.getValue("duration").toInt()
    val drainNanos = (opts["drain"]?.toLong() ?: DEFAULT_DRAIN_SECONDS) * 1_000_000_000L
    val out = File(opts.getValue("out"))
    val host = HostConnection(opts.getValue("hostPort").toInt())

    val warmup = runPhase(host, phase = 1, rps, warmupSeconds, drainNanos)
    val status = host.control(Wire.STATUS)
    val hostBusy = status.getValue("inFlight").toInt() + status.getValue("dbActive").toInt()
    val row = if (!warmup.drained) {
        println("%-15s %5d rps -> INVALID: warmup backlog did not drain in time (%d still in flight)"
            .format(Locale.ROOT, modelName, rps, warmup.unfinished))
        "%s,%d,false,warmupDrainTimeout".format(Locale.ROOT, modelName, rps)
    } else if (hostBusy != 0) {
        println("%-15s %5d rps -> INVALID: host still busy after the warmup drained (%s)"
            .format(Locale.ROOT, modelName, rps, status))
        "%s,%d,false,hostBusyAfterWarmup".format(Locale.ROOT, modelName, rps)
    } else {
        val result = runPhase(host, phase = 2, rps, durationSeconds, drainNanos)
        println(
            "%-15s %5d rps -> %s".format(Locale.ROOT, modelName, rps, result.summary()) +
                (result.firstError?.let { "  first error: $it" } ?: "")
        )
        result.toCsv(modelName, rps)
    }
    out.appendText("${workload.id},$row\n")
    host.shutdown()
    exitProcess(0)
}

/** The generator's end of the [Wire] connection. */
private class HostConnection(port: Int) {
    private val socket = Socket(Scenario.DOWNSTREAM_HOST, port).apply { tcpNoDelay = true }
    private val output = DataOutputStream(BufferedOutputStream(socket.getOutputStream(), Wire.BUFFER_BYTES))
    private val replies = LinkedBlockingQueue<Map<String, String>>()
    @Volatile private var shuttingDown = false

    /** Called on the reader thread for every result: request id, then error class and message or nulls. */
    @Volatile var onResult: (id: Long, errorType: String?, message: String?) -> Unit = { _, _, _ -> }

    init {
        val input = DataInputStream(BufferedInputStream(socket.getInputStream(), Wire.BUFFER_BYTES))
        val reader = Thread({
            try {
                while (true) {
                    when (input.readByte().toInt()) {
                        Wire.RESULT -> {
                            val id = input.readLong()
                            if (input.readBoolean()) onResult(id, null, null)
                            else onResult(id, input.readUTF(), input.readUTF())
                        }
                        Wire.REPLY -> replies.put(Wire.decode(input.readUTF()))
                        else -> error("Unknown frame")
                    }
                }
            } catch (e: IOException) {
                // Expected after SHUTDOWN (the host exits, which may reset the socket).
                // Anything else means the host died mid-run: fail loudly, never hang.
                if (!shuttingDown) {
                    System.err.println("Model host connection lost: $e")
                    exitProcess(1)
                }
            }
        }, "generator-reader")
        reader.isDaemon = true
        reader.start()
    }

    /** Called only from the generator thread, so writes need no lock. */
    fun run(id: Long) {
        output.writeByte(Wire.RUN)
        output.writeLong(id)
        output.flush()
    }

    fun control(command: Int): Map<String, String> {
        output.writeByte(command)
        output.flush()
        return replies.poll(CONTROL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
            ?: error("Model host did not answer control command $command")
    }

    fun shutdown() {
        shuttingDown = true
        output.writeByte(Wire.SHUTDOWN)
        output.flush()
    }
}

private class PhaseResult(
    val okLatenciesNanos: LongArray,
    val errLatenciesNanos: LongArray,
    val scheduled: Int,
    val errors: Int,
    val unfinished: Int,
    /**
     * Backlog reached zero within the drain deadline, and the host then reported no
     * request and no DB call in progress.
     */
    val drained: Boolean,
    val maxInFlight: Int,
    val sendSeconds: Double,
    val measuredSeconds: Double,
    val genCpuPct: Double,
    val genGcCount: Long,
    val genGcMs: Long,
    val genLagP99Ms: Double,
    val genLagMaxMs: Double,
    val firstError: String?,
    val errorTypes: Map<String, Int>,
    /** The host's `END_WINDOW` reply: its CPU, GC, threads and DB statistics. */
    val host: Map<String, String>,
) {
    val completedOk get() = okLatenciesNanos.size
    val valid get() = drained

    /** e.g. `TimeoutException=120;ConnectException=7` */
    val errorTypesText get() = errorTypes.entries.joinToString(";") { "${it.key}=${it.value}" }

    /**
     * Successful completions per second of [measuredSeconds]: the sending window plus
     * however long the backlog took to drain. `scheduled = completedOk + errors + unfinished`;
     * errors and unfinished requests never count as throughput. If the model keeps up,
     * this equals the target rate; if it builds a backlog, the drain time lowers it.
     */
    val achievedRps get() = completedOk / measuredSeconds

    fun okMs(p: Double) = percentileMs(okLatenciesNanos, p)
    fun errMs(p: Double) = percentileMs(errLatenciesNanos, p)
    private fun h(key: String) = host.getValue(key)

    fun summary() = (
        "%s ok %.0f/s  ok p50 %.1f  p99 %.1f  p99.9 %.1f  max %.1f ms  " +
            "errors %d (p50 %.1f  max %.1f ms)  unfinished %d  " +
            "host cpu %s%% (send %s%%)  gen cpu %.0f%%  threads %s  " +
            "db wait %s (all %s) hold %s util %s%% timeouts %s  gen lag p99 %.2f max %.1f ms  gen gc %d (%d ms)  alloc %s KB/req  heap after GC max %s MB"
        ).format(
            Locale.ROOT, if (valid) "" else "INVALID (drain timed out)",
            achievedRps, okMs(0.5), okMs(0.99), okMs(0.999), okMs(1.0),
            errors, errMs(0.5), errMs(1.0), unfinished,
            h("cpuPct"), h("sendCpuPct"), genCpuPct, h("peakPlatformThreads"),
            h("dbAvgWaitMs"), h("dbAvgWaitAllMs"), h("dbAvgHoldMs"), h("dbUtilPct"), h("dbAcquireTimeouts"),
            genLagP99Ms, genLagMaxMs, genGcCount, genGcMs, h("allocKbPerRequest"), h("heapAfterGcMaxMb"),
        ).trimStart() + if (errorTypes.isEmpty()) "" else "  [$errorTypesText]"

    fun toCsv(model: String, rps: Int) = (listOf(
        model, rps, valid, if (valid) "" else "drainTimeout",
        scheduled, completedOk, errors, unfinished, f(sendSeconds), f(measuredSeconds), f(achievedRps, 1),
        f(okMs(0.5)), f(okMs(0.9)), f(okMs(0.99)), f(okMs(0.999)), f(okMs(1.0)),
        f(errMs(0.5)), f(errMs(0.99)), f(errMs(1.0)), errorTypesText,
        maxInFlight, h("cpuPct"), h("sendCpuPct"), f(genCpuPct, 1), f(genLagP99Ms, 3), f(genLagMaxMs),
    ) + HOST_COLUMNS.map(::h) + listOf(genGcCount, genGcMs) + HOST_MEMORY_COLUMNS.map(::h)).joinToString(",")
}

private fun f(value: Double, decimals: Int = 2) = "%.${decimals}f".format(Locale.ROOT, value)

/** Nearest-rank percentile; empty → NaN. [sorted] must be sorted ascending. */
private fun percentileMs(sorted: LongArray, p: Double): Double {
    if (sorted.isEmpty()) return Double.NaN
    val index = (ceil(p * sorted.size).toInt() - 1).coerceIn(0, sorted.lastIndex)
    return sorted[index] / 1e6
}

private fun runPhase(host: HostConnection, phase: Int, rps: Int, seconds: Int, drainNanos: Long): PhaseResult {
    val total = rps * seconds
    val okLatencies = LongArray(total)
    val errLatencies = LongArray(total)
    val genLags = LongArray(total)
    val okCount = AtomicInteger()
    val errCount = AtomicInteger()
    val inFlight = AtomicInteger()
    val maxInFlight = AtomicInteger()
    val firstError = AtomicReference<String>()
    val errorTypes = ConcurrentHashMap<String, AtomicInteger>()

    val os = ManagementFactory.getOperatingSystemMXBean() as com.sun.management.OperatingSystemMXBean
    val cores = Runtime.getRuntime().availableProcessors()
    val gcs = ManagementFactory.getGarbageCollectorMXBeans()
    val intervalNanos = 1_000_000_000.0 / rps

    host.control(Wire.START_WINDOW)
    val genGcCountStart = gcs.sumOf { it.collectionCount }
    val genGcMsStart = gcs.sumOf { it.collectionTime }
    val genCpuStart = os.processCpuTime
    val start = System.nanoTime()
    // Request ids carry the phase in the high half, so a late result from an earlier
    // phase can never be counted in this one.
    host.onResult = { id, errorType, message ->
        if ((id ushr 32).toInt() == phase) {
            val scheduled = start + ((id and 0xFFFF_FFFFL) * intervalNanos).toLong()
            val latency = System.nanoTime() - scheduled
            if (errorType == null) {
                okLatencies[okCount.getAndIncrement()] = latency
            } else {
                errLatencies[errCount.getAndIncrement()] = latency
                errorTypes.computeIfAbsent(errorType) { AtomicInteger() }.incrementAndGet()
                firstError.compareAndSet(null, "$errorType: $message")
            }
            inFlight.decrementAndGet()
        }
    }
    val phaseBits = phase.toLong() shl 32
    for (i in 0 until total) {
        val scheduled = start + (i * intervalNanos).toLong()
        // Busy-wait: Windows sleep/park resolution is ~15.6 ms, far too coarse for pacing.
        // This keeps one core busy; its CPU is reported separately as genCpuPct.
        while (System.nanoTime() < scheduled) Thread.onSpinWait()
        // How late this request is sent. Latency already counts it (it is measured
        // from `scheduled`), this shows how much is the generator's fault.
        genLags[i] = System.nanoTime() - scheduled

        val now = inFlight.incrementAndGet()
        maxInFlight.accumulateAndGet(now) { a, b -> maxOf(a, b) }
        host.run(phaseBits or i.toLong())
    }
    val sendEnd = System.nanoTime()
    val genCpu = os.processCpuTime - genCpuStart
    host.control(Wire.SEND_END)

    // `drained` is decided here and only here: a request finishing after the deadline
    // must not turn a timed-out phase back into a valid one.
    val deadline = sendEnd + drainNanos
    var drained: Boolean
    while (true) {
        if (inFlight.get() == 0) { drained = true; break }
        if (System.nanoTime() >= deadline) { drained = false; break }
        Thread.sleep(10)
    }
    val end = System.nanoTime()
    val hostEnd = host.control(Wire.END_WINDOW)
    // Read each counter once, so every derived number uses the same values.
    val unfinished = inFlight.get()
    val ok = okCount.get()
    val err = errCount.get()

    val sendNanos = (sendEnd - start).toDouble()
    return PhaseResult(
        okLatenciesNanos = okLatencies.copyOf(ok).also { it.sort() },
        errLatenciesNanos = errLatencies.copyOf(err).also { it.sort() },
        scheduled = total,
        errors = err,
        unfinished = unfinished,
        // The same idle check as before measuring: no request and no DB call left on the host.
        drained = drained && hostEnd.getValue("inFlight") == "0" && hostEnd.getValue("dbActive") == "0",
        maxInFlight = maxInFlight.get(),
        sendSeconds = sendNanos / 1e9,
        measuredSeconds = (end - start) / 1e9,
        genCpuPct = 100.0 * genCpu / (sendNanos * cores),
        genGcCount = gcs.sumOf { it.collectionCount } - genGcCountStart,
        genGcMs = gcs.sumOf { it.collectionTime } - genGcMsStart,
        genLagP99Ms = percentileMs(genLags.also { it.sort() }, 0.99),
        genLagMaxMs = percentileMs(genLags, 1.0),
        firstError = firstError.get(),
        errorTypes = errorTypes.mapValues { it.value.get() }.toSortedMap(),
        host = hostEnd,
    )
}
