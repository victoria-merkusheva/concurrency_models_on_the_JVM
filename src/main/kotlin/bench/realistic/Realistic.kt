package bench.realistic

import java.io.File
import java.util.concurrent.TimeUnit

private const val BETWEEN_RUNS_PAUSE_MS = 2_000L
private const val HOST_EXIT_TIMEOUT_SECONDS = 10L

/**
 * Before each level, wait until at most this many TCP connections are in TIME_WAIT.
 * Under overload the JDK HTTP client (no connection limit) can open thousands of
 * downstream connections; closed ones hold their ephemeral port for TIME_WAIT
 * (120 s by default on Windows, out of 16,384 ports), so back-to-back levels could run
 * out of ports and fail with `ConnectException`, counted as model errors.
 */
private const val DEFAULT_MAX_TIME_WAIT = 1_000
private const val TIME_WAIT_POLL_MS = 5_000L
/** Longer than any default TIME_WAIT (Windows allows up to 240 s), so a stuck count only delays. */
private const val TIME_WAIT_MAX_WAIT_MS = 300_000L

/**
 * Blocks until the machine has at most [max] sockets in TIME_WAIT, counted with `netstat`
 * (Windows, macOS) or `ss` (Linux). State names are not localized, so this works on any
 * system language. If neither tool works, it warns and does not wait.
 */
private fun waitForTimeWait(max: Int) {
    val started = System.nanoTime()
    var count = countTimeWait() ?: run {
        println("  (cannot count TIME_WAIT sockets; not waiting for ports to free up)")
        return
    }
    if (count <= max) return
    print("  waiting for TIME_WAIT sockets: $count > $max ")
    val deadline = started + TIME_WAIT_MAX_WAIT_MS * 1_000_000
    while (count > max && System.nanoTime() < deadline) {
        Thread.sleep(TIME_WAIT_POLL_MS)
        count = countTimeWait() ?: break
        print(".")
    }
    val waited = (System.nanoTime() - started) / 1_000_000_000
    println(if (count <= max) " $count after $waited s" else " still $count after $waited s, continuing anyway")
}

private fun countTimeWait(): Int? {
    val windows = System.getProperty("os.name").startsWith("Windows")
    val commands = if (windows) listOf(listOf("netstat", "-an")) else listOf(listOf("ss", "-tan"), listOf("netstat", "-an"))
    for (command in commands) {
        try {
            val process = ProcessBuilder(command).redirectErrorStream(true).start()
            val count = process.inputReader().useLines { lines ->
                lines.count { it.contains("TIME_WAIT") || it.contains("TIME-WAIT") }
            }
            if (process.waitFor() == 0) return count
        } catch (e: java.io.IOException) {
            // Tool not installed; try the next one.
        }
    }
    return null
}

/**
 * Starts the downstream JVM, then for every concurrency model *and* rate level two fresh
 * JVMs: the model host (`ModelHost.kt`) and the load generator (`LoadGenerator.kt`).
 * JIT, heap, thread pools and requests still in flight never carry over from one level
 * to the next, and the generator never shares a JVM with the model it measures.
 * Each pair warms up on its own before measuring.
 *
 * Args: `out=<csv> models=virtualThreads,reactor,coroutines warmup=10 duration=60`, optional
 * `workload=io|cpu` (default `io`), `rps=500,1000` (default: the workload's levels),
 * `drain=30`, `maxTimeWait=1000` (see [DEFAULT_MAX_TIME_WAIT]), `runnerJvmArgs=...` (extra JVM
 * args for the model host, e.g. JFR).
 */
fun main(args: Array<String>) {
    val opts = parseArgs(args)
    val out = File(opts.getValue("out"))
    val models = opts.getValue("models").split(',').map { it.trim() }
    val workload = Workload.of(opts["workload"] ?: Workload.IO.id)
    val levels = (opts["rps"] ?: workload.defaultRps).split(',').map { it.trim().toInt() }
    val hostJvmArgs = opts["runnerJvmArgs"].orEmpty().split(" ").filter { it.isNotBlank() }
    val maxTimeWait = opts["maxTimeWait"]?.toInt() ?: DEFAULT_MAX_TIME_WAIT
    out.parentFile.mkdirs()
    out.writeText(CSV_HEADER + "\n")

    val downstream = startJava(
        mainClass = "bench.realistic.DownstreamServerKt",
        jvmArgs = listOf("-Xms1g", "-Xmx1g", "-Dsun.net.httpserver.maxIdleConnections=10000"),
        inheritOutput = false,
    )
    try {
        val downstreamPort = readReadyPort(downstream, "Downstream server")
        println("Downstream listening on ${Scenario.DOWNSTREAM_HOST}:$downstreamPort")

        for (model in models) {
            println("=== $model (${workload.id} workload)")
            for (rps in levels) {
                waitForTimeWait(maxTimeWait)
                runLevel(model, workload, rps, downstreamPort, hostJvmArgs, opts, out)
                // Let the downstream finish replies to a host that exited with work in flight.
                Thread.sleep(BETWEEN_RUNS_PAUSE_MS)
            }
        }
    } finally {
        downstream.outputStream.close()
        if (!downstream.waitFor(5, TimeUnit.SECONDS)) downstream.destroyForcibly()
    }
    println("Results: ${out.path}")
}

private fun runLevel(
    model: String,
    workload: Workload,
    rps: Int,
    downstreamPort: Int,
    hostJvmArgs: List<String>,
    opts: Map<String, String>,
    out: File,
) {
    val host = startJava(
        mainClass = "bench.realistic.ModelHostKt",
        jvmArgs = listOf("-Xms2g", "-Xmx2g") + hostJvmArgs,
        args = listOf("model=$model", "workload=${workload.id}", "port=$downstreamPort"),
        inheritOutput = false,
    )
    try {
        val hostPort = readReadyPort(host, "Model host")
        // Generator safepoint pauses (GC included), one log per level, next to the CSV, so
        // that generator lag spikes can be told apart from outside interference. The
        // generator runs in the log folder and logs to a relative name: an absolute Windows
        // path ("C:\...") would clash with -Xlog's ':' separators.
        val logDir = File(out.absoluteFile.parentFile, out.nameWithoutExtension + "-generator-safepoints")
        logDir.mkdirs()
        val generator = startJava(
            mainClass = "bench.realistic.LoadGeneratorKt",
            jvmArgs = listOf("-Xms1g", "-Xmx1g", "-Xlog:safepoint:file=$model-$rps.log:uptime,level,tags"),
            args = listOf(
                "model=$model", "workload=${workload.id}", "rps=$rps", "hostPort=$hostPort",
                "out=${out.absolutePath}",
                "warmup=${opts.getValue("warmup")}",
                "duration=${opts.getValue("duration")}",
            ) + listOfNotNull(opts["drain"]?.let { "drain=$it" }),
            inheritOutput = true,
            workingDir = logDir,
        )
        check(generator.waitFor() == 0) { "$model @ $rps rps: generator failed with exit code ${generator.exitValue()}" }
        check(host.waitFor(HOST_EXIT_TIMEOUT_SECONDS, TimeUnit.SECONDS)) { "$model @ $rps rps: model host did not exit" }
    } finally {
        if (host.isAlive) host.destroyForcibly().waitFor()
    }
}

/**
 * Reads the child's `READY <port>` line, then keeps consuming its stdout on a daemon
 * thread, forwarding any further lines with a `[name]` prefix, so the pipe can never fill
 * up and block the child.
 */
private fun readReadyPort(process: Process, name: String): Int {
    val reader = process.inputReader()
    val ready = reader.readLine() ?: error("$name exited before it was ready")
    val pump = Thread({
        try {
            reader.forEachLine { println("[$name] $it") }
        } catch (e: java.io.IOException) {
            // Child exited.
        }
    }, "stdout-$name")
    pump.isDaemon = true
    pump.start()
    return ready.removePrefix("READY ").trim().toInt()
}

private fun startJava(
    mainClass: String,
    jvmArgs: List<String>,
    args: List<String> = emptyList(),
    inheritOutput: Boolean,
    workingDir: File? = null,
): Process {
    val java = ProcessHandle.current().info().command().orElseThrow()
    val command = listOf(java) + jvmArgs +
        listOf("-cp", System.getProperty("java.class.path"), mainClass) + args
    val builder = ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.INHERIT)
    if (inheritOutput) builder.redirectOutput(ProcessBuilder.Redirect.INHERIT)
    if (workingDir != null) builder.directory(workingDir)
    return builder.start()
}
