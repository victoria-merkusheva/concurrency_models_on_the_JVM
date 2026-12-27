package bench.realistic

import java.io.IOException
import java.net.URI
import java.security.MessageDigest
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

/**
 * One `GET /profile` request, handled the way a typical backend service does it:
 *
 * 1. load a row from the database (blocking JDBC call through a bounded connection pool);
 * 2. call two downstream HTTP services in parallel (real sockets, separate process);
 * 3. render the response (CPU work over both payloads).
 */
object Scenario {
    const val USER_DELAY_MS = 20
    const val USER_BYTES = 1_024
    const val OFFERS_DELAY_MS = 40
    const val OFFERS_BYTES = 8_192

    const val DB_POOL_SIZE = 50
    /**
     * Keep every simulated wait a multiple of 10 ms. On Windows, HotSpot raises the
     * timer resolution only for platform-thread sleeps that are not a multiple of 10 ms,
     * so `sleep(5)` takes ~5.5 ms on a platform thread but ~15.6 ms on a virtual thread.
     * With multiples of 10 both round up to the same 15.6 ms ticks.
     */
    const val DB_QUERY_MS = 10L
    const val DB_ACQUIRE_TIMEOUT_MS = 2_000L

    /**
     * Threads that Reactor and coroutines dedicate to blocking JDBC calls. The defaults
     * differ (`boundedElastic` = 10 x cores, `Dispatchers.IO` = 64), which would make the
     * two models queue in different places near overload. Both get one thread per
     * connection, as is usual in production, and an unbounded task queue.
     */
    const val DB_THREADS = DB_POOL_SIZE

    /** Downstream address. An explicit IPv4 literal for both server and clients. */
    const val DOWNSTREAM_HOST = "127.0.0.1"

    /**
     * Overall deadline per HTTP call, from issuing it to having the whole body, enforced
     * the same way for every client by the model code (see [HttpDeadlineExceeded]).
     * Built-in client timeouts measure different things (JDK `HttpRequest.timeout` runs
     * until the response headers; Reactor Netty `responseTimeout` is an idle time between
     * reads; pending-acquire and connect timeouts are separate), so they are only set to
     * [CLIENT_BACKSTOP_TIMEOUT_SECONDS] and should never fire first.
     */
    const val HTTP_DEADLINE_SECONDS = 10L
    const val CLIENT_BACKSTOP_TIMEOUT_SECONDS = HTTP_DEADLINE_SECONDS + 5

    /** Upper bound for client connection pools, so that none of them is the bottleneck. */
    const val MAX_HTTP_CONNECTIONS = 2_000

    /**
     * Requests allowed to wait for a free Reactor Netty connection. Deliberately unbounded
     * (-1): the JDK client has no connection limit, and the DB executors have unbounded
     * queues too, so no model sheds load in its HTTP layer. Under overload this queue can
     * grow without limit; set a positive value to make Netty reject instead.
     */
    const val NETTY_PENDING_ACQUIRE_MAX = -1

    /**
     * How long a request may wait in that queue. Reactor Netty's default is 45 s; it is a
     * backstop like the other client timeouts, since the overall deadline covers the wait.
     */
    const val NETTY_PENDING_ACQUIRE_TIMEOUT_SECONDS = CLIENT_BACKSTOP_TIMEOUT_SECONDS

    fun userUri(port: Int): URI = dataUri(port, USER_DELAY_MS, USER_BYTES)
    fun offersUri(port: Int): URI = dataUri(port, OFFERS_DELAY_MS, OFFERS_BYTES)

    private fun dataUri(port: Int, delayMs: Int, bytes: Int): URI =
        URI.create("http://$DOWNSTREAM_HOST:$port/data?delayMs=$delayMs&bytes=$bytes")
}

/**
 * Stand-in for HikariCP + a blocking JDBC driver: a fixed number of connections,
 * a bounded wait for a free one, and a query that blocks the calling thread.
 */
class FakeDatabase(
    poolSize: Int = Scenario.DB_POOL_SIZE,
    private val queryMs: Long = Scenario.DB_QUERY_MS,
    private val acquireTimeoutMs: Long = Scenario.DB_ACQUIRE_TIMEOUT_MS,
) {
    private val connections = Semaphore(poolSize, true)

    fun loadProfileRow(id: Long): Long {
        DbStats.enter()
        try {
            val requested = System.nanoTime()
            if (!connections.tryAcquire(acquireTimeoutMs, TimeUnit.MILLISECONDS)) {
                DbStats.recordAcquireTimeout(requested, System.nanoTime())
                throw TimeoutException("DB pool exhausted: no connection within $acquireTimeoutMs ms")
            }
            val acquired = System.nanoTime()
            try {
                Thread.sleep(queryMs)
                return id * 31
            } finally {
                connections.release()
                DbStats.recordQuery(requested, acquired, System.nanoTime())
            }
        } finally {
            DbStats.exit()
        }
    }
}

/**
 * Pool statistics for one measurement window (one level per JVM, so global is fine).
 *
 * Every event is attributed to the window `[start, end]` in which it *ended*, and hold
 * time is clipped to the window, so utilisation's numerator and denominator cover the
 * same interval. Wait times are not clipped: an event's whole wait counts, even if it
 * started before the window. That cannot happen in practice: the runner opens a measured
 * window only after the warmup drained *and* [activeCalls] is zero, so every counted wait
 * started inside it.
 *
 * Recording and closing the window share one lock, so an event is either fully counted
 * or not at all. A [ReentrantLock] rather than `synchronized`, so that on JDK 21 the
 * lock cannot pin a virtual thread's carrier; the critical sections are a few additions.
 */
object DbStats {
    private val lock = ReentrantLock()

    /** DB calls in progress, from entering [FakeDatabase.loadProfileRow] to leaving it. */
    private val active = AtomicInteger()
    fun enter() { active.incrementAndGet() }
    fun exit() { active.decrementAndGet() }
    fun activeCalls() = active.get()

    private var windowStart = Long.MAX_VALUE
    private var windowEnd = Long.MAX_VALUE

    private var queries = 0L
    private var waitNanos = 0L
    private var holdNanos = 0L
    private var holdInWindowNanos = 0L
    private var timeouts = 0L
    private var timeoutWaitNanos = 0L

    fun recordQuery(requested: Long, acquired: Long, released: Long) = lock.withLock {
        if (inWindow(released)) {
            queries++
            waitNanos += acquired - requested
            holdNanos += released - acquired
            holdInWindowNanos += released - maxOf(acquired, windowStart)
        }
    }

    fun recordAcquireTimeout(requested: Long, gaveUp: Long) = lock.withLock {
        if (inWindow(gaveUp)) {
            timeouts++
            timeoutWaitNanos += gaveUp - requested
        }
    }

    private fun inWindow(t: Long) = t >= windowStart && t <= windowEnd

    fun startWindow(start: Long) = lock.withLock {
        queries = 0; waitNanos = 0; holdNanos = 0; holdInWindowNanos = 0
        timeouts = 0; timeoutWaitNanos = 0
        windowStart = start
        windowEnd = Long.MAX_VALUE
    }

    /** Closes the window: events after [end] are no longer counted. */
    fun endWindow(end: Long): Snapshot = lock.withLock {
        windowEnd = end
        Snapshot(
            queries = queries,
            avgWaitMs = if (queries == 0L) 0.0 else waitNanos / queries / 1e6,
            avgHoldMs = if (queries == 0L) 0.0 else holdNanos / queries / 1e6,
            acquireTimeouts = timeouts,
            avgWaitAllMs = if (queries + timeouts == 0L) 0.0
            else (waitNanos + timeoutWaitNanos) / (queries + timeouts) / 1e6,
            utilPct = 100.0 * holdInWindowNanos / (Scenario.DB_POOL_SIZE.toDouble() * (end - windowStart)),
        )
    }

    class Snapshot(
        /** Queries that got a connection. */
        val queries: Long,
        /** Wait for a connection, queries that got one (whole wait, see [DbStats]). */
        val avgWaitMs: Double,
        val avgHoldMs: Double,
        /** Requests that gave up waiting for a connection. */
        val acquireTimeouts: Long,
        /** Wait for a connection over all attempts, timed-out ones included. */
        val avgWaitAllMs: Double,
        /** Share of the pool's connection-time in use during the window. */
        val utilPct: Double,
    )
}

/**
 * How much CPU work each request does after its I/O. Same request otherwise.
 *
 * - `io`: ~95 µs of rendering. Waits dominate; the benchmark compares how models
 *   handle concurrency and queueing around a DB pool and HTTP calls.
 * - `cpu`: ~5 ms of rendering (single thread, full turbo; slower when all cores are busy).
 *   CPU saturates long before the DB pool does (~3100 rps): on the reference laptop
 *   (i5-1235U, 2 P-cores + 8 E-cores) at roughly 1000 rps, so the default levels end
 *   in overload. Hybrid cores and thermal limits make this workload noisier than `io`;
 *   it compares how models schedule CPU-heavy work and what happens to latency when
 *   the cores are the bottleneck.
 *
 * In `cpu`, every model renders on a pool sized to the core count: virtual threads on
 * their carriers, coroutines on `Dispatchers.Default`, and Reactor on
 * `Schedulers.parallel()` ([offloadReactorRender]), because rendering 5 ms on a Netty
 * event loop would stall its I/O, which WebFlux guidance warns against.
 */
enum class Workload(
    val renderRounds: Int,
    val defaultRps: String,
    val offloadReactorRender: Boolean,
) {
    IO(renderRounds = 20, defaultRps = "500,1000,2000,3000,4000", offloadReactorRender = false),
    CPU(renderRounds = 1_000, defaultRps = "250,500,750,1000,1250", offloadReactorRender = true);

    val id get() = name.lowercase()

    companion object {
        fun of(id: String) = entries.firstOrNull { it.id == id }
            ?: error("Unknown workload '$id', expected one of ${entries.map { it.id }}")
    }
}

/** CPU part of the request (stands in for mapping + JSON serialization). */
fun renderProfile(user: ByteArray, offers: ByteArray, row: Long, rounds: Int): Int {
    val digest = MessageDigest.getInstance("SHA-256")
    repeat(rounds) {
        digest.update(user)
        digest.update(offers)
    }
    digest.update(row.toByte())
    return digest.digest()[0].toInt()
}

internal fun parseArgs(args: Array<String>): Map<String, String> =
    args.associate { it.substringBefore('=') to it.substringAfter('=') }

/** An HTTP call missed [Scenario.HTTP_DEADLINE_SECONDS]; the same type for every client. */
class HttpDeadlineExceeded :
    IOException("no complete response within ${Scenario.HTTP_DEADLINE_SECONDS} s")