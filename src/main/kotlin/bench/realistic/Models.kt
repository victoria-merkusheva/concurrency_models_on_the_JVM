package bench.realistic

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.future.await
import kotlinx.coroutines.launch
import kotlinx.coroutines.reactive.awaitSingle
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import reactor.core.publisher.Mono
import reactor.core.scheduler.Schedulers
import reactor.netty.resources.ConnectionProvider
import io.netty.channel.ChannelOption
import java.io.IOException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.concurrent.Callable
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executor
import java.util.concurrent.Executors
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicLong
import reactor.netty.http.client.HttpClient as NettyHttpClient

/** Handles one request asynchronously and reports completion through [onDone]. */
interface ConcurrencyModel : AutoCloseable {
    fun handle(onDone: (Throwable?) -> Unit)
}

fun createModel(name: String, port: Int, workload: Workload): ConcurrencyModel = when (name) {
    "virtualThreads" -> VirtualThreadModel(port, workload, httpOnVirtualThreads = true)
    "virtualThreadsDefaultHttpExecutor" -> VirtualThreadModel(port, workload, httpOnVirtualThreads = false)
    "reactor" -> ReactorModel(port, workload)
    "coroutines" -> CoroutinesModel(port, workload, nettyHttp = false)
    "coroutinesNetty" -> CoroutinesModel(port, workload, nettyHttp = true)
    else -> error("Unknown model '$name'")
}

private val requestIds = AtomicLong()

private fun jdkHttpClient(executor: Executor? = null): HttpClient = HttpClient.newBuilder()
    .version(HttpClient.Version.HTTP_1_1)
    .connectTimeout(Duration.ofSeconds(Scenario.CLIENT_BACKSTOP_TIMEOUT_SECONDS))
    .apply { if (executor != null) executor(executor) }
    .build()

private fun jdkRequest(uri: URI): HttpRequest = HttpRequest.newBuilder(uri)
    .timeout(Duration.ofSeconds(Scenario.CLIENT_BACKSTOP_TIMEOUT_SECONDS))
    .GET()
    .build()

private fun HttpResponse<ByteArray>.bodyOrThrow(): ByteArray =
    if (statusCode() == 200) body() else throw IOException("HTTP ${statusCode()}")

/**
 * Spring MVC on virtual threads: one virtual thread per request, plain blocking
 * code, child virtual threads for the parallel calls.
 */
class VirtualThreadModel(port: Int, private val workload: Workload, httpOnVirtualThreads: Boolean) : ConcurrencyModel {
    private val executor = Executors.newVirtualThreadPerTaskExecutor()
    private val http = jdkHttpClient(if (httpOnVirtualThreads) executor else null)
    private val db = FakeDatabase()
    private val userRequest = jdkRequest(Scenario.userUri(port))
    private val offersRequest = jdkRequest(Scenario.offersUri(port))

    override fun handle(onDone: (Throwable?) -> Unit) {
        executor.execute {
            val error = try {
                val row = db.loadProfileRow(requestIds.incrementAndGet())
                val callsStarted = System.nanoTime()
                val user = executor.submit(Callable { get(userRequest) })
                val offers = executor.submit(Callable { get(offersRequest) })
                try {
                    renderProfile(awaitCall(user, callsStarted), awaitCall(offers, callsStarted), row, workload.renderRounds)
                } finally {
                    // On a failure or missed deadline, stop the other call, as Mono.zip and
                    // coroutineScope do, so no work outlives the request. The interrupt makes
                    // `send()` cancel its exchange. A no-op for completed futures.
                    user.cancel(true)
                    offers.cancel(true)
                }
                null
            } catch (e: ExecutionException) {
                e.cause ?: e
            } catch (e: Exception) {
                e
            }
            onDone(error)
        }
    }

    /** Waits for a call with the overall deadline, counted from when the call was issued. */
    private fun awaitCall(call: Future<ByteArray>, issuedAt: Long): ByteArray {
        val remaining = issuedAt + TimeUnit.SECONDS.toNanos(Scenario.HTTP_DEADLINE_SECONDS) - System.nanoTime()
        return try {
            call.get(remaining, TimeUnit.NANOSECONDS)
        } catch (e: TimeoutException) {
            throw HttpDeadlineExceeded()
        }
    }

    /**
     * Plain blocking `send()`, as Spring MVC code does. (Not `sendAsync().get()`: the
     * public `sendAsync` adds a hop through `ForkJoinPool.commonPool` that `send` skips.)
     */
    private fun get(request: HttpRequest): ByteArray =
        http.send(request, HttpResponse.BodyHandlers.ofByteArray()).bodyOrThrow()

    override fun close() {
        executor.shutdownNow()
    }
}

/**
 * Reactor Netty client (the engine behind WebClient) with a large, explicit connection
 * pool. Shared by `reactor` and `coroutinesNetty`, so that those two models differ only
 * in how they compose the request, not in HTTP stack or connection management.
 */
private class NettyHttp(port: Int) : AutoCloseable {
    private val connections = ConnectionProvider.builder("realistic")
        .maxConnections(Scenario.MAX_HTTP_CONNECTIONS)
        .pendingAcquireMaxCount(Scenario.NETTY_PENDING_ACQUIRE_MAX)
        .pendingAcquireTimeout(Duration.ofSeconds(Scenario.NETTY_PENDING_ACQUIRE_TIMEOUT_SECONDS))
        .build()
    private val client = NettyHttpClient.create(connections)
        .responseTimeout(Duration.ofSeconds(Scenario.CLIENT_BACKSTOP_TIMEOUT_SECONDS))
        .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, (Scenario.CLIENT_BACKSTOP_TIMEOUT_SECONDS * 1000).toInt())
    private val userUri = Scenario.userUri(port).toString()
    private val offersUri = Scenario.offersUri(port).toString()

    fun user(): Mono<ByteArray> = get(userUri)
    fun offers(): Mono<ByteArray> = get(offersUri)

    /** With the overall deadline: on expiry the subscription is cancelled, freeing the connection. */
    private fun get(uri: String): Mono<ByteArray> =
        client.get().uri(uri).responseSingle { response, body ->
            val status = response.status().code()
            if (status == 200) body.asByteArray() else Mono.error(IOException("HTTP $status"))
        }.timeout(
            Duration.ofSeconds(Scenario.HTTP_DEADLINE_SECONDS),
            Mono.defer { Mono.error(HttpDeadlineExceeded()) },
        )

    override fun close() {
        connections.dispose()
    }
}

/**
 * Spring WebFlux: Reactor Netty client (what WebClient uses), blocking JDBC moved
 * to a dedicated bounded-elastic scheduler of [Scenario.DB_THREADS] threads.
 * Rendering runs on whichever event-loop thread completes the zip, or, for a CPU-heavy
 * [Workload], on `Schedulers.parallel()` (one thread per core) to keep event loops free.
 */
class ReactorModel(port: Int, private val workload: Workload) : ConcurrencyModel {
    private val http = NettyHttp(port)
    private val db = FakeDatabase()
    private val dbScheduler = Schedulers.newBoundedElastic(Scenario.DB_THREADS, Int.MAX_VALUE, "db")

    override fun handle(onDone: (Throwable?) -> Unit) {
        Mono.fromCallable { db.loadProfileRow(requestIds.incrementAndGet()) }
            .subscribeOn(dbScheduler)
            .flatMap { row ->
                Mono.zip(http.user(), http.offers())
                    .let { if (workload.offloadReactorRender) it.publishOn(Schedulers.parallel()) else it }
                    .map { renderProfile(it.t1, it.t2, row, workload.renderRounds) }
            }
            .subscribe({ onDone(null) }, { onDone(it) })
    }

    override fun close() {
        dbScheduler.dispose()
        http.close()
    }
}

/**
 * Ktor / Spring suspend controllers: a coroutine per request on `Dispatchers.Default`,
 * blocking JDBC on a [Scenario.DB_THREADS]-thread view of `Dispatchers.IO`.
 *
 * HTTP goes either through the non-blocking JDK client (`sendAsync().await()`, as in
 * plain Kotlin services) or, with [nettyHttp], through the same Reactor Netty client and
 * pool as [ReactorModel] (`awaitSingle()`, as in Spring WebFlux with suspend controllers).
 */
class CoroutinesModel(port: Int, private val workload: Workload, nettyHttp: Boolean) : ConcurrencyModel {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val db = FakeDatabase()
    private val dbDispatcher = Dispatchers.IO.limitedParallelism(Scenario.DB_THREADS)
    private val netty = if (nettyHttp) NettyHttp(port) else null
    private val jdk = if (nettyHttp) null else jdkHttpClient()
    private val userRequest = jdkRequest(Scenario.userUri(port))
    private val offersRequest = jdkRequest(Scenario.offersUri(port))

    override fun handle(onDone: (Throwable?) -> Unit) {
        scope.launch {
            val result = runCatching {
                val row = withContext(dbDispatcher) { db.loadProfileRow(requestIds.incrementAndGet()) }
                coroutineScope {
                    val user = async { if (netty != null) netty.user().awaitSingle() else jdkGet(userRequest) }
                    val offers = async { if (netty != null) netty.offers().awaitSingle() else jdkGet(offersRequest) }
                    renderProfile(user.await(), offers.await(), row, workload.renderRounds)
                }
            }
            onDone(result.exceptionOrNull())
        }
    }

    /** With the overall deadline: on expiry `await()` is cancelled, which cancels the exchange. */
    private suspend fun jdkGet(request: HttpRequest): ByteArray =
        withTimeoutOrNull(Scenario.HTTP_DEADLINE_SECONDS * 1000) {
            jdk!!.sendAsync(request, HttpResponse.BodyHandlers.ofByteArray()).await()
        }?.bodyOrThrow() ?: throw HttpDeadlineExceeded()

    override fun close() {
        scope.cancel()
        netty?.close()
    }
}
