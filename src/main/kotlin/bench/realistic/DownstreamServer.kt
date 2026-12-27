package bench.realistic

import com.sun.net.httpserver.HttpServer
import java.net.InetSocketAddress
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import kotlin.system.exitProcess

/**
 * Downstream services, run in their own JVM so they do not share the heap,
 * GC or JIT with the model under test.
 *
 * `GET /data?delayMs=N&bytes=B` answers after N ms with a body of B bytes.
 * Prints `READY <port>` when listening and stops when stdin is closed.
 */
fun main(args: Array<String>) {
    val port = args.getOrNull(0)?.toInt() ?: 0
    val bodies = ConcurrentHashMap<Int, ByteArray>()
    val server = HttpServer.create(InetSocketAddress(Scenario.DOWNSTREAM_HOST, port), 4_096)
    server.executor = Executors.newVirtualThreadPerTaskExecutor()
    server.createContext("/data") { exchange ->
        try {
            val query = exchange.requestURI.rawQuery.orEmpty()
                .split('&')
                .filter { it.contains('=') }
                .associate { it.substringBefore('=') to it.substringAfter('=') }
            Thread.sleep(query["delayMs"]?.toLong() ?: 0)
            val size = query["bytes"]?.toInt() ?: 1
            val body = bodies.computeIfAbsent(size) { n -> ByteArray(n) { i -> ('a' + i % 26).code.toByte() } }
            exchange.responseHeaders.add("Content-Type", "application/json")
            exchange.sendResponseHeaders(200, body.size.toLong())
            exchange.responseBody.write(body)
        } finally {
            exchange.close()
        }
    }
    server.start()
    println("READY ${server.address.port}")
    System.out.flush()

    while (System.`in`.read() != -1) Unit
    server.stop(0)
    exitProcess(0)
}
