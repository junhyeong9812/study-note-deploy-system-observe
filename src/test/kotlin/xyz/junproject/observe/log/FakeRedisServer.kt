package xyz.junproject.observe.log

import java.io.BufferedInputStream
import java.io.ByteArrayOutputStream
import java.io.EOFException
import java.io.InputStream
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger

/**
 * 테스트 안에서 여는 가짜 Redis — 0 번 포트로 열어 받은 포트를 쓴다. 받은 연결의 수와 받은 RESP 명령(원래 바이트와 나눈 글자)을 남긴다.
 * [behavior] 는 도중에 바꿀 수 있다(다음 연결부터 그 꼴로 답한다).
 */
class FakeRedisServer(@Volatile var behavior: Behavior = Behavior.REPLY_OK, receiveBufferBytes: Int? = null) : AutoCloseable {
    enum class Behavior {
        /** 명령을 끝까지 읽고 스트림 ID 로 답한다 */
        REPLY_OK,
        /** 명령을 읽지만 답하지 않는다(연결은 열어 둔다) */
        NO_REPLY,
        /** 연결만 받고 한 바이트도 읽지 않는다 */
        NO_READ,
        /** 명령을 읽고 오류 응답 `-ERR` 로 답한다 */
        ERROR_REPLY,
        /** 명령을 읽고 Redis 가 아닌 서비스처럼 HTTP 응답으로 답한다 */
        HTTP_REPLY,
    }

    /** 받은 명령 하나 — [raw] 는 받은 바이트 그대로, [parts] 는 UTF-8 로 읽은 칸들 */
    class Command(val raw: ByteArray, val parts: List<String>)

    private val server = ServerSocket().apply {
        if (receiveBufferBytes != null) receiveBufferSize = receiveBufferBytes   // 받아들인 소켓이 물려받는다 — 읽지 않는 상대를 빨리 막히게
        bind(java.net.InetSocketAddress(InetAddress.getLoopbackAddress(), 0))
    }
    private val openSockets = CopyOnWriteArrayList<Socket>()
    private val acceptedCount = AtomicInteger()
    val commands = CopyOnWriteArrayList<Command>()
    val port: Int get() = server.localPort
    val url: String get() = "redis://127.0.0.1:$port"
    val connections: Int get() = acceptedCount.get()

    private val acceptor = Thread({
        while (!server.isClosed) {
            val socket = try { server.accept() } catch (_: Exception) { break }
            acceptedCount.incrementAndGet()
            openSockets += socket
            val mode = behavior
            Thread({ serve(socket, mode) }, "fake-redis-connection").apply { isDaemon = true; start() }
        }
    }, "fake-redis-acceptor").apply { isDaemon = true; start() }

    private fun serve(socket: Socket, mode: Behavior) {
        try {
            if (mode == Behavior.NO_READ) return   // 열어 둔 채 읽지 않는다 — close() 가 닫는다
            val input = BufferedInputStream(socket.getInputStream())
            while (true) {
                val command = readCommand(input) ?: return
                commands += command
                when (mode) {
                    Behavior.REPLY_OK -> socket.getOutputStream().apply { write("$15\r\n1766000000000-0\r\n".toByteArray()); flush() }
                    Behavior.ERROR_REPLY -> socket.getOutputStream().apply { write("-ERR WRONGTYPE Operation against a key holding the wrong kind of value\r\n".toByteArray()); flush() }
                    Behavior.HTTP_REPLY -> socket.getOutputStream().apply { write("HTTP/1.1 400 Bad Request\r\n\r\n".toByteArray()); flush() }
                    else -> {}
                }
            }
        } catch (_: Exception) {
            // 상대가 끊었거나 close() — 테스트의 받침이라 삼킨다
        }
    }

    /** RESP 배열 하나를 읽는다. 연결이 끝났으면 null */
    private fun readCommand(input: InputStream): Command? {
        val raw = ByteArrayOutputStream()
        val header = readLine(input, raw) ?: return null
        require(header.startsWith("*")) { "배열이 아니다: $header" }
        val count = header.substring(1).toInt()
        val parts = ArrayList<String>(count)
        repeat(count) {
            val lengthLine = readLine(input, raw) ?: throw EOFException()
            require(lengthLine.startsWith("$")) { "벌크 글이 아니다: $lengthLine" }
            val length = lengthLine.substring(1).toInt()
            val bytes = input.readNBytes(length)
            if (bytes.size < length) throw EOFException()
            raw.write(bytes)
            val ending = input.readNBytes(2)
            raw.write(ending)
            require(ending.contentEquals("\r\n".toByteArray())) { "벌크 글 뒤에 CRLF 가 없다 — 길이가 틀렸다" }
            parts += String(bytes, Charsets.UTF_8)
        }
        return Command(raw.toByteArray(), parts)
    }

    private fun readLine(input: InputStream, raw: ByteArrayOutputStream): String? {
        val line = ByteArrayOutputStream()
        while (true) {
            val value = input.read()
            if (value == -1) return if (line.size() == 0) null else throw EOFException()
            raw.write(value)
            if (value == '\n'.code) break
            line.write(value)
        }
        val text = line.toString(Charsets.UTF_8)
        require(text.endsWith("\r")) { "줄 끝이 CRLF 가 아니다: $text" }
        return text.dropLast(1)
    }

    /** 받아 둔 연결을 모두 닫는다(쓰다 막힌 상대가 풀린다) — 서버는 계속 받는다 */
    fun dropConnections() {
        openSockets.forEach { runCatching { it.close() } }
        openSockets.clear()
    }

    override fun close() {
        runCatching { server.close() }
        dropConnections()
        acceptor.join(1_000)
    }

    companion object {
        /** 지금 아무도 듣지 않는 포트(열었다 닫아 얻는다) */
        fun closedPort(): Int = ServerSocket(0, 1, InetAddress.getLoopbackAddress()).use { it.localPort }

        /** [condition] 이 참이 될 때까지 기다린다 — [timeoutMillis] 안에 안 되면 false */
        fun waitUntil(timeoutMillis: Long, condition: () -> Boolean): Boolean {
            val deadline = System.nanoTime() + timeoutMillis * 1_000_000
            while (System.nanoTime() < deadline) {
                if (condition()) return true
                Thread.onSpinWait(); Thread.sleep(5)
            }
            return condition()
        }
    }
}
