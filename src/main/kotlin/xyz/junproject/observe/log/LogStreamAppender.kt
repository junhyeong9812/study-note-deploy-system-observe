package xyz.junproject.observe.log

import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.AppenderBase
import java.io.ByteArrayOutputStream
import java.net.InetSocketAddress
import java.net.Socket
import java.net.URI
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.TimeUnit

/**
 * 출력에 남는 로그 줄을 Redis Stream 에도 넣는다 — 다른 앱들과 같은 규약
 * `XADD <stream> MAXLEN ~ 10000 * level <수준> line <requestId:server-name:message>`.
 * 외부 클라이언트 없이 RESP 를 직접 쓴다(Lettuce 를 쓰면 그 클라이언트가 남기는 로그가 이 appender 로 되돌아온다).
 *
 * 실패는 무해: 연결에 [timeoutMillis], 쓰기와 응답 읽기를 합쳐 [timeoutMillis](소켓 쓰기에는 시간 제한이 없어 기한이 지나면 소켓을 닫아 푼다) ·
 * 닿지 못함 · 기한 초과 · 오류 응답(`-`) · 끊김이면 [pauseMillis] 동안 보내지 않는다 · 예외는 모두 삼킨다 ·
 * 이 appender 는 로그를 남기지 않는다(되먹임 방지). 앱의 스레드를 붙잡지 않게 logback-spring.xml 이 AsyncAppender(neverBlock) 뒤에 둔다 —
 * 보내기는 AsyncAppender 의 일꾼 스레드 하나에서만 돈다.
 *
 * 값은 logback-spring.xml 이 환경변수에서 넣는다: [redisUrl] = `LOG_REDIS_URL`(비면 보내지 않는다) · [serverName] = `SERVER_NAME` · [stream] = `LOG_STREAM`.
 */
class LogStreamAppender : AppenderBase<ILoggingEvent>() {
    var redisUrl: String = ""
    var serverName: String = "observe"
    var stream: String = "logs"
    var timeoutMillis: Int = 300
    var pauseMillis: Long = 30_000
    private var pausedUntil: Long = 0
    /** 쓰기 · 응답 읽기의 기한이 지나면 소켓을 닫는 스레드 하나(daemon) */
    private var deadlines: ScheduledThreadPoolExecutor? = null

    override fun start() {
        // 환경변수가 빈 글자로 있으면 logback 의 기본값(:-)이 걸리지 않는다 — 규약의 기본 이름으로
        if (serverName.isBlank()) serverName = "observe"
        if (stream.isBlank()) stream = "logs"
        deadlines = ScheduledThreadPoolExecutor(1) { task -> Thread(task, "log-stream-deadline").apply { isDaemon = true } }
            .apply { removeOnCancelPolicy = true }
        super.start()
    }

    override fun stop() {
        super.stop()
        deadlines?.shutdownNow()
        deadlines = null
    }

    override fun append(event: ILoggingEvent) {
        if (redisUrl.isBlank() || System.currentTimeMillis() < pausedUntil) return
        val address = redisAddress(redisUrl) ?: return
        val sent = try {
            Socket().use { socket ->
                socket.connect(address, timeoutMillis)
                socket.soTimeout = timeoutMillis
                val closer = deadlines?.schedule({ runCatching { socket.close() } }, timeoutMillis.toLong(), TimeUnit.MILLISECONDS)
                try {
                    socket.getOutputStream().write(command(streamLevel(event.level.toString()), line(event.loggerName, event.formattedMessage ?: "")))
                    val first = socket.getInputStream().read()
                    first != -1 && first != '-'.code    // 응답의 첫 바이트만 본다 — `-` 는 오류 응답(NOAUTH 등), -1 은 끊김
                } finally {
                    closer?.cancel(false)
                }
            }
        } catch (_: Exception) {
            false
        }
        if (!sent) pausedUntil = System.currentTimeMillis() + pauseMillis   // 로그 보내기가 앱의 일을 인질로 잡지 않는다
    }

    /**
     * 이 저장소의 줄(로거 `observe`)은 이미 규약의 꼴 `observe:observe:<내용>`(요청과 무관한 줄의 requestId 는 `observe`)이라
     * 서비스 칸만 [serverName] 으로 맞춘다 — 기본값이면 출력의 줄과 같다. 라이브러리의 줄은 requestId `-` 를 붙인다.
     */
    fun line(loggerName: String, message: String): String =
        if (loggerName == OWN_LOGGER && message.startsWith(OWN_PREFIX)) "observe:$serverName:${message.removePrefix(OWN_PREFIX)}"
        else "-:$serverName:$message"

    fun command(level: String, line: String): ByteArray =
        resp(listOf("XADD", stream, "MAXLEN", "~", "10000", "*", "level", level, "line", line))

    companion object {
        private const val OWN_LOGGER = "observe"
        private const val OWN_PREFIX = "observe:observe:"

        /** logback 의 수준 → 규약의 수준(관측 서버의 파서가 받는 낱말) */
        fun streamLevel(level: String): String = when (level) {
            "ERROR" -> "error"
            "WARN" -> "warning"
            else -> "info"
        }

        /** `redis://host:port` → 주소(보낼 때마다 이름을 푼다 — 풀지 못하면 연결이 실패해 쉰다). 비었거나 읽을 수 없으면 null(보내지 않는다) */
        fun redisAddress(url: String): InetSocketAddress? {
            if (url.isBlank()) return null
            return try {
                val uri = URI(url.trim())
                val host = uri.host ?: return null
                InetSocketAddress(host, if (uri.port == -1) 6379 else uri.port)
            } catch (_: Exception) {
                null
            }
        }

        /** RESP 배열 — 길이는 UTF-8 바이트 수(글자 수가 아니다) */
        fun resp(parts: List<String>): ByteArray {
            val output = ByteArrayOutputStream()
            output.write("*${parts.size}\r\n".toByteArray())
            for (part in parts) {
                val bytes = part.toByteArray(Charsets.UTF_8)
                output.write("\$${bytes.size}\r\n".toByteArray())
                output.write(bytes)
                output.write("\r\n".toByteArray())
            }
            return output.toByteArray()
        }
    }
}
