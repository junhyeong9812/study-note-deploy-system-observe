package xyz.junproject.observe.log

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.LoggerContext
import ch.qos.logback.classic.spi.LoggingEvent
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import xyz.junproject.observe.log.FakeRedisServer.Behavior
import xyz.junproject.observe.log.FakeRedisServer.Companion.waitUntil
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

/**
 * 명세 2절 task 01 — 보내는 쪽(appender 하나)을 바로 부른다: 보낸 바이트가 계약의 XADD 와 같다 · 실패는 앱을 막지 않고 삼킨 뒤 쉰다 ·
 * 주소가 비면 보내지 않는다 · 예외의 문구와 스택은 싣지 않는다. 가짜 Redis 는 이 테스트 안에서 여는 TCP 서버.
 */
class LogStreamAppenderTest {
    private val context = LoggerContext()
    private val servers = mutableListOf<FakeRedisServer>()
    private val appenders = mutableListOf<LogStreamAppender>()

    @AfterEach
    fun closeAll() {
        appenders.forEach { it.stop() }
        servers.forEach { it.close() }
    }

    private fun server(behavior: Behavior = Behavior.REPLY_OK, receiveBufferBytes: Int? = null) =
        FakeRedisServer(behavior, receiveBufferBytes).also { servers += it }

    private fun appender(url: String, pauseMillis: Long = 30_000) = LogStreamAppender().apply {
        setContext(this@LogStreamAppenderTest.context)
        redisUrl = url
        serverName = "front"
        timeoutMillis = TIMEOUT
        this.pauseMillis = pauseMillis
        start()
    }.also { appenders += it }

    private fun event(level: Level, message: String, loggerName: String = "xyz.example.Library", error: Throwable? = null) =
        LoggingEvent(javaClass.name, context.getLogger(loggerName), level, message, error, null)

    /** 호출이 [limitMillis] 안에 돌아오고 예외를 내지 않는지 — 걸린 밀리초를 돌려준다(돌아오지 않으면 실패) */
    private fun returnsWithin(limitMillis: Long, call: () -> Unit): Long {
        val executor = Executors.newSingleThreadExecutor { Thread(it, "log-caller").apply { isDaemon = true } }
        try {
            val started = System.nanoTime()
            val result = executor.submit(call)
            try {
                result.get(limitMillis, TimeUnit.MILLISECONDS)
            } catch (_: TimeoutException) {
                fail<Unit>("로그 호출이 ${limitMillis}ms 안에 돌아오지 않았다 — 보내기가 앱의 스레드를 붙잡는다")
            }
            return (System.nanoTime() - started) / 1_000_000
        } finally {
            executor.shutdownNow()
        }
    }

    @Test
    fun `보낸 바이트가 계약의 XADD 명령과 같고 한국어 줄의 길이는 UTF-8 바이트 수다`() {
        val redis = server()
        appender(redis.url).doAppend(event(Level.WARN, "한글 줄"))
        assertTrue(waitUntil(2_000) { redis.commands.size == 1 }, "가짜 Redis 가 명령을 받지 못했다")

        // 줄 `-:front:한글 줄` = 8 + 6 + 1 + 3 = 18 바이트(글자 수로는 12)
        val expected = "*10\r\n" +
            "\$4\r\nXADD\r\n" + "\$4\r\nlogs\r\n" + "\$6\r\nMAXLEN\r\n" + "\$1\r\n~\r\n" + "\$5\r\n10000\r\n" + "\$1\r\n*\r\n" +
            "\$5\r\nlevel\r\n" + "\$7\r\nwarning\r\n" + "\$4\r\nline\r\n" + "\$18\r\n-:front:한글 줄\r\n"
        assertEquals(expected, String(redis.commands.single().raw, Charsets.UTF_8))
        assertArrayEquals(expected.toByteArray(Charsets.UTF_8), redis.commands.single().raw)
    }

    @Test
    fun `수준은 ERROR 는 error WARN 은 warning 으로 보낸다`() {
        val redis = server()
        val sender = appender(redis.url)
        sender.doAppend(event(Level.ERROR, "first"))
        sender.doAppend(event(Level.WARN, "second"))
        assertTrue(waitUntil(2_000) { redis.commands.size == 2 })
        assertEquals(listOf("error" to "-:front:first", "warning" to "-:front:second"),
            redis.commands.map { it.parts[7] to it.parts[9] })
    }

    @Test
    fun `예외의 문구와 스택은 보내는 줄에 싣지 않는다`() {
        val redis = server()
        appender(redis.url).doAppend(
            event(Level.ERROR, "observe:observe:collect failed — will retry", "observe", IllegalStateException("password=hunter2 at db:5432")))
        assertTrue(waitUntil(2_000) { redis.commands.size == 1 })
        val line = redis.commands.single().parts[9]
        assertEquals("observe:front:collect failed — will retry", line)
        assertFalse(line.contains("hunter2") || line.contains("IllegalStateException") || line.contains("\tat "), line)
    }

    @Test
    fun `닫힌 포트면 호출이 곧 돌아오고 예외가 나오지 않는다`() {
        val sender = appender("redis://127.0.0.1:${FakeRedisServer.closedPort()}")
        returnsWithin(TIMEOUT * 5L) { sender.doAppend(event(Level.ERROR, "x")) }
        returnsWithin(TIMEOUT * 5L) { repeat(100) { sender.doAppend(event(Level.ERROR, "y$it")) } }   // 쉬는 동안은 연결하지 않아 곧 끝난다
    }

    @Test
    fun `답하지 않는 서버면 시간 제한 안에 돌아오고 쉬는 동안 다시 연결하지 않으며 쉼이 끝나면 다시 보낸다`() {
        val redis = server(Behavior.NO_REPLY)
        val pause = 400L
        val sender = appender(redis.url, pauseMillis = pause)
        val took = returnsWithin(TIMEOUT * 5L) { sender.doAppend(event(Level.ERROR, "first")) }
        assertTrue(took >= TIMEOUT - 50, "응답을 기다리지 않고 돌아왔다(${took}ms) — 시간 제한이 걸린 것이 아니다")
        val failedAt = System.nanoTime()
        assertEquals(1, redis.connections)

        redis.behavior = Behavior.REPLY_OK
        returnsWithin(TIMEOUT * 5L) { repeat(50) { sender.doAppend(event(Level.ERROR, "during-pause-$it")) } }
        assertEquals(1, redis.connections, "쉬는 동안 다시 연결했다")

        // 쉼이 끝나면 다시 보낸다 — 될 때까지 남겨 본다
        assertTrue(waitUntil(pause * 10) { sender.doAppend(event(Level.ERROR, "after-pause")); redis.commands.any { it.parts[9] == "-:front:after-pause" } },
            "쉼이 끝났는데 다시 보내지 않았다")
        val resumedAfter = (System.nanoTime() - failedAt) / 1_000_000
        assertTrue(resumedAfter >= pause - 50, "쉼(${pause}ms)보다 이르게 다시 보냈다: ${resumedAfter}ms")
        assertTrue(redis.commands.none { it.parts[9].startsWith("-:front:during-pause") }, "쉬는 동안의 줄을 보냈다")
    }

    @Test
    fun `오류 응답을 받아도 호출이 곧 돌아오고 예외가 나오지 않는다`() {
        val redis = server(Behavior.ERROR_REPLY)
        val sender = appender(redis.url)
        returnsWithin(TIMEOUT * 5L) { sender.doAppend(event(Level.ERROR, "rejected")) }
        assertTrue(waitUntil(2_000) { redis.commands.size == 1 })
        assertEquals("-:front:rejected", redis.commands.single().parts[9])
    }

    @Test
    fun `오류 응답은 실패로 세어 쉬는 동안 다시 연결하지 않는다`() {
        val redis = server(Behavior.ERROR_REPLY)
        val sender = appender(redis.url)   // 쉼 30초 — 이 테스트 동안 끝나지 않는다
        sender.doAppend(event(Level.ERROR, "rejected"))
        assertTrue(waitUntil(2_000) { redis.commands.size == 1 })
        returnsWithin(TIMEOUT * 5L) { repeat(20) { sender.doAppend(event(Level.ERROR, "again-$it")) } }
        assertEquals(1, redis.connections, "오류 응답(-ERR) 뒤에 쉬지 않고 줄마다 다시 연결했다")
    }

    @Test
    fun `주소가 비거나 읽을 수 없으면 보낼 곳이 없고 호출이 곧 돌아온다`() {
        for (url in listOf("", "   ", "not a url", "redis://", "cache.internal:6379")) {   // 마지막은 scheme 을 빠뜨린 흔한 잘못
            assertNull(LogStreamAppender.redisAddress(url), "'$url' 에서 보낼 곳이 생겼다")
        }
        assertEquals(6379, LogStreamAppender.redisAddress("redis://cache.internal")!!.port)
        val sender = appender("")
        returnsWithin(TIMEOUT.toLong()) { repeat(1_000) { sender.doAppend(event(Level.ERROR, "z$it")) } }
    }

    private companion object {
        const val TIMEOUT = 200
    }
}
