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
 * 명세 2절 task 01 · 4절 금지영역("시간 제한 없는 소켓") — 연결은 받지만 읽지 않는 상대에 큰 줄을 쓰면 쓰기가 막힌다.
 * 쓰기에도 시간 제한이 걸려 있어야 보내는 쪽이 풀려나 쉰 뒤 다시 보낸다.
 */
class LogStreamStuckWriteTest {
    private val servers = mutableListOf<FakeRedisServer>()
    private val context = LoggerContext()

    @AfterEach
    fun closeAll() {
        servers.forEach { it.close() }   // 막힌 쓰기를 풀어(상대가 끊김) 일꾼 스레드를 남기지 않는다
        context.stop()
    }

    private fun stuckServer() = FakeRedisServer(Behavior.NO_READ, receiveBufferBytes = 4_096).also { servers += it }
    private val big = "가".repeat(4 * 1024 * 1024)   // 12MB — 두 쪽의 소켓 버퍼를 넘어 쓰기가 막힌다

    @Test
    fun `읽지 않는 서버에 큰 줄을 보내도 보내는 호출이 시간 제한 안에 돌아온다`() {
        val redis = stuckServer()
        val sender = LogStreamAppender().apply {
            setContext(this@LogStreamStuckWriteTest.context); redisUrl = redis.url; timeoutMillis = 200; pauseMillis = 300; start()
        }
        val executor = Executors.newSingleThreadExecutor { Thread(it, "log-caller").apply { isDaemon = true } }
        try {
            val call = executor.submit { sender.doAppend(LoggingEvent(javaClass.name, context.getLogger("x"), Level.ERROR, big, null, null)) }
            try {
                call.get(2_000, TimeUnit.MILLISECONDS)
            } catch (_: TimeoutException) {
                fail<Unit>("읽지 않는 상대에 쓰는 호출이 2000ms(시간 제한 200ms 의 10배) 안에 돌아오지 않았다 — 쓰기에 시간 제한이 없다")
            }
        } finally {
            redis.dropConnections()
            executor.shutdownNow()
        }
    }

    @Test
    fun `운영 설정에서 읽지 않는 서버에 큰 줄이 막혀도 쉼 뒤의 경고는 다시 보낸다`() {
        val redis = stuckServer()
        LogStreamConfiguration.configure(context, redis.url)
        LogStreamConfiguration.sender(context).apply { timeoutMillis = 200; pauseMillis = 300 }
        val logger = context.getLogger("observe")
        LogStreamConfiguration.captureStandardOutput {
            logger.error(big)                                   // 일꾼 스레드가 이 줄을 읽지 않는 상대에 쓴다
            assertTrue(waitUntil(2_000) { redis.connections == 1 }, "큰 줄을 보내려 연결하지 않았다")
            redis.behavior = Behavior.REPLY_OK                  // 다음 연결부터는 정상으로 답한다
            val arrived = waitUntil(3_000) {
                logger.warn("observe:observe:after stuck")
                redis.commands.any { it.parts[9] == "observe:front:after stuck" }
            }
            assertTrue(arrived, "큰 줄이 막힌 뒤 3초(쉼 300ms 의 10배) 동안 경고가 하나도 가지 않았다 — 일꾼 스레드가 쓰기에서 멈췄다 · 받은 연결 ${redis.connections}")
        }
    }
}
