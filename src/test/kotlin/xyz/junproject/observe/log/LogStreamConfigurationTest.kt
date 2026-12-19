package xyz.junproject.observe.log

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.LoggerContext
import ch.qos.logback.classic.spi.LoggingEvent
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import xyz.junproject.observe.log.FakeRedisServer.Behavior
import xyz.junproject.observe.log.FakeRedisServer.Companion.waitUntil
import xyz.junproject.observe.log.LogStreamConfiguration.captureStandardOutput
import xyz.junproject.observe.log.LogStreamConfiguration.configure
import xyz.junproject.observe.log.LogStreamConfiguration.sender
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import kotlin.concurrent.thread

/**
 * 명세 2절 task 01 — 운영의 `logback-spring.xml` 을 통째로 띄워 본다(이 저장소만의 조건): 경고 이상만 보낸다 ·
 * 로그를 남기는 스레드가 보내기를 기다리지 않고 대기열이 차면 버린다(출력에는 남는다) · 여러 스레드의 줄이 섞이거나 빠지지 않는다 ·
 * 출력의 줄이 보내기를 켜도 그대로다 · 주소가 없으면 보내지 않는다 · 서비스 이름은 SERVER_NAME(테스트 환경 `front`)이고 관측 서버의 파서가 그 줄을 나눈다.
 */
class LogStreamConfigurationTest {
    private val context = LoggerContext()
    private val servers = mutableListOf<FakeRedisServer>()

    @AfterEach
    fun stopAll() {
        servers.forEach { it.close() }      // 먼저 닫아 대기열에 남은 줄이 곧 실패하게 — 멈출 때 비우기가 오래 걸리지 않는다
        context.stop()
    }

    private fun server(behavior: Behavior = Behavior.REPLY_OK) = FakeRedisServer(behavior).also { servers += it }

    /** 남은 줄을 보내기까지 기다리며 멈춘다(AsyncAppender 는 멈출 때 대기열을 비운다) */
    private fun flush() = context.stop()

    @Test
    fun `경고 이상만 보낸다 — INFO DEBUG 는 0 이고 WARN ERROR 는 들어온다`() {
        val redis = server()
        configure(context, redis.url)
        val library = context.getLogger("xyz.example.Library").apply { level = Level.DEBUG }   // 로거의 수준이 아니라 보내기의 거름이 막는지 본다
        val own = context.getLogger("observe")
        captureStandardOutput {
            library.debug("debug line")
            library.info("info line")
            own.info("observe:observe:schema ready")
            library.warn("warn line")
            own.error("observe:observe:collect failed — will retry: schema PSQLException")
            flush()
        }
        assertEquals(
            listOf("warning" to "-:front:warn line", "error" to "observe:front:collect failed — will retry: schema PSQLException"),
            redis.commands.map { it.parts[7] to it.parts[9] })
    }

    @Test
    fun `서비스 칸은 SERVER_NAME 이고 보낸 줄은 관측 서버의 파서가 요청ID 서비스 내용으로 나눈다`() {
        val redis = server()
        configure(context, redis.url)
        captureStandardOutput {
            context.getLogger("observe").warn("observe:observe:metric collect failed — will retry: a:b:c")
            context.getLogger("org.springframework.data.redis.Library").warn("Redis 연결이 끊겼다: 10.0.0.1:6379")
            flush()
        }
        val lines = redis.commands.map { it.parts[9] }
        assertEquals(listOf("observe:front:metric collect failed — will retry: a:b:c", "-:front:Redis 연결이 끊겼다: 10.0.0.1:6379"), lines)

        val own = LogLineParser.parse(StreamId(1, 0), "warning", lines[0])
        assertEquals(Triple("observe", "front", "metric collect failed — will retry: a:b:c"), Triple(own.requestId, own.service, own.message))
        val library = LogLineParser.parse(StreamId(1, 1), "warning", lines[1])
        assertEquals(Triple("-", "front", "Redis 연결이 끊겼다: 10.0.0.1:6379"), Triple(library.requestId, library.service, library.message))
    }

    @Test
    fun `LOG_REDIS_URL 이 없으면 보낼 곳이 비고 경고를 남겨도 출력만 남는다`() {
        configure(context, redisUrl = null)
        val sender = sender(context)
        assertEquals("", sender.redisUrl, "LOG_REDIS_URL 이 없을 때 보낼 주소가 빈 글자가 아니다")
        assertNull(LogStreamAppender.redisAddress(sender.redisUrl))
        assertEquals("front", sender.serverName)
        assertEquals("logs", sender.stream)
        val output = captureStandardOutput {
            context.getLogger("observe").warn("observe:observe:no address")
            flush()
        }
        assertTrue(output.contains("observe:observe:no address"), output)
    }

    @Test
    fun `보내기를 켜도 꺼도 출력의 줄은 Boot 기본 설정의 출력과 같다`() {
        val redis = server()
        val baseline = outputOf(redisUrl = null, xml = LogStreamConfiguration.BOOT_DEFAULT_XML)
        val withoutAddress = outputOf(redisUrl = null, xml = null)
        val sending = outputOf(redisUrl = redis.url, xml = null)
        assertTrue(baseline.contains("observe:observe:disk low") && baseline.contains("IllegalStateException: 원인"), baseline)
        assertEquals(baseline, withoutAddress, "주소가 없을 때의 출력이 Boot 기본과 다르다")
        assertEquals(baseline, sending, "보내기를 켠 출력이 Boot 기본과 다르다")
        assertEquals(2, redis.commands.size, "보내기를 켠 설정이 WARN · ERROR 를 보내지 않았다 — 비교가 보내기 없이 이뤄졌다")
    }

    private val cause = IllegalStateException("원인")      // 스택의 줄 번호까지 같게 — 세 번 모두 같은 예외를 싣는다

    /** 시각 · 스레드를 고정한 같은 사건들을 [xml] 로 띄운 설정에 흘려 표준 출력을 모은다 */
    private fun outputOf(redisUrl: String?, xml: String?): String {
        val local = LoggerContext()
        try {
            configure(local, redisUrl, xml)
            return captureStandardOutput {
                for ((level, message, error) in listOf(
                    Triple(Level.INFO, "observe:observe:schema ready", null),
                    Triple(Level.WARN, "observe:observe:disk low 3%", null),
                    Triple(Level.ERROR, "observe:observe:collect failed", cause),
                )) {
                    val logger = local.getLogger("observe")
                    val event = LoggingEvent(javaClass.name, logger, level, message, error, null).apply {
                        setInstant(Instant.parse("2026-12-19T05:00:00Z"))
                        threadName = "main"
                    }
                    logger.callAppenders(event)
                }
                local.stop()
            }
        } finally {
            local.stop()
        }
    }

    @Test
    fun `응답 없는 서버를 두고 경고를 많이 남겨도 남기는 호출이 기다리지 않고 대기열이 차면 버리되 출력에는 모두 남는다`() {
        val redis = server(Behavior.NO_REPLY)
        configure(context, redis.url)
        sender(context).apply { timeoutMillis = 200; pauseMillis = 0 }     // 쉬지 않게 해 일꾼이 줄마다 시간 제한만큼 막히게 — 대기열이 찬다
        val logger = context.getLogger("observe")
        val count = 2_000
        var took: Map<Int, Long> = emptyMap()
        val output = captureStandardOutput {
            took = writersTook(threads = 1, deadlineMillis = 2_000) { repeat(count) { logger.warn("observe:observe:burst {}", it) } }
        }
        assertTrue(took.size == 1, "경고 ${count}줄을 2000ms 안에 다 남기지 못했다 — 로그를 남기는 스레드가 보내기를 기다렸다")
        assertTrue(redis.connections < count / 2, "보낸 연결 ${redis.connections} — 대기열이 차도 버리지 않았다")
        assertEquals(count, Regex("observe:observe:burst \\d+").findAll(output).count(), "출력에 남지 않은 줄이 있다")
    }

    @Test
    fun `여러 스레드가 함께 남겨도 보낸 줄이 섞이거나 빠지지 않는다`() {
        val redis = server()
        configure(context, redis.url)
        val threads = 8
        val perThread = 25                     // 모두 200 줄 — 대기열(256)보다 적어 버려지는 줄이 없어야 한다
        val expected = (0 until threads).flatMap { thread -> (0 until perThread).map { "observe:front:스레드 $thread 줄 $it" } }.toSet()
        captureStandardOutput {
            (0 until threads).map { index ->
                thread(name = "writer-$index") {
                    val logger = context.getLogger("observe")
                    repeat(perThread) { logger.warn("observe:observe:스레드 {} 줄 {}", index, it) }
                }
            }.forEach { it.join() }
            assertTrue(waitUntil(10_000) { redis.commands.size >= expected.size }, "받은 줄 ${redis.commands.size} / ${expected.size}")
        }
        assertEquals(expected.size, redis.commands.size)
        assertEquals(expected, redis.commands.map { it.parts[9] }.toSet())
        assertTrue(redis.commands.all { it.parts.size == 10 && it.parts[0] == "XADD" && it.parts[7] == "warning" })
    }

    @Test
    fun `실패 중에 여러 스레드가 함께 남겨도 서로를 오래 줄 세우지 않는다`() {
        val redis = server(Behavior.NO_REPLY)
        configure(context, redis.url)
        sender(context).apply { timeoutMillis = 200; pauseMillis = 0 }
        var took: Map<Int, Long> = emptyMap()
        captureStandardOutput {
            took = writersTook(threads = 8, deadlineMillis = 2_000) { index ->
                val logger = context.getLogger("observe")
                repeat(250) { logger.error("observe:observe:failing {} {}", index, it) }
            }
        }
        assertEquals(8, took.size, "2000ms 안에 끝난 스레드 $took / 8 — 보내기의 실패가 로그를 남기는 스레드를 줄 세웠다")
    }

    /**
     * [threads] 개의 스레드가 [write] 를 함께 돌고, [deadlineMillis] 안에 끝난 스레드마다 걸린 밀리초를 돌려준다(끝나지 않은 스레드는 빠진다).
     * 스레드는 데몬이라 막혀 남아도 테스트를 붙잡지 않는다 — 뒷정리에서 가짜 Redis 를 닫으면 대기열이 곧 비워져 풀린다.
     */
    private fun writersTook(threads: Int, deadlineMillis: Long, write: (Int) -> Unit): Map<Int, Long> {
        val took = ConcurrentHashMap<Int, Long>()
        val writers = (0 until threads).map { index ->
            thread(name = "writer-$index", isDaemon = true) {
                val started = System.nanoTime()
                write(index)
                took[index] = (System.nanoTime() - started) / 1_000_000
            }
        }
        val deadline = System.nanoTime() + deadlineMillis * 1_000_000
        writers.forEach { it.join(maxOf(1, (deadline - System.nanoTime()) / 1_000_000)) }
        return HashMap(took)
    }
}
