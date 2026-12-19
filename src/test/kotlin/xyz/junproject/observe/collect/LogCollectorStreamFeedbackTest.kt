package xyz.junproject.observe.collect

import ch.qos.logback.classic.LoggerContext
import ch.qos.logback.classic.util.ContextInitializer
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.slf4j.LoggerFactory
import xyz.junproject.observe.log.FakeRedisServer
import xyz.junproject.observe.log.LogStreamConfiguration
import java.time.Duration
import java.time.Instant

/**
 * 명세 2절 task 01 의 되먹임 — 이 서버는 스트림 `logs` 의 소비자다. 운영의 `logback-spring.xml` 을 이 JVM 의 로깅에 띄우고
 * (수집기는 LoggerFactory 의 로거 `observe` 로 남긴다) 가짜 스트림 · 저장소로 바퀴를 돌려, 가짜 Redis 가 받은 줄을 센다.
 * (가) 정상 소비가 스트림에 더하는 줄 0 (나) 저장이 계속 실패해도 같은 실패는 한 줄 — 바퀴 수에 비례해 늘지 않는다.
 * 끝나면 이 JVM 의 로깅을 처음의 자동 설정으로 되돌린다.
 */
class LogCollectorStreamFeedbackTest {
    private val loggingContext = LoggerFactory.getILoggerFactory() as LoggerContext
    private val redis = FakeRedisServer()
    private val stream = FakeLogStream()
    private val sink = FakeLogSink()
    private val now = Instant.parse("2026-12-19T00:00:00Z")
    private val collector = LogCollector(stream, sink, batchSize = 10, block = Duration.ZERO, clock = { now })

    @BeforeEach
    fun sendThisJvmLogsToFakeRedis() = LogStreamConfiguration.configure(loggingContext, redis.url)

    @AfterEach
    fun restoreLogging() {
        loggingContext.reset()
        ContextInitializer(loggingContext).autoConfig()
        loggingContext.start()
        redis.close()
    }

    /** 보내기의 길이 살아 있음을 보이는 표지 한 줄을 남기고, 대기열을 비우며 멈춘 뒤 받은 줄들을 돌려준다(표지는 빼고) */
    private fun sentLinesAfterFlush(): List<String> {
        LoggerFactory.getLogger("observe").warn("observe:observe:feedback-test marker")
        loggingContext.stop()
        val lines = redis.commands.map { it.parts[9] }
        assertEquals(1, lines.count { it.endsWith("feedback-test marker") }, "표지가 가짜 Redis 에 닿지 않았다 — 0 이 보내기가 죽어서일 수 있다: $lines")
        return lines.filterNot { it.endsWith("feedback-test marker") }
    }

    private fun record(index: Int) = StreamRecord("${1_766_000_000_000 + index}-0", "warning", "req-$index:backend:디스크 경고 $index")

    @Test
    fun `정상 소비 여러 바퀴가 스트림에 더하는 줄은 0 이다`() {
        val rounds = 5
        var handled = 0
        repeat(rounds) { round ->
            stream.add(record(round * 2), record(round * 2 + 1))
            handled += collector.runOnce()
        }
        assertEquals(rounds * 2, handled)
        assertEquals(rounds * 2, sink.stored.size)
        assertEquals(emptyList<String>(), sentLinesAfterFlush())
    }

    @Test
    fun `저장이 계속 실패하는 동안 바퀴를 여러 번 돌려도 같은 실패는 한 줄만 보낸다`() {
        val rounds = 20
        stream.add(record(1), record(2))
        sink.failing = true
        repeat(rounds) { assertEquals(0, collector.runOnce()) }
        assertNotNull(collector.lastFailure)
        val sent = sentLinesAfterFlush()
        assertEquals(1, sent.size, "실패 ${rounds} 바퀴가 보낸 줄: $sent")
        assertTrue(sent.single().startsWith("observe:front:collect failed — will retry: collect IllegalStateException"), sent.single())
    }
}
