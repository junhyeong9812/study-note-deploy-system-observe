package xyz.junproject.observe.engine

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.springframework.jdbc.core.JdbcTemplate
import xyz.junproject.observe.metric.FakeMetricSink
import xyz.junproject.observe.metric.FakeMetricStream
import xyz.junproject.observe.metric.MetricCollector
import xyz.junproject.observe.metric.MetricHealth
import xyz.junproject.observe.metric.MetricStore
import xyz.junproject.observe.threshold.AlertDispatcher
import xyz.junproject.observe.threshold.AlertSender
import xyz.junproject.observe.threshold.AlertSeverity
import xyz.junproject.observe.threshold.JudgeResult
import xyz.junproject.observe.threshold.ResourceAlert
import xyz.junproject.observe.threshold.ResourceRule
import xyz.junproject.observe.threshold.SendOutcome
import xyz.junproject.observe.threshold.ThresholdJudge
import xyz.junproject.observe.threshold.ThresholdRound
import xyz.junproject.observe.threshold.ThresholdStore
import java.time.Duration
import java.time.Instant

/**
 * 실제 PostgreSQL — 알림 경로의 감시(명세 2026-12-11 alert-path-watch 2절 [observe]): 보낼 표(`resource_alert_outbox`)에서
 * 가장 오래된 미발송의 생성 시각을 세고, 헬스의 `oldest_undelivered_alert_age_seconds` 가 그 나이를 낸다. 거절된 줄은 넣지 않는다 —
 * `undelivered_alerts` 와 같은 집합(이 판이 모르는 규칙 글자의 줄도 `undelivered_alerts` 에 들므로 나이에도 든다).
 * 표는 전용 스키마(`oldest_undelivered`).
 */
@Tag("engine")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class OldestUndeliveredAlertAgeEngineTest {
    private val schema = "oldest_undelivered"
    private val administration: HikariDataSource = EngineSupport.dataSource(size = 2)
    private val administrationJdbc = JdbcTemplate(administration)
    private val dataSource = HikariDataSource(HikariConfig().apply {
        jdbcUrl = EngineSupport.databaseUrl + "?currentSchema=${this@OldestUndeliveredAlertAgeEngineTest.schema}"
        username = EngineSupport.databaseUser; password = EngineSupport.databasePassword; maximumPoolSize = 4
    })
    private val jdbc = JdbcTemplate(dataSource)
    private val store = ThresholdStore(jdbc)
    private val metricStore = MetricStore(jdbc, jdbc, jdbc)
    private val now = Instant.parse("2026-12-11T03:00:00Z")
    private val field = "oldest_undelivered_alert_age_seconds"

    @BeforeEach
    fun reset() {
        administrationJdbc.execute("DROP SCHEMA IF EXISTS $schema CASCADE")
        administrationJdbc.execute("CREATE SCHEMA $schema")
        store.createSchema()
        metricStore.createSchema()
    }

    @AfterAll
    fun close() {
        administrationJdbc.execute("DROP SCHEMA IF EXISTS $schema CASCADE")
        dataSource.close()
        administration.close()
    }

    private fun alert(eventId: String, server: String, createdAt: Instant) =
        ResourceAlert(eventId, "resource:$server:memory", ResourceRule.MEMORY.kind, AlertSeverity.WARNING, "$server 제목", "자세히", server,
            ResourceRule.MEMORY, null, createdAt)

    /** 판정이 기록하는 길 그대로 — 대상(서버)이 다른 셋, 넣는 차례는 생성 시각 순이 아니다 */
    private fun enqueueThree() = store.judgeRound(now) {
        JudgeResult(emptyList(), listOf(
            alert("twenty-minutes", "ci-agent-158", now.minus(Duration.ofMinutes(20))),
            alert("three-hours", "ci-agent-164", now.minus(Duration.ofHours(3))),
            alert("one-minute", "ci-agent-170", now.minus(Duration.ofMinutes(1))),
        ))
    }

    private fun idOf(eventId: String) = jdbc.queryForObject("SELECT id FROM resource_alert_outbox WHERE event_id = ?", Long::class.java, eventId)!!

    private val refusing = object : AlertSender { override fun send(alert: ResourceAlert): SendOutcome = SendOutcome.Retry("http 401") }
    private val accepting = object : AlertSender { override fun send(alert: ResourceAlert): SendOutcome = SendOutcome.Delivered }

    private fun round(sender: AlertSender) = ThresholdRound(metricStore, store, ThresholdJudge(), AlertDispatcher(store, sender), store, emptySet())

    private fun health(round: ThresholdRound, at: Instant = now): Map<String, Any?> {
        val collector = MetricCollector(FakeMetricStream(), FakeMetricSink(), block = Duration.ZERO, clock = { at }).also { it.runOnce() }
        return MetricHealth(collector, { 0L }, { 0L }, { null }, { emptyMap() }, { null }, { null }, { null }, startedAt = at, thresholds = round).report(at)
    }

    private fun Map<String, Any?>.long(name: String): Long {
        assertTrue(containsKey(name), "metrics 에 $name 칸이 없다: $keys")
        return (this[name] as Number).toLong()
    }

    @Test
    fun `가장 오래된 미발송의 나이를 상태 응답에 낸다`() {
        enqueueThree()
        val failing = round(refusing)
        failing.dispatchOnce(now)   // 알림 서버가 받지 못한다(401) — 셋 다 남는다
        val metrics = health(failing)
        assertEquals(3L, metrics.long("undelivered_alerts"), "준비: 셋 다 남아야 한다")
        assertEquals(10_800L, metrics.long(field), "가장 이른(세 시간 전) 줄의 나이가 아니다")
        assertEquals(now.minus(Duration.ofHours(3)), store.alertCounts().oldestUndeliveredAt)
    }

    @Test
    fun `거절된 알림은 미발송의 나이에 넣지 않는다`() {
        enqueueThree()
        store.markRejected(idOf("three-hours"), now, "http 422")
        val failing = round(refusing)
        failing.dispatchOnce(now)
        val metrics = health(failing)
        assertEquals(2L, metrics.long("undelivered_alerts"), "준비: 거절된 줄 말고 둘이 남아야 한다")
        assertEquals(1L, metrics.long("rejected_alerts"), "준비: 거절된 줄 하나")
        assertEquals(1_200L, metrics.long(field), "거절된 줄(세 시간 전)이 나이에 들었다 — 그다음(20분 전)의 나이여야 한다")
    }

    @Test
    fun `미발송이 없으면 나이는 0 이다`() {
        val empty = round(accepting)
        empty.dispatchOnce(now)
        assertEquals(0L, health(empty).long(field), "빈 표에서 나이가 0 이 아니다")

        enqueueThree()
        val delivering = round(accepting)
        delivering.dispatchOnce(now)   // 셋 다 받아 표에서 지운다
        val metrics = health(delivering)
        assertEquals(0L, metrics.long("undelivered_alerts"), "준비: 다 보내져야 한다")
        assertEquals(0L, metrics.long(field), "다 보낸 뒤에 나이가 남았다")
    }

    @Test
    fun `건수와 나이는 같은 집합에서 나온다 — 거절된 줄만 남으면 건수도 나이도 0 이다`() {
        enqueueThree()
        for (eventId in listOf("three-hours", "twenty-minutes", "one-minute")) store.markRejected(idOf(eventId), now, "http 422")
        val failing = round(refusing)
        failing.dispatchOnce(now)
        val metrics = health(failing)
        assertEquals(3L, metrics.long("rejected_alerts"))
        assertEquals(0L, metrics.long("undelivered_alerts"))
        assertEquals(0L, metrics.long(field), "건수는 0 인데 나이가 거절된 줄에서 나왔다")
        assertNull(store.alertCounts().oldestUndeliveredAt)
    }

    @Test
    fun `건수와 나이는 같은 집합에서 나온다 — 이 판이 모르는 규칙 글자의 줄도 둘 다에 든다`() {
        enqueueThree()
        // 새 판이 쓴 꼴의 줄(이 판이 모르는 규칙 글자) — 보내지도 지우지도 않고 undelivered_alerts 에 든다
        jdbc.update(
            """INSERT INTO resource_alert_outbox (event_id, alert_key, kind, severity, title, detail, server, rule, target_name, created_ms)
               VALUES (?,?,?,?,?,?,?,?,?,?)""",
            "unknown-five-hours", "log:ci-agent-158:next_version_rule:backend", "next_version_rule", "warning", "제목", "자세히", "ci-agent-158", "next_version_rule",
            "backend", now.minus(Duration.ofHours(5)).toEpochMilli(),
        )
        val delivering = round(accepting)
        delivering.dispatchOnce(now)   // 아는 셋은 받아 지운다
        val metrics = health(delivering)
        assertEquals(1L, metrics.long("undelivered_alerts"), "준비: 모르는 줄 하나가 남아야 한다")
        assertEquals(18_000L, metrics.long(field), "undelivered_alerts 가 세는 줄(모르는 규칙의 줄)이 나이에 들지 않았다")
    }

    @Test
    fun `바퀴 사이에 시간이 흐르면 실제 표에서 센 나이가 헬스의 시각만큼 자란다`() {
        enqueueThree()
        val failing = round(refusing)
        failing.dispatchOnce(now)
        assertEquals(10_800L, health(failing, now).long(field))
        assertEquals(10_830L, health(failing, now.plusSeconds(30)).long(field), "세어 둔 시각에 나이가 멈췄다")
    }
}
