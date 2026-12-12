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
 * 실제 PostgreSQL — 알림 경로의 감시(명세 2026-12-11 alert-path-watch 2절 "12-12 04:2x 에 고친 것"): 보낼 표(`resource_alert_outbox`)에서
 * 나이를 정한 그 줄(거절되지 않은 줄 가운데 가장 이른 생성 시각 · 같은 시각이면 id 가 가장 작은 줄)의 마지막 실패 까닭을 고르고,
 * 헬스의 `oldest_undelivered_alert_last_failure` 가 그것을 낸다. 집합은 나이와 같다(이 판이 모르는 규칙 글자의 줄도 든다).
 * 표는 전용 스키마(`oldest_undelivered_failure`).
 */
@Tag("engine")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class OldestUndeliveredAlertLastFailureEngineTest {
    private val schema = "oldest_undelivered_failure"
    private val administration: HikariDataSource = EngineSupport.dataSource(size = 2)
    private val administrationJdbc = JdbcTemplate(administration)
    private val dataSource = HikariDataSource(HikariConfig().apply {
        jdbcUrl = EngineSupport.databaseUrl + "?currentSchema=${this@OldestUndeliveredAlertLastFailureEngineTest.schema}"
        username = EngineSupport.databaseUser; password = EngineSupport.databasePassword; maximumPoolSize = 4
    })
    private val jdbc = JdbcTemplate(dataSource)
    private val store = ThresholdStore(jdbc)
    private val metricStore = MetricStore(jdbc, jdbc, jdbc)
    private val now = Instant.parse("2026-12-12T03:00:00Z")
    private val field = "oldest_undelivered_alert_last_failure"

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

    /** 보낼 표에 줄 하나를 바로 넣는다 — 생성 시각 · 까닭 · 거절 여부를 정해서. [rule] 이 이 판이 모르는 글자면 모르는 규칙의 줄 */
    private fun insertRow(eventId: String, createdAt: Instant, lastFailure: String?, rejected: Boolean = false, rule: String = ResourceRule.MEMORY.kind): Long {
        jdbc.update(
            """INSERT INTO resource_alert_outbox (event_id, alert_key, kind, severity, title, detail, server, rule, target_name, created_ms,
                                                  attempts, last_failure, last_attempt_ms, rejected_ms)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            eventId, "resource:ci-agent-158:$rule", rule, "warning", "제목", "자세히", "ci-agent-158", rule, null, createdAt.toEpochMilli(),
            if (lastFailure == null) 0 else 1, lastFailure, if (lastFailure == null) null else now.toEpochMilli(),
            if (rejected) now.toEpochMilli() else null,
        )
        return idOf(eventId)
    }

    private fun idOf(eventId: String) = jdbc.queryForObject("SELECT id FROM resource_alert_outbox WHERE event_id = ?", Long::class.java, eventId)!!

    private fun round(sender: AlertSender) = ThresholdRound(metricStore, store, ThresholdJudge(), AlertDispatcher(store, sender), store, emptySet())

    private fun health(round: ThresholdRound): Map<String, Any?> {
        val collector = MetricCollector(FakeMetricStream(), FakeMetricSink(), block = Duration.ZERO, clock = { now }).also { it.runOnce() }
        return MetricHealth(collector, { 0L }, { 0L }, { null }, { emptyMap() }, { null }, { null }, { null }, startedAt = now, thresholds = round).report(now)
    }

    @Test
    fun `가장 오래된 미발송의 마지막 실패 까닭을 상태 응답에 낸다`() {
        // 판정이 기록하는 길 그대로 — 대상(서버)이 다른 셋. 보내기 바퀴가 줄마다 다른 까닭을 남긴다
        store.judgeRound(now) {
            JudgeResult(emptyList(), listOf(
                alert("five-hours", "ci-agent-158", now.minus(Duration.ofHours(5))),
                alert("three-hours", "ci-agent-164", now.minus(Duration.ofHours(3))),
                alert("one-minute", "ci-agent-170", now.minus(Duration.ofMinutes(1))),
            ))
        }
        val reasons = mapOf(
            "five-hours" to SendOutcome.Rejected("http 422"),     // 더 오래됐지만 거절된 줄
            "three-hours" to SendOutcome.Retry("not_configured"), // 거절되지 않은 가장 오래된 줄
            "one-minute" to SendOutcome.Retry("http 503"),        // 더 새 미발송
        )
        val failing = round(object : AlertSender { override fun send(alert: ResourceAlert): SendOutcome = reasons.getValue(alert.eventId) })
        failing.dispatchOnce(now)
        val metrics = health(failing)
        assertEquals(2L, (metrics["undelivered_alerts"] as Number).toLong(), "준비: 거절된 줄 말고 둘이 남아야 한다")
        assertEquals(10_800L, (metrics["oldest_undelivered_alert_age_seconds"] as Number).toLong(), "준비: 나이는 세 시간 전 줄의 것")
        assertEquals("not_configured", metrics[field], "나이를 정한 줄(세 시간 전)의 까닭이 아니다")
    }

    @Test
    fun `거절된 줄과 더 새 줄의 까닭이 아니라 거절되지 않은 가장 오래된 줄의 까닭을 고른다`() {
        insertRow("rejected-six-hours", now.minus(Duration.ofHours(6)), "http 422", rejected = true)
        insertRow("newer-one-minute", now.minus(Duration.ofMinutes(1)), "http 503")
        insertRow("oldest-two-hours", now.minus(Duration.ofHours(2)), "ConnectException")
        insertRow("newer-ten-minutes", now.minus(Duration.ofMinutes(10)), "not_configured")
        val counts = store.alertCounts()
        assertEquals(3L, counts.undelivered, "준비: 거절되지 않은 셋")
        assertEquals(now.minus(Duration.ofHours(2)), counts.oldestUndeliveredAt, "준비: 나이는 두 시간 전 줄")
        assertEquals("ConnectException", counts.oldestUndeliveredLastFailure, "나이를 정한 줄(두 시간 전)의 까닭이 아니다")
    }

    @Test
    fun `생성 시각이 같으면 id 가 가장 작은 줄의 까닭을 고른다`() {
        val sameTime = now.minus(Duration.ofHours(1))
        val first = insertRow("first", sameTime, "http 503")
        val second = insertRow("second", sameTime, "not_configured")
        assertTrue(first < second, "준비: 먼저 넣은 줄의 id 가 작아야 한다")
        // id 가 작은 줄을 같은 id 로 다시 넣어 표 안의 물리적 자리를 뒤로 보낸다 — 읽히는 차례가 아니라 id 로 고르는지 본다
        jdbc.update("DELETE FROM resource_alert_outbox WHERE id = ?", first)
        jdbc.update(
            """INSERT INTO resource_alert_outbox (id, event_id, alert_key, kind, severity, title, detail, server, rule, created_ms, attempts, last_failure, last_attempt_ms)
               OVERRIDING SYSTEM VALUE VALUES (?,?,?,?,?,?,?,?,?,?,1,?,?)""",
            first, "first", "resource:ci-agent-158:${ResourceRule.MEMORY.kind}", ResourceRule.MEMORY.kind, "warning", "제목", "자세히", "ci-agent-158",
            ResourceRule.MEMORY.kind, sameTime.toEpochMilli(),
            "http 503", now.toEpochMilli(),
        )
        assertEquals(listOf("second", "first"), jdbc.queryForList("SELECT event_id FROM resource_alert_outbox ORDER BY ctid", String::class.java),
            "준비: id 가 큰 줄이 표에서 먼저 읽혀야 한다")
        // (created_ms, id) 부분 인덱스는 id 순으로 내주므로 정렬에 id 가 빠져도 맞게 보인다 — 이 테스트의 스키마에서만 지워 표를 차례대로 읽게 한다
        // (스키마는 테스트마다 새로 만든다. 저장소는 이미 표를 만든 뒤라 다시 만들지 않는다)
        jdbc.execute("DROP INDEX resource_alert_outbox_pending")
        assertEquals(0, jdbc.queryForObject(
            "SELECT count(*) FROM pg_indexes WHERE schemaname = ? AND tablename = 'resource_alert_outbox' AND indexdef LIKE '%created_ms%'",
            Int::class.java, schema), "준비: 생성 시각으로 줄을 내주는 인덱스가 남아 있다")
        repeat(3) {
            assertEquals("http 503", store.alertCounts().oldestUndeliveredLastFailure, "같은 시각의 두 줄 가운데 id 가 작은 줄의 까닭이 아니다")
        }
    }

    @Test
    fun `가장 오래된 미발송이 아직 시도 전이면 더 새 줄의 까닭을 빌리지 않는다`() {
        insertRow("untried-oldest", now.minus(Duration.ofHours(4)), null)
        insertRow("tried-newer", now.minus(Duration.ofMinutes(5)), "http 503")
        assertNull(store.alertCounts().oldestUndeliveredLastFailure, "시도 전인 가장 오래된 줄 대신 더 새 줄의 까닭이 실렸다")
    }

    @Test
    fun `미발송이 없으면 까닭을 고르지 않는다`() {
        assertNull(store.alertCounts().oldestUndeliveredLastFailure, "빈 표에서 까닭이 나왔다")
        insertRow("rejected-only", now.minus(Duration.ofHours(1)), "http 422", rejected = true)
        val counts = store.alertCounts()
        assertEquals(0L, counts.undelivered, "준비: 미발송 0")
        assertNull(counts.oldestUndeliveredLastFailure, "거절된 줄만 있는데 그 까닭이 나왔다")

        val accepting = round(object : AlertSender { override fun send(alert: ResourceAlert): SendOutcome = SendOutcome.Delivered })
        accepting.dispatchOnce(now)   // 거절된 줄은 다시 보내지 않는다 — 표는 그대로
        val metrics = health(accepting)
        assertEquals(1L, (metrics["rejected_alerts"] as Number).toLong(), "준비: 거절된 줄 하나")
        assertEquals("", metrics[field], "미발송이 없는데 상태 응답의 까닭이 빈 글이 아니다")
    }

    @Test
    fun `까닭과 나이는 같은 집합에서 나온다 — 이 판이 모르는 규칙 글자의 줄도 든다`() {
        // 새 판이 쓰고 보내려다 못 보낸 줄(이 판이 모르는 규칙 글자) — 이 판은 보내지도 지우지도 않고 undelivered_alerts 에 센다
        insertRow("unknown-five-hours", now.minus(Duration.ofHours(5)), "http 503", rule = "next_version_rule")
        insertRow("known-one-hour", now.minus(Duration.ofHours(1)), "not_configured")
        val counts = store.alertCounts()
        assertEquals(2L, counts.undelivered, "준비: 모르는 줄도 미발송에 든다")
        assertEquals(now.minus(Duration.ofHours(5)), counts.oldestUndeliveredAt, "준비: 나이는 모르는 규칙의 줄에서")
        assertEquals("http 503", counts.oldestUndeliveredLastFailure, "나이를 정한 줄(모르는 규칙의 줄)의 까닭이 아니다")
    }
}
