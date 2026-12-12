package xyz.junproject.observe.threshold

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import xyz.junproject.observe.collect.CollectorHealth
import xyz.junproject.observe.collect.FakeLogSink
import xyz.junproject.observe.collect.FakeLogStream
import xyz.junproject.observe.collect.LogCollector
import xyz.junproject.observe.metric.FakeMetricSink
import xyz.junproject.observe.metric.FakeMetricStream
import xyz.junproject.observe.metric.MetricCollector
import xyz.junproject.observe.metric.MetricHealth
import xyz.junproject.observe.metric.MetricSampleSource
import xyz.junproject.observe.metric.ResourceSample
import java.time.Duration
import java.time.Instant

/**
 * 알림 경로의 감시(명세 2026-12-11 alert-path-watch 2절 [observe]) — 헬스의 `metrics.oldest_undelivered_alert_age_seconds`:
 * 바퀴가 세어 둔 건수([AlertCounts])와 헬스가 묻는 시각(`report(now)`)으로 가장 오래된 미발송의 나이(초)를 낸다. 보낼 표는 가짜.
 * 실제 표에서 세는 집합(거절된 줄 빼기)은 `engine/OldestUndeliveredAlertAgeEngineTest`.
 */
class OldestUndeliveredAlertAgeTest {
    private val now = Instant.parse("2026-12-11T03:00:00Z")
    private val field = "oldest_undelivered_alert_age_seconds"

    /** 건수만 정해 돌려주는 보낼 표 — 보낼 줄은 없다(보내기 바퀴는 건수만 센다) */
    private class CountingQueue : AlertQueue {
        var counts: AlertCounts? = AlertCounts(0, 0)
        override fun pendingAlerts(limit: Int): List<QueuedAlert> = emptyList()
        override fun markDelivered(id: Long, at: Instant) {}
        override fun markRetry(id: Long, at: Instant, reason: String) {}
        override fun markRejected(id: Long, at: Instant, reason: String) {}
        override fun <T> whileHoldingDispatchLock(block: () -> T): T? = block()
        override fun alertCounts(): AlertCounts = counts ?: throw IllegalStateException("세지 못함")
        override fun pendingByTarget(perTarget: Int): List<TargetQueue> = emptyList()
    }

    private val queue = CountingQueue()
    private val noSamples = object : MetricSampleSource {
        override fun samplesMeasuredBetween(from: Instant, to: Instant): List<ResourceSample> = emptyList()
        override fun lastReceivedOfEveryServer(): Map<String, Instant> = emptyMap()
    }
    private val noStates = object : RuleStateStore {
        override fun judgeRound(now: Instant, judge: (previous: List<RuleState>) -> JudgeResult): RoundOutcome = RoundOutcome(true, 0)
    }
    private val failingSender = object : AlertSender { override fun send(alert: ResourceAlert): SendOutcome = SendOutcome.Retry("not_configured") }
    private val round = ThresholdRound(noSamples, noStates, ThresholdJudge(), AlertDispatcher(queue, failingSender), queue, emptySet())

    private val metricCollector = MetricCollector(FakeMetricStream(), FakeMetricSink(), block = Duration.ZERO, clock = { now }).also { it.runOnce() }
    private val metricHealth = MetricHealth(
        metricCollector, { 0L }, { 0L }, { null }, { emptyMap() }, { null }, { null }, { null },
        startedAt = now, thresholds = round, latestSamples = { emptyList() },
    )

    /** 보내기 한 바퀴가 [counts] 를 세어 둔 뒤 [at] 에 헬스를 묻는다 */
    private fun ageAfterRound(counts: AlertCounts?, at: Instant = now): Long {
        queue.counts = counts
        round.dispatchOnce(now)
        return age(metricHealth.report(at))
    }

    private fun age(metrics: Map<String, Any?>): Long {
        assertTrue(metrics.containsKey(field), "metrics 에 $field 칸이 없다: ${metrics.keys}")
        return (metrics[field] as Number).toLong()
    }

    @Test
    fun `가장 오래된 미발송의 나이를 상태 응답에 낸다`() {
        assertEquals(10_800L, ageAfterRound(AlertCounts(3, 0, oldestUndeliveredAt = now.minus(Duration.ofHours(3)))),
            "세 시간 전에 쌓인 미발송의 나이가 아니다")
    }

    @Test
    fun `나이는 초로 버림하고 십 분의 앞뒤를 가른다`() {
        assertEquals(0L, ageAfterRound(AlertCounts(1, 0, oldestUndeliveredAt = now)), "방금 쌓인 미발송")
        assertEquals(599L, ageAfterRound(AlertCounts(1, 0, oldestUndeliveredAt = now.minusMillis(599_999))), "599.999초는 599 로 버린다")
        assertEquals(599L, ageAfterRound(AlertCounts(1, 0, oldestUndeliveredAt = now.minusSeconds(599))))
        assertEquals(600L, ageAfterRound(AlertCounts(1, 0, oldestUndeliveredAt = now.minusSeconds(600))))
    }

    @Test
    fun `미발송이 없으면 나이는 0 이다`() {
        assertEquals(0L, ageAfterRound(AlertCounts(0, 0)))
        assertEquals(0L, ageAfterRound(AlertCounts(0, 5)), "거절된 줄만 있을 때 나이가 0 이 아니다")
    }

    @Test
    fun `미발송이 있는데 가장 이른 시각을 모르면 나이를 0 으로 내지 않고 -1 로 낸다`() {
        // 명세: 읽지 못한 값이 0(정상)으로 보이지 않게 — 기존 칸(undelivered_alerts)의 "읽지 못함" 관례 -1 과 같게
        assertEquals(-1L, ageAfterRound(AlertCounts(2, 0, oldestUndeliveredAt = null)))
    }

    @Test
    fun `건수를 아직 세지 않았거나 세지 못했으면 나이는 -1 이다`() {
        assertEquals(-1L, age(metricHealth.report(now)), "아직 한 바퀴도 돌지 않았는데 나이가 나왔다")
        assertEquals(-1L, ageAfterRound(null), "세지 못한 바퀴 뒤에 나이가 나왔다")
        assertEquals(-1L, (metricHealth.report(now)["undelivered_alerts"] as Number).toLong(), "준비: 건수도 '읽지 못함' 이어야 한다")
    }

    @Test
    fun `생성 시각이 지금보다 늦어도 나이는 음수가 되지 않는다`() {
        assertEquals(0L, ageAfterRound(AlertCounts(1, 0, oldestUndeliveredAt = now.plusSeconds(5))))
    }

    @Test
    fun `바퀴 사이에 시간이 흐르면 같은 건수로도 나이가 자란다`() {
        val counts = AlertCounts(1, 0, oldestUndeliveredAt = now.minusSeconds(590))
        assertEquals(590L, ageAfterRound(counts, at = now))
        // 바퀴는 다시 돌지 않았다 — 헬스가 묻는 시각만 뒤로
        assertEquals(620L, age(metricHealth.report(now.plusSeconds(30))), "세어 둔 시각에 나이가 멈췄다")
    }

    @Test
    fun `상태 응답의 기존 칸과 상태 코드는 그대로다`() {
        val logStream = FakeLogStream()
        val logCollector = LogCollector(logStream, FakeLogSink(), block = Duration.ZERO, clock = { now }).also { it.runOnce() }
        fun report(at: Instant) = CollectorHealth(logCollector, { logStream.unacknowledgedCount() }, { 0L }, { null }, { null }, startedAt = now,
            metrics = metricHealth).report(at)

        queue.counts = AlertCounts(0, 0)
        round.dispatchOnce(now)
        val quiet = report(now)
        queue.counts = AlertCounts(32, 1, oldestUndeliveredAt = now.minus(Duration.ofHours(3)))
        round.dispatchOnce(now)
        val backlog = report(now)

        @Suppress("UNCHECKED_CAST")
        val metrics = backlog.body["metrics"] as Map<String, Any?>
        assertEquals(BASE_METRIC_FIELDS + field + "oldest_undelivered_alert_last_failure", metrics.keys, "기존 칸이 빠졌거나 이름이 바뀌었거나 새 칸 말고 다른 칸이 생겼다")
        assertEquals(10_800L, age(metrics), "준비: 오래 쌓인 미발송이 보여야 한다")
        assertEquals(32L, (metrics["undelivered_alerts"] as Number).toLong(), "undelivered_alerts 의 뜻이 바뀌었다")
        assertEquals(1L, (metrics["rejected_alerts"] as Number).toLong(), "rejected_alerts 의 뜻이 바뀌었다")
        @Suppress("UNCHECKED_CAST")
        assertEquals("ok", (quiet.body["metrics"] as Map<String, Any?>)["status"], "준비: 미발송이 없을 때 지표 status")
        assertEquals("ok", metrics["status"], "미발송이 쌓인 것이 metrics.status 를 바꿨다")
        assertTrue(quiet.healthy, "준비: 미발송이 없을 때 HTTP 200")
        assertTrue(backlog.healthy, "미발송이 쌓인 것이 /health 의 HTTP 상태(200)를 바꿨다")
        assertEquals(quiet.body["status"], backlog.body["status"], "미발송이 쌓인 것이 로그 수집의 status 를 바꿨다")
    }

    companion object {
        /** 기준 e726243 의 `MetricHealth.report` 가 판정 · 시계 칸을 붙였을 때 내는 칸 전부 */
        val BASE_METRIC_FIELDS = setOf(
            "status", "last_loop_at", "last_stored_at", "stored_since_start", "unacknowledged", "lag", "failure",
            "dropped", "dropped_total", "skipped_other_kind", "last_received_at",
            "last_rollup_at", "last_rollup_failure", "last_rollup_failed_buckets",
            "last_retention_at", "last_retention_raw_deleted", "last_retention_rollup_deleted", "last_retention_failure",
            "last_judged_at", "last_judge_failure", "last_dispatch_failure", "undelivered_alerts", "rejected_alerts",
            "skipped_unknown_rule_alerts", "silent_judging", "clock_behind",
        )
    }
}
