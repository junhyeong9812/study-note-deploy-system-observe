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
 * 알림 경로의 감시(명세 2026-12-11 alert-path-watch 2절 "12-12 04:2x 에 고친 것") — 헬스의 `metrics.oldest_undelivered_alert_last_failure`:
 * 바퀴가 세어 둔 건수([AlertCounts])에 실린 가장 오래된 미발송 줄의 마지막 실패 까닭을 낸다. 짧은 갈래 이름이 아닌 글(주소 · 문장 · 콜론)은
 * 그대로 싣지 않는다. 보낼 표는 가짜 — 실제 표에서 어느 줄의 까닭을 고르는지는 `engine/OldestUndeliveredAlertLastFailureEngineTest`.
 */
class OldestUndeliveredAlertLastFailureTest {
    private val now = Instant.parse("2026-12-12T03:00:00Z")
    private val field = "oldest_undelivered_alert_last_failure"
    private val threeHoursAgo = now.minus(Duration.ofHours(3))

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

    /** 보내기 한 바퀴가 [counts] 를 세어 둔 뒤 헬스를 묻는다 */
    private fun metricsAfterRound(counts: AlertCounts?): Map<String, Any?> {
        queue.counts = counts
        round.dispatchOnce(now)
        return metricHealth.report(now)
    }

    private fun lastFailure(metrics: Map<String, Any?>): Any? {
        assertTrue(metrics.containsKey(field), "metrics 에 $field 칸이 없다: ${metrics.keys}")
        return metrics[field]
    }

    private fun lastFailureAfterRound(counts: AlertCounts?): Any? = lastFailure(metricsAfterRound(counts))

    private fun backlogWith(reason: String?) = AlertCounts(3, 1, oldestUndeliveredAt = threeHoursAgo, oldestUndeliveredLastFailure = reason)

    @Test
    fun `가장 오래된 미발송의 마지막 실패 까닭을 상태 응답에 낸다`() {
        assertEquals("not_configured", lastFailureAfterRound(backlogWith("not_configured")))
    }

    @Test
    fun `알려진 갈래의 까닭은 그대로 낸다`() {
        for (reason in listOf("not_configured", "http 503", "http 401", "ConnectException", "HttpTimeoutException", "OutOfMemoryError")) {
            assertEquals(reason, lastFailureAfterRound(backlogWith(reason)), "보내는 쪽이 남기는 꼴의 까닭($reason)이 바뀌어 나왔다")
        }
    }

    @Test
    fun `미발송이 없으면 까닭은 빈 글이다`() {
        assertEquals("", lastFailureAfterRound(AlertCounts(0, 0)), "빈 표에서 까닭이 빈 글이 아니다")
        assertEquals("", lastFailureAfterRound(AlertCounts(0, 5)), "거절된 줄만 있을 때 까닭이 빈 글이 아니다")
        assertEquals("", lastFailureAfterRound(AlertCounts(0, 5, oldestUndeliveredLastFailure = "http 422")),
            "미발송이 0 인데 남은 까닭(거절된 줄의 것)이 나왔다")
    }

    @Test
    fun `가장 오래된 미발송이 아직 시도 전이면 까닭은 빈 글이다`() {
        assertEquals("", lastFailureAfterRound(backlogWith(null)), "까닭이 없는(NULL) 줄에서 빈 글이 아니다")
        assertEquals("", lastFailureAfterRound(backlogWith("")), "까닭이 빈 글인 줄에서 빈 글이 아니다")
    }

    @Test
    fun `건수를 아직 세지 않았거나 세지 못했으면 까닭은 -1 이 아니라 빈 글이다`() {
        assertEquals("", lastFailure(metricHealth.report(now)), "아직 한 바퀴도 돌지 않았는데 빈 글이 아니다")
        assertEquals("", lastFailureAfterRound(null), "세지 못한 바퀴 뒤에 빈 글이 아니다")
        assertEquals(-1L, (metricHealth.report(now)["undelivered_alerts"] as Number).toLong(), "준비: 건수는 '읽지 못함'(-1) 이어야 한다")
    }

    @Test
    fun `주소 · 문장 · 콜론이 든 까닭은 그대로 싣지 않고 갈래로 줄여 낸다`() {
        // 저장된 값 → 응답에 나오면 안 되는 조각
        val leaking = mapOf(
            "https://alert.example.invalid/api/events" to listOf("https", "alert.example.invalid", "/api/events"),
            "alert.example.invalid" to listOf("alert.example.invalid"),
            "Connection refused to alert.example.invalid" to listOf("Connection refused", "alert.example.invalid"),
            "IOException: token=placeholder-secret-value" to listOf("IOException", "token", "placeholder-secret-value"),
            "alert-host:8443" to listOf("alert-host", "8443"),
            "http 503 Service Unavailable" to listOf("Service Unavailable"),
            // 낱말 하나 꼴 — 보내는 쪽이 쓰는 꼴(not_configured · http 코드 · Exception/Error 로 끝나는 예외 이름)이 아니면 원문을 싣지 않는다
            "localhost" to listOf("localhost"),
            "abc_def123" to listOf("abc_def123"),
            "secretValue123" to listOf("secretValue123"),
            "exception" to listOf("exception"),
            "Connect_Exception" to listOf("Connect_Exception"),
        )
        for ((stored, fragments) in leaking) {
            val metrics = metricsAfterRound(backlogWith(stored))
            assertEquals("other", lastFailure(metrics), "짧은 갈래 이름이 아닌 까닭($stored)이 'other' 로 줄지 않았다")
            val response = metrics.toString()
            for (fragment in fragments) {
                assertFalse(response.contains(fragment), "저장된 까닭($stored)의 조각 '$fragment' 이 상태 응답에 그대로 나왔다")
            }
        }
    }

    @Test
    fun `까닭 칸이 더해져도 상태 응답의 기존 칸 · status · HTTP 상태는 그대로다`() {
        val logStream = FakeLogStream()
        val logCollector = LogCollector(logStream, FakeLogSink(), block = Duration.ZERO, clock = { now }).also { it.runOnce() }
        fun report() = CollectorHealth(logCollector, { logStream.unacknowledgedCount() }, { 0L }, { null }, { null }, startedAt = now,
            metrics = metricHealth).report(now)

        queue.counts = backlogWith(null)
        round.dispatchOnce(now)
        val withoutReason = report()
        queue.counts = backlogWith("Connection refused to alert.example.invalid")
        round.dispatchOnce(now)
        val withReason = report()

        @Suppress("UNCHECKED_CAST")
        val before = withoutReason.body["metrics"] as Map<String, Any?>
        @Suppress("UNCHECKED_CAST")
        val after = withReason.body["metrics"] as Map<String, Any?>
        assertEquals(OldestUndeliveredAlertAgeTest.BASE_METRIC_FIELDS + "oldest_undelivered_alert_age_seconds" + field, after.keys,
            "기존 칸이 빠졌거나 이름이 바뀌었거나 새 칸 말고 다른 칸이 생겼다")
        assertEquals("", before[field], "준비: 시도 전이면 빈 글")
        assertEquals("other", after[field], "준비: 문장인 까닭은 갈래로")
        assertEquals(before - field, after - field, "까닭이 다른 칸의 값을 바꿨다")
        assertEquals("ok", after["status"], "까닭이 metrics.status 를 바꿨다")
        assertEquals(withoutReason.body - "metrics", withReason.body - "metrics", "까닭이 응답의 다른 칸을 바꿨다")
        assertTrue(withReason.healthy, "까닭이 /health 의 HTTP 상태(200)를 바꿨다")
    }
}
