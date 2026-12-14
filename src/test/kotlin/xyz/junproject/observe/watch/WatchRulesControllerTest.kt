package xyz.junproject.observe.watch

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.springframework.dao.DataAccessResourceFailureException
import org.springframework.dao.QueryTimeoutException
import org.springframework.http.ResponseEntity
import org.springframework.jdbc.UncategorizedSQLException
import org.springframework.mock.web.MockHttpServletRequest
import tools.jackson.databind.json.JsonMapper
import xyz.junproject.observe.logalert.LogAlertRound
import xyz.junproject.observe.logalert.LogAlertSettings
import xyz.junproject.observe.logalert.LogJudgeResult
import xyz.junproject.observe.logalert.LogReceipts
import xyz.junproject.observe.logalert.LogPattern
import xyz.junproject.observe.logalert.LogPatternSettings
import xyz.junproject.observe.logalert.LogRuleState
import xyz.junproject.observe.logalert.LogRuleStateStore
import xyz.junproject.observe.logalert.LogSilentJudge
import xyz.junproject.observe.logalert.LogSilentStatus
import xyz.junproject.observe.logalert.WatchedService
import xyz.junproject.observe.threshold.AlertSeverity
import xyz.junproject.observe.threshold.LogRule
import xyz.junproject.observe.threshold.ResourceThresholds
import xyz.junproject.observe.threshold.RoundOutcome
import java.sql.SQLException
import java.time.Duration
import java.time.Instant

/**
 * 걸려 있는 감시 규칙 `GET /watch/rules` — 명세(traffic-map-flow task 03a)와 README "걸려 있는 감시 규칙"의 표가 기대값의 출처.
 * 상태 읽기는 가짜([FakeLogSilentStatus]) — 응답의 꼴 · 차례 · 값과 로그 표를 읽는가를 본다(실제 DB 를 거친 것은 `engine/WatchRulesEngineTest`).
 * 판정이 지금 도는가는 실제 [LogAlertRound] 에 가짜 저장소를 붙여 문([gateOpen])을 열고 닫으며 본다.
 */
class WatchRulesControllerTest {
    private class FakeLogSilentStatus : LogSilentStatus {
        var states: List<LogRuleState> = emptyList()
        var lastReceivedByService: Map<String, Instant?> = emptyMap()
        var lastReceivedAny: Instant? = null
        var failure: RuntimeException? = null
        var statesCalls = 0
        val lastReceivedAsked = mutableListOf<List<String>>()
        var lastReceivedAnyCalls = 0
        val touched get() = statesCalls + lastReceivedAsked.size + lastReceivedAnyCalls

        override fun committedStates(): List<LogRuleState> { statesCalls++; failure?.let { throw it }; return states }
        override fun lastReceivedOf(services: Collection<String>): Map<String, Instant?> {
            lastReceivedAsked += services.toList(); failure?.let { throw it }
            return services.associateWith { lastReceivedByService[it] }
        }
        override fun lastReceivedOfAny(): Instant? { lastReceivedAnyCalls++; failure?.let { throw it }; return lastReceivedAny }
    }

    /** 모든 칸을 기본값과 다르게(서로도 다르게) — 응답의 값이 이 객체에서 왔는지 칸마다 가려진다 */
    private val customThresholds = ResourceThresholds(
        diskWarningPct = 81.5, diskCriticalPct = 93.5, diskResolveMarginPct = 4.5, diskConsecutive = 4, diskRecent = Duration.ofMinutes(7),
        memoryPct = 77.5, memoryFor = Duration.ofMinutes(6), memoryResolvePct = 71.5, memoryResolveFor = Duration.ofMinutes(8),
        cpuPct = 66.5, cpuFor = Duration.ofMinutes(9), cpuResolvePct = 55.5, cpuResolveFor = Duration.ofMinutes(11),
        restartIncrease = 5, restartWindow = Duration.ofMinutes(13), silentAfter = Duration.ofMinutes(4),
        remindEvery = Duration.ofHours(2), sampleInterval = Duration.ofSeconds(20),
    )

    private val watchedSettings = LogAlertSettings(
        listOf(
            WatchedService("zeta", "ci-agent-158", Duration.ofMinutes(7)),
            WatchedService("alpha", "ci-agent-9", Duration.ofMinutes(11)),
            WatchedService("mid", "ci-agent-164", Duration.ofMinutes(13)),
        ),
        Duration.ofMinutes(17), emptyList(),
    )
    private val emptyLogSettings = LogAlertSettings(emptyList(), null, emptyList())

    private val patternSettings = LogPatternSettings(listOf(
        LogPattern("needle_rule", "backend", AlertSeverity.WARNING, "NEEDLE-XYZ-123"),
        LogPattern("second_rule", "front", AlertSeverity.CRITICAL, "ANOTHER-NEEDLE-456"),
    ), emptyList())
    private val emptyPatternSettings = LogPatternSettings(emptyList(), emptyList())

    private val status = FakeLogSilentStatus()

    /** 판정의 문 — 열려 있으면 판정 바퀴가 실제로 판정한다 */
    private var gateOpen = false
    private val judgingStore = object : LogRuleStateStore {
        override fun judgeRound(now: Instant, judge: (previous: List<LogRuleState>) -> LogJudgeResult) = RoundOutcome(true, 0)
    }
    private val receipts = object : LogReceipts {
        override fun lastReceived(services: Collection<String>): Map<String, Instant?> = services.associateWith { null }
        override fun lastReceivedAny(): Instant? = null
        override fun silentServers(): Set<String> = emptySet()
    }
    private fun round(logSettings: LogAlertSettings = watchedSettings) =
        LogAlertRound(logSettings, judgingStore, receipts, LogSilentJudge(logSettings)) { gateOpen }
    private val json = JsonMapper.builder().build()

    private fun controller(
        thresholds: ResourceThresholds = customThresholds, logSettings: LogAlertSettings = watchedSettings,
        patterns: LogPatternSettings = patternSettings, secret: String = "the-secret", logAlertRound: LogAlertRound = round(logSettings),
    ) = WatchRulesController(thresholds, logSettings, patterns, status, logAlertRound, secret)

    private fun request(secret: String? = "the-secret") =
        MockHttpServletRequest("GET", "/watch/rules").apply { if (secret != null) addHeader("X-Observe-Secret", secret) }

    @Suppress("UNCHECKED_CAST")
    private fun data(response: ResponseEntity<out Any>): Map<String, Any?> {
        assertEquals(200, response.statusCode.value(), "${response.body}")
        val body = response.body as Map<String, Any?>
        assertEquals(setOf("success", "data"), body.keys, "최상위 칸")
        assertEquals(true, body["success"])
        val data = body["data"] as Map<String, Any?>
        assertEquals(setOf("resource_rules", "log_silent", "log_patterns"), data.keys, "data 의 칸")
        return data
    }

    @Suppress("UNCHECKED_CAST")
    private fun Map<String, Any?>.child(key: String) = this[key] as Map<String, Any?>

    @Suppress("UNCHECKED_CAST")
    private fun Map<String, Any?>.rows(key: String) = this[key] as List<Map<String, Any?>>

    private fun number(value: Any?) = (value as Number).toDouble()

    // ── 걸려 있는 자원 규칙과 수치를 낸다 ─────────────────

    @Test
    fun `걸려 있는 자원 규칙과 수치를 낸다`() {
        val resource = data(controller().rules(request())).child("resource_rules")
        assertEquals(setOf("remind_every_ms", "sample_interval_ms", "rules"), resource.keys)
        assertEquals(customThresholds.remindEvery.toMillis(), (resource["remind_every_ms"] as Number).toLong())
        assertEquals(customThresholds.sampleInterval.toMillis(), (resource["sample_interval_ms"] as Number).toLong())

        val rules = resource.rows("rules")
        assertEquals(listOf("disk_warning", "disk_critical", "memory", "cpu", "restarts", "silent"), rules.map { it["rule"] }, "규칙의 차례")
        val byRule = rules.associateBy { it["rule"] }
        val diskKeys = setOf("rule", "scope", "threshold_pct", "resolve_margin_pct", "consecutive", "recent_ms")
        val sustainedKeys = setOf("rule", "scope", "threshold_pct", "for_ms", "resolve_pct", "resolve_for_ms")
        assertEquals(diskKeys, byRule.getValue("disk_warning").keys)
        assertEquals(diskKeys, byRule.getValue("disk_critical").keys)
        assertEquals(sustainedKeys, byRule.getValue("memory").keys)
        assertEquals(sustainedKeys, byRule.getValue("cpu").keys)
        assertEquals(setOf("rule", "scope", "increase", "window_ms"), byRule.getValue("restarts").keys)
        assertEquals(setOf("rule", "scope", "after_ms"), byRule.getValue("silent").keys)

        assertEquals(mapOf("disk_warning" to "server", "disk_critical" to "server", "memory" to "server", "cpu" to "server",
            "restarts" to "container", "silent" to "server"), rules.associate { it["rule"] to it["scope"] }, "scope 는 restarts 만 container")

        with(customThresholds) {
            val expected = mapOf(
                "disk_warning" to mapOf("threshold_pct" to diskWarningPct, "resolve_margin_pct" to diskResolveMarginPct,
                    "consecutive" to diskConsecutive.toDouble(), "recent_ms" to diskRecent.toMillis().toDouble()),
                "disk_critical" to mapOf("threshold_pct" to diskCriticalPct, "resolve_margin_pct" to diskResolveMarginPct,
                    "consecutive" to diskConsecutive.toDouble(), "recent_ms" to diskRecent.toMillis().toDouble()),
                "memory" to mapOf("threshold_pct" to memoryPct, "for_ms" to memoryFor.toMillis().toDouble(),
                    "resolve_pct" to memoryResolvePct, "resolve_for_ms" to memoryResolveFor.toMillis().toDouble()),
                "cpu" to mapOf("threshold_pct" to cpuPct, "for_ms" to cpuFor.toMillis().toDouble(),
                    "resolve_pct" to cpuResolvePct, "resolve_for_ms" to cpuResolveFor.toMillis().toDouble()),
                "restarts" to mapOf("increase" to restartIncrease.toDouble(), "window_ms" to restartWindow.toMillis().toDouble()),
                "silent" to mapOf("after_ms" to silentAfter.toMillis().toDouble()),
            )
            for ((rule, values) in expected) for ((key, value) in values) {
                assertEquals(value, number(byRule.getValue(rule)[key]), "$rule.$key")
            }
        }
    }

    @Test
    fun `걸려 있는 자원 규칙과 수치를 낸다 - 설정이 없으면 판정의 기본값이 나온다`() {
        val defaults = ResourceThresholds()
        val rules = data(controller(thresholds = defaults).rules(request())).child("resource_rules").rows("rules").associateBy { it["rule"] }
        assertEquals(defaults.diskWarningPct, number(rules.getValue("disk_warning")["threshold_pct"]))
        assertEquals(defaults.memoryPct, number(rules.getValue("memory")["threshold_pct"]))
        assertEquals(defaults.restartIncrease.toDouble(), number(rules.getValue("restarts")["increase"]))
        assertEquals(defaults.silentAfter.toMillis().toDouble(), number(rules.getValue("silent")["after_ms"]))
    }

    @Test
    fun `걸려 있는 자원 규칙과 수치를 낸다 - 비밀값이 없거나 틀리면 401 이고 상태를 읽지 않는다`() {
        val unauthorized = mapOf("success" to false, "error" to mapOf("code" to "unauthorized"))
        for (secret in listOf(null, "wrong", "", "the-secret ")) {
            val response = controller().rules(request(secret))
            assertEquals(401, response.statusCode.value(), "secret=$secret ${response.body}")
            assertEquals(unauthorized, response.body)
        }
        assertEquals(0, status.touched, "인증 전에 상태를 읽었다")
        // 서버의 비밀값이 비면 빈 머리글 · 없는 머리글 모두 거절
        val unconfigured = controller(secret = "")
        assertEquals(401, unconfigured.rules(request("")).statusCode.value())
        assertEquals(401, unconfigured.rules(request(null)).statusCode.value())
        assertEquals(0, status.touched)
        // 대조: 맞는 비밀값이면 상태를 읽는다(위의 0 이 세는 장치의 고장이 아니다)
        assertEquals(200, controller().rules(request()).statusCode.value())
        assertTrue(status.touched > 0)
    }

    @Test
    fun `걸려 있는 자원 규칙과 수치를 낸다 - DB 실패는 503 시간 초과는 504 이고 몸에 설정과 패턴이 없다`() {
        val cases = listOf(
            DataAccessResourceFailureException("Connection to postgres:5432 refused — NEEDLE-XYZ-123 zeta") to (503 to "query_failed"),
            QueryTimeoutException("canceling statement due to statement timeout — NEEDLE-XYZ-123") to (504 to "query_timeout"),
            UncategorizedSQLException("lastReceived", "SELECT", SQLException("canceling statement due to statement timeout", "57014"))
                to (504 to "query_timeout"),
        )
        for ((failure, expected) in cases) {
            status.failure = failure
            val response = controller().rules(request())
            assertEquals(expected.first, response.statusCode.value(), "${failure.javaClass.simpleName}: ${response.body}")
            assertEquals(mapOf("success" to false, "error" to mapOf("code" to expected.second)), response.body)
            val text = json.writeValueAsString(response.body)
            for (secretText in listOf("NEEDLE-XYZ-123", "ANOTHER-NEEDLE-456", "zeta", "ci-agent-158", "540000")) {
                assertFalse(text.contains(secretText), "오류의 몸에 $secretText 가 실렸다: $text")
            }
        }
    }

    // ── 로그 무소식 감시의 대상과 상태를 낸다 ──────────────

    @Test
    fun `로그 무소식 감시의 대상과 상태를 낸다`() {
        val since = Instant.parse("2026-12-14T09:30:00.250Z")
        val staleSince = Instant.parse("2026-12-13T01:00:00.111Z")
        val allSince = Instant.parse("2026-12-14T08:00:00.500Z")
        status.states = listOf(
            // zeta 의 줄은 없다 — 상태를 모른다
            LogRuleState("alpha", LogRule.SILENT, false, staleSince, null, null),        // 발화 아님 — 남아 있는 since 는 내지 않는다
            LogRuleState("mid", LogRule.SILENT, true, since, since, null),               // 발화 중
            LogRuleState("zeta", LogRule.SILENT_ALL, true, staleSince, null, null),      // 규칙이 다른 줄 — zeta 의 상태가 아니다
            LogRuleState("ghost", LogRule.SILENT, true, staleSince, null, null),         // 설정에 없는 서비스
            LogRuleState(LogSilentJudge.ALL_SERVICES, LogRule.SILENT_ALL, true, allSince, allSince, null),
        )
        val alphaLast = Instant.parse("2026-12-14T10:00:00.123Z")
        val midLast = Instant.parse("2026-12-14T09:00:00.456Z")
        val anyLast = Instant.parse("2026-12-14T10:05:00.789Z")
        status.lastReceivedByService = mapOf("alpha" to alphaLast, "mid" to midLast, "zeta" to null)
        status.lastReceivedAny = anyLast

        val logSilent = data(controller().rules(request())).child("log_silent")
        assertEquals(setOf("judging", "last_judged_at", "services", "all"), logSilent.keys)
        val services = logSilent.rows("services")
        assertEquals(listOf("zeta", "alpha", "mid"), services.map { it["service"] }, "설정의 차례")
        for (row in services) assertEquals(setOf("service", "server", "threshold_ms", "firing", "since", "last_received_at"), row.keys)
        val byService = services.associateBy { it["service"] }

        val zeta = byService.getValue("zeta")
        assertEquals("ci-agent-158", zeta["server"])
        assertEquals(Duration.ofMinutes(7).toMillis(), (zeta["threshold_ms"] as Number).toLong())
        assertTrue(zeta.containsKey("firing") && zeta["firing"] == null, "상태 줄이 없으면 firing 은 null(false 가 아니다): $zeta")
        assertNull(zeta["since"])
        assertNull(zeta["last_received_at"], "로그가 없으면 null")

        val alpha = byService.getValue("alpha")
        assertEquals("ci-agent-9", alpha["server"])
        assertEquals(Duration.ofMinutes(11).toMillis(), (alpha["threshold_ms"] as Number).toLong())
        assertEquals(false, alpha["firing"])
        assertNull(alpha["since"], "발화 중이 아니면 since 는 null")
        assertEquals(alphaLast.toString(), alpha["last_received_at"])

        val mid = byService.getValue("mid")
        assertEquals("ci-agent-164", mid["server"])
        assertEquals(Duration.ofMinutes(13).toMillis(), (mid["threshold_ms"] as Number).toLong())
        assertEquals(true, mid["firing"])
        assertEquals(since.toString(), mid["since"])
        assertEquals(midLast.toString(), mid["last_received_at"])

        val all = logSilent.child("all")
        assertEquals(setOf("threshold_ms", "firing", "since", "last_received_at"), all.keys)
        assertEquals(Duration.ofMinutes(17).toMillis(), (all["threshold_ms"] as Number).toLong())
        assertEquals(true, all["firing"])
        assertEquals(allSince.toString(), all["since"])
        assertEquals(anyLast.toString(), all["last_received_at"])

        assertEquals(listOf(listOf("zeta", "alpha", "mid")), status.lastReceivedAsked, "마지막 수신은 설정의 서비스만 묻는다")
    }

    @Test
    fun `로그 무소식 감시의 대상과 상태를 낸다 - 전체 감시의 상태 줄이 없으면 firing 은 null 이다`() {
        status.states = listOf(LogRuleState("zeta", LogRule.SILENT, false, null, null, null))
        val all = data(controller().rules(request())).child("log_silent").child("all")
        assertTrue(all.containsKey("firing") && all["firing"] == null, "$all")
        assertNull(all["since"])
        assertNull(all["last_received_at"])
    }

    @Test
    fun `로그 무소식 감시의 대상과 상태를 낸다 - 판정이 보류 중이면 judging 은 false 이고 상태 줄의 firing 은 마지막 판정의 값 그대로다`() {
        status.states = listOf(LogRuleState("zeta", LogRule.SILENT, false, null, null, null))
        val opened = Instant.parse("2026-12-14T10:00:00.250Z")
        val held = Instant.parse("2026-12-14T10:05:00.750Z")
        val oneRound = round()

        // 뜬 뒤 한 번도 판정하지 않았다 — 보류 중에 앞 상태를 다시 쓴 바퀴는 판정으로 세지 않는다
        oneRound.judgeOnce(held)
        val beforeAny = data(controller(logAlertRound = oneRound).rules(request())).child("log_silent")
        assertEquals(false, beforeAny["judging"])
        assertTrue(beforeAny.containsKey("last_judged_at") && beforeAny["last_judged_at"] == null, "$beforeAny")
        assertEquals(false, beforeAny.rows("services").first { it["service"] == "zeta" }["firing"], "상태 줄의 값은 그대로 나온다")

        // 문이 열려 한 번 판정한 뒤 다시 보류
        gateOpen = true
        oneRound.judgeOnce(opened)
        gateOpen = false
        oneRound.judgeOnce(held)
        val logSilent = data(controller(logAlertRound = oneRound).rules(request())).child("log_silent")
        assertEquals(false, logSilent["judging"], "보류 중인데 판정 중으로 보인다: $logSilent")
        assertEquals(opened.toString(), logSilent["last_judged_at"], "마지막으로 실제 판정한 시각(보류 바퀴의 시각이 아니다)")
        assertEquals(false, logSilent.rows("services").first { it["service"] == "zeta" }["firing"])
        // 대조: 헬스의 시각은 보류 바퀴도 센다 — 위의 값이 그것과 다른 출처다
        assertEquals(held.toString(), oneRound.health(held)["last_judged_at"])
    }

    @Test
    fun `로그 무소식 감시의 대상과 상태를 낸다 - 판정이 돌면 judging 은 true 이고 last_judged_at 은 그 판정의 시각이다`() {
        gateOpen = true
        val judgedAt = Instant.parse("2026-12-14T11:00:00.125Z")
        val oneRound = round().also { it.judgeOnce(judgedAt) }
        val logSilent = data(controller(logAlertRound = oneRound).rules(request())).child("log_silent")
        assertEquals(true, logSilent["judging"])
        assertEquals(judgedAt.toString(), logSilent["last_judged_at"])
    }

    // ── 글자 규칙의 글자는 싣지 않는다 ──────────────────

    @Test
    fun `글자 규칙의 글자는 싣지 않는다`() {
        val response = controller().rules(request())
        val patterns = data(response).rows("log_patterns")
        assertEquals(listOf(
            mapOf("name" to "needle_rule", "service" to "backend", "severity" to "warning"),
            mapOf("name" to "second_rule", "service" to "front", "severity" to "critical"),
        ), patterns, "칸은 정확히 {name, service, severity}, 설정의 차례")
        val text = json.writeValueAsString(response.body)
        assertFalse(text.contains("NEEDLE-XYZ-123"), "응답에 패턴의 글자가 있다: $text")
        assertFalse(text.contains("ANOTHER-NEEDLE-456"), "응답에 패턴의 글자가 있다: $text")
        // 대조: 같은 글자 검색이 설정을 글자로 만든 것에서는 찾는다
        assertTrue(json.writeValueAsString(patternSettings).contains("NEEDLE-XYZ-123"))
    }

    // ── 감시하지 않는 것은 빈 목록이다 ──────────────────

    @Test
    fun `감시하지 않는 것은 빈 목록이다`() {
        val data = data(controller(logSettings = emptyLogSettings, patterns = emptyPatternSettings).rules(request()))
        val logSilent = data.child("log_silent")
        assertEquals(emptyList<Any>(), logSilent["services"])
        assertTrue(logSilent.containsKey("all") && logSilent["all"] == null, "all 은 null(빈 객체가 아니다): $logSilent")
        assertEquals(emptyList<Any>(), data["log_patterns"])
        assertEquals(0, status.touched, "감시하지 않는데 로그 표 · 상태 표를 읽었다")
        assertEquals(6, data.child("resource_rules").rows("rules").size, "자원 규칙은 늘 나온다")

        // 대조: 감시하는 것이 있으면 읽는다
        controller().rules(request())
        assertTrue(status.touched >= 1, "설정이 있는데 읽지 않았다 — 0 을 센 장치가 부름을 세지 못한다")
    }

    @Test
    fun `감시하지 않는 것은 빈 목록이다 - 무소식 감시가 꺼져 있으면 judging 은 false 이고 last_judged_at 은 null 이다`() {
        gateOpen = true   // 문이 열려 있어도 판정이 돌지 않는다
        val offRound = round(emptyLogSettings).also { it.judgeOnce(Instant.parse("2026-12-14T11:00:00Z")) }
        val logSilent = data(controller(logSettings = emptyLogSettings, logAlertRound = offRound).rules(request())).child("log_silent")
        assertEquals(setOf("judging", "last_judged_at", "services", "all"), logSilent.keys)
        assertEquals(false, logSilent["judging"])
        assertTrue(logSilent.containsKey("last_judged_at") && logSilent["last_judged_at"] == null, "$logSilent")
        assertEquals(0, status.touched)
    }

    @Test
    fun `감시하지 않는 것은 빈 목록이다 - 전체만 감시하면 services 만 비고 서비스만 감시하면 all 만 null 이다`() {
        val allOnly = data(controller(logSettings = LogAlertSettings(emptyList(), Duration.ofMinutes(17), emptyList())).rules(request())).child("log_silent")
        assertEquals(emptyList<Any>(), allOnly["services"])
        assertEquals(Duration.ofMinutes(17).toMillis(), (allOnly.child("all")["threshold_ms"] as Number).toLong())

        val servicesOnly = data(controller(logSettings = LogAlertSettings(watchedSettings.services, null, emptyList())).rules(request())).child("log_silent")
        assertEquals(listOf("zeta", "alpha", "mid"), servicesOnly.rows("services").map { it["service"] })
        assertTrue(servicesOnly.containsKey("all") && servicesOnly["all"] == null, "$servicesOnly")
    }
}
