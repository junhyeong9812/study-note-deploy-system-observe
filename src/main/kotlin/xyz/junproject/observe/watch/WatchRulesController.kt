package xyz.junproject.observe.watch

import jakarta.servlet.http.HttpServletRequest
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.dao.DataAccessException
import org.springframework.dao.QueryTimeoutException
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.RestController
import xyz.junproject.observe.logalert.LogAlertRound
import xyz.junproject.observe.logalert.LogAlertSettings
import xyz.junproject.observe.logalert.LogPatternSettings
import xyz.junproject.observe.logalert.LogRuleState
import xyz.junproject.observe.logalert.LogSilentJudge
import xyz.junproject.observe.logalert.LogSilentStatus
import xyz.junproject.observe.threshold.LogRule
import xyz.junproject.observe.threshold.ResourceRule
import xyz.junproject.observe.threshold.ResourceThresholds
import java.security.MessageDigest
import java.sql.SQLException
import java.time.Instant

/**
 * 걸려 있는 감시 규칙 `GET /watch/rules` — 판정이 지금 쓰는 값을 그대로 보인다(기본값으로 판정 중이면 그 기본값). 봉투 · 인증 · 오류는 지표 조회와 같다:
 * `X-Observe-Secret`(설정이 비면 전부 거절, 비교는 상수 시간) · 401 `unauthorized` · DB 오류 503 `query_failed` · 시간 초과 504 `query_timeout`.
 * 조건(입력)은 없다.
 *
 * 응답 `data`: `{resource_rules, log_silent, log_patterns}` — 칸의 뜻은 README "걸려 있는 감시 규칙".
 * - `resource_rules`: 자원 규칙의 수치([ResourceThresholds]). 규칙 글자 `rule` 은 `GET /metrics/latest` 의 `firing[].rule` 과 같다 — 발화 여부는 그쪽에서.
 * - `log_silent`: 로그 무수신 감시([LogAlertSettings])의 대상과 지금 상태(커밋된 `log_rule_state` · 마지막 로그는 로그 표에서 이 요청 때 읽는다).
 *   판정이 지금 도는가(`judging` · `last_judged_at`)는 이 자리의 판정([LogAlertRound])에서 — 보류 중이면 상태 줄은 마지막 판정의 값이다.
 *   감시가 꺼져 있으면 DB 를 읽지 않는다.
 * - `log_patterns`: 글자 규칙([LogPatternSettings])의 이름 · 서비스 · 세기만 — **찾는 글자는 싣지 않는다**.
 */
@RestController
class WatchRulesController(
    private val thresholds: ResourceThresholds,
    private val logAlertSettings: LogAlertSettings,
    private val logPatternSettings: LogPatternSettings,
    private val logSilentStatus: LogSilentStatus,
    private val logAlertRound: LogAlertRound,
    @Value("\${observe.secret:}") private val secret: String,
) {
    private val log = LoggerFactory.getLogger("observe")

    // 인증 · DB 오류의 꼴은 지표 조회([xyz.junproject.observe.metric.MetricController])와 같다
    private fun authorized(request: HttpServletRequest): Boolean {
        val provided = request.getHeader("X-Observe-Secret") ?: return false
        return secret.isNotBlank() && MessageDigest.isEqual(provided.toByteArray(), secret.toByteArray())
    }

    @GetMapping("/watch/rules")
    fun rules(request: HttpServletRequest): ResponseEntity<out Any> {
        if (!authorized(request)) return ResponseEntity.status(401).body(mapOf("success" to false, "error" to mapOf("code" to "unauthorized")))
        return try {
            ResponseEntity.ok(mapOf("success" to true, "data" to mapOf(
                "resource_rules" to resourceRules(),
                "log_silent" to logSilent(),
                "log_patterns" to logPatternSettings.patterns.map { mapOf("name" to it.name, "service" to it.service, "severity" to it.severity.wireName) },
            )))
        } catch (error: DataAccessException) {
            val timedOut = error is QueryTimeoutException ||
                generateSequence<Throwable>(error) { it.cause }.any { it is SQLException && it.sqlState == QUERY_CANCELED }
            // 종류 이름만 — 드라이버 문구에 서비스 이름 등 질의의 값이 실릴 수 있다
            log.error("observe:observe:watch rules failed{}: {}", if (timedOut) " (timeout)" else "", error.javaClass.simpleName)
            val (status, code) = if (timedOut) 504 to "query_timeout" else 503 to "query_failed"
            ResponseEntity.status(status).body(mapOf("success" to false, "error" to mapOf("code" to code)))
        }
    }

    /** 규칙마다 그 판정이 쓰는 수치 — 시간은 밀리초(`_ms`), 비율은 퍼센트(`_pct`) */
    private fun resourceRules(): Map<String, Any?> = with(thresholds) {
        fun disk(rule: ResourceRule, thresholdPct: Double) = mapOf(
            "rule" to rule.wireName, "scope" to SERVER, "threshold_pct" to thresholdPct, "resolve_margin_pct" to diskResolveMarginPct,
            "consecutive" to diskConsecutive, "recent_ms" to diskRecent.toMillis(),
        )
        mapOf(
            "remind_every_ms" to remindEvery.toMillis(),
            "sample_interval_ms" to sampleInterval.toMillis(),
            "rules" to listOf(
                disk(ResourceRule.DISK_WARNING, diskWarningPct),
                disk(ResourceRule.DISK_CRITICAL, diskCriticalPct),
                mapOf("rule" to ResourceRule.MEMORY.wireName, "scope" to SERVER, "threshold_pct" to memoryPct, "for_ms" to memoryFor.toMillis(),
                    "resolve_pct" to memoryResolvePct, "resolve_for_ms" to memoryResolveFor.toMillis()),
                mapOf("rule" to ResourceRule.CPU.wireName, "scope" to SERVER, "threshold_pct" to cpuPct, "for_ms" to cpuFor.toMillis(),
                    "resolve_pct" to cpuResolvePct, "resolve_for_ms" to cpuResolveFor.toMillis()),
                mapOf("rule" to ResourceRule.RESTARTS.wireName, "scope" to CONTAINER, "increase" to restartIncrease, "window_ms" to restartWindow.toMillis()),
                mapOf("rule" to ResourceRule.SILENT.wireName, "scope" to SERVER, "after_ms" to silentAfter.toMillis()),
            ),
        )
    }

    /**
     * 무수신 감시의 대상(설정의 차례)과 상태 — 상태 줄이 없으면 `firing` 은 null. `judging` 이 false 면(보류) 상태 줄은 마지막 판정의 값이다.
     * 감시가 꺼져 있으면 판정이 돌지 않으므로 `judging` false · `last_judged_at` null
     */
    private fun logSilent(): Map<String, Any?> {
        if (!logAlertSettings.enabled) return mapOf("judging" to false, "last_judged_at" to null, "services" to emptyList<Any>(), "all" to null)
        val judging = logAlertRound.judgingNow(Instant.now())
        val lastJudgedAt = logAlertRound.lastOpenJudgedAt
        val states = logSilentStatus.committedStates()
        fun stateOf(service: String, rule: LogRule) = states.firstOrNull { it.service == service && it.rule == rule }
        val lastReceived = logSilentStatus.lastReceivedOf(logAlertSettings.services.map { it.service })
        val services = logAlertSettings.services.map { watched ->
            mapOf("service" to watched.service, "server" to watched.server, "threshold_ms" to watched.threshold.toMillis()) +
                status(stateOf(watched.service, LogRule.SILENT), lastReceived[watched.service])
        }
        val all = logAlertSettings.allThreshold?.let { threshold ->
            mapOf("threshold_ms" to threshold.toMillis()) + status(stateOf(LogSilentJudge.ALL_SERVICES, LogRule.SILENT_ALL), logSilentStatus.lastReceivedOfAny())
        }
        return mapOf("judging" to judging, "last_judged_at" to lastJudgedAt?.toString(), "services" to services, "all" to all)
    }

    private fun status(state: LogRuleState?, lastReceivedAt: Instant?): Map<String, Any?> = mapOf(
        "firing" to state?.firing,
        "since" to state?.takeIf { it.firing }?.since?.toString(),
        "last_received_at" to lastReceivedAt?.toString(),
    )

    private companion object {
        const val QUERY_CANCELED = "57014"   // PostgreSQL: statement_timeout 으로 끊김
        const val SERVER = "server"
        const val CONTAINER = "container"
    }
}
