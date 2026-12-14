package xyz.junproject.observe.engine

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.core.env.Environment
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler
import org.springframework.test.annotation.DirtiesContext
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import tools.jackson.databind.json.JsonMapper
import xyz.junproject.observe.log.LogEntry
import xyz.junproject.observe.log.LogStore
import xyz.junproject.observe.log.StreamId
import xyz.junproject.observe.logalert.LogAlertRound
import xyz.junproject.observe.logalert.LogAlertStore
import xyz.junproject.observe.logalert.LogPatternSettings
import xyz.junproject.observe.threshold.ResourceThresholds
import xyz.junproject.observe.threshold.ThresholdJudge
import xyz.junproject.observe.threshold.ThresholdRound
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.TimeUnit

/**
 * 실제 앱(Spring 컨텍스트 전체 + 실제 PostgreSQL · Redis + 실제 HTTP) — 걸려 있는 감시 규칙 `GET /watch/rules`:
 * 설정한 자원 규칙의 수치가 판정이 쓰는 값과 같은 출처에서 나온다 · 로그 무소식 감시의 상태 · 마지막 수신이 실제 상태 표 · 로그 표에서 나온다 ·
 * 글자 규칙의 글자는 응답 어디에도 없다 · 이 조회가 기존 응답과 표를 바꾸지 않는다. 표는 전용 스키마(`watch_rules`).
 * 판정은 뜬 직후 한 바퀴만 돌고(주기 1시간) 무소식 판정은 보류(warm-up 1시간) — 테스트가 넣은 상태 줄을 판정이 덮지 않게.
 * 끝나면 예약 실행을 먼저 멈추고 스키마를 지운다(도는 판정과 `DROP SCHEMA` 가 서로 기다리지 않게).
 */
@Tag("engine")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@DirtiesContext
class WatchRulesEngineTest {
    @Autowired private lateinit var environment: Environment
    @Autowired private lateinit var scheduler: ThreadPoolTaskScheduler
    @Autowired private lateinit var thresholdRound: ThresholdRound
    @Autowired private lateinit var logAlertStore: LogAlertStore
    @Autowired private lateinit var logAlertRound: LogAlertRound
    @Autowired private lateinit var patternSettings: LogPatternSettings

    private val http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()
    private val json = JsonMapper.builder().build()
    private val base get() = "http://127.0.0.1:${environment.getProperty("local.server.port")}"

    private val testPool = HikariDataSource(HikariConfig().apply {
        jdbcUrl = EngineSupport.databaseUrl + "?currentSchema=$SCHEMA,public"
        username = EngineSupport.databaseUser; password = EngineSupport.databasePassword; maximumPoolSize = 1
    })
    private val jdbc = JdbcTemplate(testPool)
    private val logStore = LogStore(jdbc, jdbc, jdbc)

    private fun call(path: String, secret: String? = SECRET): HttpResponse<String> {
        val builder = HttpRequest.newBuilder(URI("$base$path")).timeout(Duration.ofSeconds(10)).GET()
        if (secret != null) builder.header("X-Observe-Secret", secret)
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString())
    }

    @Suppress("UNCHECKED_CAST")
    private fun envelope(response: HttpResponse<String>): Map<String, Any?> = json.readValue(response.body(), Map::class.java) as Map<String, Any?>

    @Suppress("UNCHECKED_CAST")
    private fun rules(): Map<String, Any?> {
        val response = call("/watch/rules")
        assertEquals(200, response.statusCode(), response.body())
        val body = envelope(response)
        assertEquals(setOf("success", "data"), body.keys)
        assertEquals(true, body["success"])
        val data = body["data"] as Map<String, Any?>
        assertEquals(setOf("resource_rules", "log_silent", "log_patterns"), data.keys)
        return data
    }

    @Suppress("UNCHECKED_CAST")
    private fun Map<String, Any?>.child(key: String) = this[key] as Map<String, Any?>

    @Suppress("UNCHECKED_CAST")
    private fun Map<String, Any?>.rows(key: String) = this[key] as List<Map<String, Any?>>

    private fun <T> eventually(what: String, timeout: Duration = Duration.ofSeconds(30), probe: () -> T?): T {
        val deadline = System.nanoTime() + timeout.toNanos()
        while (System.nanoTime() < deadline) {
            runCatching(probe).getOrNull()?.let { return it }
            Thread.sleep(200)
        }
        fail<Unit>("$what — ${timeout.seconds}초 안에 되지 않았다")
        throw IllegalStateException()
    }

    /**
     * 뜬 직후의 무소식 판정 한 바퀴가 끝나기를 기다린다(판정했든 — 다른 테스트의 앱이 같은 권고 잠금을 쥐어 — 건너뛰었든) — 그 뒤로는 1시간 동안
     * 판정이 상태 표를 다시 쓰지 않는다
     */
    private fun firstRoundDone() {
        eventually("뜬 직후의 무소식 판정 한 바퀴") { logAlertRound.lastResult }
    }

    private val alphaOlder = Instant.parse("2026-12-14T08:00:00.111Z")
    private val alphaNewest = Instant.parse("2026-12-14T10:00:00.123Z")
    private val midLast = Instant.parse("2026-12-14T09:00:00.456Z")
    private val otherNewest = Instant.parse("2026-12-14T11:00:00.789Z")   // 감시하지 않는 서비스 — 가장 새 줄
    private val midSince = Instant.parse("2026-12-14T09:30:00.250Z")
    private val alphaStaleSince = Instant.parse("2026-12-13T01:00:00.333Z")
    private val allSince = Instant.parse("2026-12-14T09:45:00.500Z")
    private val stateLastReceived = Instant.parse("2026-12-01T00:00:00.999Z")   // 상태 줄에 남은 마지막 수신 — 조회는 로그 표를 읽어야 한다

    /** 로그 표와 상태 표를 이 테스트의 데이터로 — 로그는 차례를 섞어 넣는다(가장 새 것이 마지막에 들어가지 않게) */
    private fun prepareData() {
        firstRoundDone()
        logStore.createSchema()
        jdbc.execute("TRUNCATE log_entry")
        jdbc.execute("DELETE FROM log_rule_state")
        logStore.insertAll(listOf(
            LogEntry(StreamId(alphaNewest.toEpochMilli(), 0), "info", "alpha", "", "본문"),
            LogEntry(StreamId(otherNewest.toEpochMilli(), 0), "info", "other", "", "본문"),
            LogEntry(StreamId(alphaOlder.toEpochMilli(), 0), "info", "alpha", "", "본문"),
            LogEntry(StreamId(midLast.toEpochMilli(), 0), "info", "mid", "", "본문"),
            LogEntry(StreamId(midLast.minusSeconds(600).toEpochMilli(), 0), "info", "mid", "", "본문"),
        ))
        fun state(service: String, rule: String, firing: Boolean, since: Instant?) = jdbc.update(
            "INSERT INTO log_rule_state (service, rule, firing, since_ms, last_notified_ms, last_received_ms) VALUES (?,?,?,?,?,?)",
            service, rule, firing, since?.toEpochMilli(), since?.toEpochMilli(), stateLastReceived.toEpochMilli(),
        )
        // zeta: 줄 없음
        state("alpha", "log_silent", false, alphaStaleSince)
        state("mid", "log_silent", true, midSince)
        state("*", "log_silent_all", true, allSince)
    }

    // ── 걸려 있는 자원 규칙과 수치를 낸다 ─────────────────

    @Test
    fun `걸려 있는 자원 규칙과 수치를 낸다 - 설정의 값이 판정이 쓰는 값과 같다`() {
        val judge = ThresholdRound::class.java.getDeclaredField("judge").apply { isAccessible = true }.get(thresholdRound) as ThresholdJudge
        val judged = ThresholdJudge::class.java.getDeclaredField("thresholds").apply { isAccessible = true }.get(judge) as ResourceThresholds
        // 판정이 쓰는 값이 기본값이 아니라 이 테스트의 설정이다(아래의 견줌이 기본값끼리의 일치가 아니게)
        assertEquals(ResourceThresholds(
            diskWarningPct = 81.5, diskCriticalPct = 93.5, diskResolveMarginPct = 4.5, diskConsecutive = 4, diskRecent = Duration.ofMinutes(7),
            memoryPct = 77.5, memoryFor = Duration.ofMinutes(6), memoryResolvePct = 71.5, memoryResolveFor = Duration.ofMinutes(8),
            cpuPct = 66.5, cpuFor = Duration.ofMinutes(9), cpuResolvePct = 55.5, cpuResolveFor = Duration.ofMinutes(11),
            restartIncrease = 5, restartWindow = Duration.ofMinutes(13), silentAfter = Duration.ofMinutes(4),
            remindEvery = Duration.ofHours(2), sampleInterval = Duration.ofSeconds(20),
        ), judged)

        val resource = rules().child("resource_rules")
        assertEquals(setOf("remind_every_ms", "sample_interval_ms", "rules"), resource.keys)
        val integers = mutableListOf<Pair<String, Any?>>("remind_every_ms" to resource["remind_every_ms"], "sample_interval_ms" to resource["sample_interval_ms"])
        assertEquals(judged.remindEvery.toMillis(), (resource["remind_every_ms"] as Number).toLong())
        assertEquals(judged.sampleInterval.toMillis(), (resource["sample_interval_ms"] as Number).toLong())

        val rules = resource.rows("rules")
        assertEquals(listOf("disk_warning", "disk_critical", "memory", "cpu", "restarts", "silent"), rules.map { it["rule"] })
        val byRule = rules.associateBy { it["rule"] }
        with(judged) {
            val expected: Map<String, Map<String, Any>> = mapOf(
                "disk_warning" to mapOf("scope" to "server", "threshold_pct" to diskWarningPct, "resolve_margin_pct" to diskResolveMarginPct,
                    "consecutive" to diskConsecutive.toLong(), "recent_ms" to diskRecent.toMillis()),
                "disk_critical" to mapOf("scope" to "server", "threshold_pct" to diskCriticalPct, "resolve_margin_pct" to diskResolveMarginPct,
                    "consecutive" to diskConsecutive.toLong(), "recent_ms" to diskRecent.toMillis()),
                "memory" to mapOf("scope" to "server", "threshold_pct" to memoryPct, "for_ms" to memoryFor.toMillis(),
                    "resolve_pct" to memoryResolvePct, "resolve_for_ms" to memoryResolveFor.toMillis()),
                "cpu" to mapOf("scope" to "server", "threshold_pct" to cpuPct, "for_ms" to cpuFor.toMillis(),
                    "resolve_pct" to cpuResolvePct, "resolve_for_ms" to cpuResolveFor.toMillis()),
                "restarts" to mapOf("scope" to "container", "increase" to restartIncrease.toLong(), "window_ms" to restartWindow.toMillis()),
                "silent" to mapOf("scope" to "server", "after_ms" to silentAfter.toMillis()),
            )
            for ((rule, values) in expected) {
                val row = byRule.getValue(rule)
                assertEquals(values.keys + "rule", row.keys, "$rule 의 칸")
                for ((key, value) in values) when (value) {
                    is String -> assertEquals(value, row[key], "$rule.$key")
                    is Double -> assertEquals(value, (row[key] as Number).toDouble(), "$rule.$key")
                    is Long -> { assertEquals(value, (row[key] as Number).toLong(), "$rule.$key"); integers += "$rule.$key" to row[key] }
                }
            }
        }
        for ((name, value) in integers) assertTrue(value is Int || value is Long, "$name 이 JSON 정수가 아니다: $value (${value?.javaClass})")
    }

    @Test
    fun `걸려 있는 자원 규칙과 수치를 낸다 - 비밀값이 없거나 틀리면 401 unauthorized 이다`() {
        val expected = mapOf("success" to false, "error" to mapOf("code" to "unauthorized"))
        for (secret in listOf(null, "wrong", "")) {
            val response = call("/watch/rules", secret)
            assertEquals(401, response.statusCode(), "secret=$secret ${response.body()}")
            assertEquals(expected, envelope(response))
            // 기존 조회와 같은 몸
            val existing = call("/metrics/latest", secret)
            assertEquals(401, existing.statusCode())
            assertEquals(envelope(existing), envelope(response))
        }
    }

    // ── 로그 무소식 감시의 대상과 상태를 낸다 ──────────────

    @Test
    fun `로그 무소식 감시의 대상과 상태를 낸다`() {
        prepareData()
        val logSilent = rules().child("log_silent")
        val services = logSilent.rows("services")
        assertEquals(listOf("zeta", "alpha", "mid"), services.map { it["service"] }, "설정의 차례")
        for (row in services) assertEquals(setOf("service", "server", "threshold_ms", "firing", "since", "last_received_at"), row.keys)
        val byService = services.associateBy { it["service"] }

        val zeta = byService.getValue("zeta")
        assertEquals("ci-agent-158", zeta["server"])
        assertEquals(Duration.ofMinutes(7).toMillis(), (zeta["threshold_ms"] as Number).toLong())
        assertTrue(zeta.containsKey("firing") && zeta["firing"] == null, "상태 줄이 없으면 firing 은 null: $zeta")
        assertNull(zeta["since"])
        assertNull(zeta["last_received_at"], "로그 줄이 없으면 null(다른 서비스의 줄에 끌려가지 않는다): $zeta")

        val alpha = byService.getValue("alpha")
        assertEquals("ci-agent-9", alpha["server"])
        assertEquals(Duration.ofMinutes(11).toMillis(), (alpha["threshold_ms"] as Number).toLong())
        assertEquals(false, alpha["firing"])
        assertNull(alpha["since"], "발화 중이 아니면 since 는 null: $alpha")
        assertEquals(alphaNewest.toString(), alpha["last_received_at"], "그 서비스의 줄 가운데 가장 새 것(다른 서비스의 더 새 줄이 아니다)")

        val mid = byService.getValue("mid")
        assertEquals("ci-agent-164", mid["server"])
        assertEquals(Duration.ofMinutes(13).toMillis(), (mid["threshold_ms"] as Number).toLong())
        assertEquals(true, mid["firing"])
        assertEquals(midSince.toString(), mid["since"])
        assertEquals(midLast.toString(), mid["last_received_at"])

        val all = logSilent.child("all")
        assertEquals(setOf("threshold_ms", "firing", "since", "last_received_at"), all.keys)
        assertEquals(Duration.ofMinutes(17).toMillis(), (all["threshold_ms"] as Number).toLong())
        assertEquals(true, all["firing"])
        assertEquals(allSince.toString(), all["since"])
        assertEquals(otherNewest.toString(), all["last_received_at"], "전체의 마지막 수신은 어느 서비스든 가장 새 줄")
    }

    @Test
    fun `로그 무소식 감시의 대상과 상태를 낸다 - 판정이 보류 중이면 judging 은 false 이고 last_judged_at 은 null 이다`() {
        prepareData()
        val logSilent = rules().child("log_silent")
        assertEquals(setOf("judging", "last_judged_at", "services", "all"), logSilent.keys)
        assertEquals(false, logSilent["judging"], "warm-up(1시간) 중인데 판정 중으로 보인다: $logSilent")
        assertTrue(logSilent.containsKey("last_judged_at") && logSilent["last_judged_at"] == null, "뜬 뒤 실제로 판정한 적이 없다: $logSilent")
        // 상태 줄의 값은 그대로 나온다 — 보류임은 위의 두 칸으로 안다
        assertEquals(false, logSilent.rows("services").first { it["service"] == "alpha" }["firing"])
    }

    @Test
    fun `로그 무소식 감시의 대상과 상태를 낸다 - 상태 표에 모르는 규칙의 줄이 있어도 200 이고 다른 서비스의 상태가 그대로 나온다`() {
        prepareData()
        // 다른 판이 새 규칙 글자로 쓴 줄 — 같은 서비스(zeta)와 설정에 있는 서비스(alpha) 둘
        jdbc.update("INSERT INTO log_rule_state (service, rule, firing, since_ms, last_notified_ms, last_received_ms) VALUES ('zeta','log_silent_future',true,1,1,1)")
        jdbc.update("INSERT INTO log_rule_state (service, rule, firing, since_ms, last_notified_ms, last_received_ms) VALUES ('alpha','log_silent_future',true,1,1,1)")
        try {
            val logSilent = rules().child("log_silent")
            val byService = logSilent.rows("services").associateBy { it["service"] }
            assertTrue(byService.getValue("zeta").let { it.containsKey("firing") && it["firing"] == null }, "모르는 규칙의 줄이 zeta 의 상태가 됐다: $logSilent")
            assertEquals(false, byService.getValue("alpha")["firing"])
            assertEquals(true, byService.getValue("mid")["firing"])
            assertEquals(midSince.toString(), byService.getValue("mid")["since"])
            assertEquals(true, logSilent.child("all")["firing"])
        } finally {
            jdbc.update("DELETE FROM log_rule_state WHERE rule = 'log_silent_future'")
        }
    }

    // ── 글자 규칙의 글자는 싣지 않는다 ──────────────────

    @Test
    fun `글자 규칙의 글자는 싣지 않는다`() {
        // 대조: 앱이 그 글자를 설정으로 받아 쓰고 있다(아래의 "없다"가 설정이 비어서가 아니다)
        assertEquals(listOf("NEEDLE-XYZ-123", "ANOTHER-NEEDLE-456"), patternSettings.patterns.map { it.text })

        val response = call("/watch/rules")
        assertEquals(200, response.statusCode(), response.body())
        assertFalse(response.body().contains("NEEDLE-XYZ-123"), "응답의 몸에 패턴의 글자가 있다: ${response.body()}")
        assertFalse(response.body().contains("ANOTHER-NEEDLE-456"), "응답의 몸에 패턴의 글자가 있다: ${response.body()}")
        assertFalse(response.body().contains("NEEDLE"), "응답의 몸에 패턴의 글자 조각이 있다: ${response.body()}")
        // 대조: 같은 글자 검색이 몸에 있는 이름은 찾는다
        assertTrue(response.body().contains("needle_rule"))

        @Suppress("UNCHECKED_CAST")
        val patterns = (envelope(response)["data"] as Map<String, Any?>).rows("log_patterns")
        assertEquals(listOf(
            mapOf("name" to "needle_rule", "service" to "backend", "severity" to "warning"),
            mapOf("name" to "second_rule", "service" to "front", "severity" to "critical"),
        ), patterns)
    }

    // ── 기존 응답은 그대로다 ──────────────────────────

    @Suppress("UNCHECKED_CAST")
    private fun shapes(): Map<String, Any?> {
        val health = envelope(call("/health", secret = null))
        val latest = envelope(call("/metrics/latest"))
        return mapOf(
            "health" to health.keys,
            "health.log_alerts" to (health["log_alerts"] as? Map<String, Any?>)?.keys,
            "latest" to latest.keys,
            "latest.data" to (latest["data"] as Map<String, Any?>).keys,
        )
    }

    private fun tableSnapshot() = mapOf(
        "log_entry" to jdbc.queryForObject("SELECT count(*) FROM log_entry", Long::class.java),
        "log_rule_state" to jdbc.queryForList("SELECT * FROM log_rule_state ORDER BY service, rule"),
        "log_pattern_state" to jdbc.queryForList("SELECT * FROM log_pattern_state ORDER BY name"),
    )

    @Test
    fun `기존 응답은 그대로다`() {
        prepareData()
        val shapesBefore = shapes()
        val tablesBefore = tableSnapshot()
        assertEquals(5L, tablesBefore["log_entry"])
        repeat(3) { rules() }
        assertEquals(shapesBefore, shapes(), "/health · /metrics/latest 의 칸이 바뀌었다")
        assertEquals(tablesBefore, tableSnapshot(), "조회가 상태 표 · 로그 표에 썼다")

        // 대조: 같은 견줌이 쓰기를 잡는다
        jdbc.update("UPDATE log_rule_state SET firing = NOT firing WHERE service = 'alpha'")
        assertNotEquals(tablesBefore, tableSnapshot())
        jdbc.update("UPDATE log_rule_state SET firing = NOT firing WHERE service = 'alpha'")
    }

    @Test
    fun `기존 응답은 그대로다 - 판정이 읽는 마지막 수신과 조회가 내는 값이 같다`() {
        prepareData()
        val judgeRead = logAlertStore.lastReceived(listOf("zeta", "alpha", "mid"))
        val judgeReadAny = logAlertStore.lastReceivedAny()
        // 판정의 읽기가 옮기기 전의 뜻 그대로다: 서비스의 가장 새 줄 · 없으면 null · 전체는 어느 서비스든 가장 새 줄
        assertEquals(mapOf("zeta" to null, "alpha" to alphaNewest, "mid" to midLast), judgeRead)
        assertEquals(otherNewest, judgeReadAny)

        val logSilent = rules().child("log_silent")
        val shown = logSilent.rows("services").associate { it["service"] to it["last_received_at"] }
        assertEquals(judgeRead.mapValues { it.value?.toString() }, shown)
        assertEquals(judgeReadAny.toString(), logSilent.child("all")["last_received_at"])
    }

    @AfterAll
    fun cleanUp() {
        // 예약 실행(판정 · 5분 평균 · 삭제)을 먼저 멈추고 도는 것이 끝나기를 기다린다 — 도는 판정과 DROP SCHEMA 가 서로 기다리지 않게.
        // 문맥은 닫지 않는다(닫으면 테스트 틀이 문맥을 다시 켜려다 실패한다 — 닫기는 @DirtiesContext 가 한다)
        scheduler.scheduledExecutor.shutdownNow()
        assertTrue(scheduler.scheduledExecutor.awaitTermination(30, TimeUnit.SECONDS), "예약 실행이 30초 안에 멈추지 않았다")
        testPool.close()
        administration.execute("DROP SCHEMA IF EXISTS $SCHEMA CASCADE")
    }

    companion object {
        private const val SCHEMA = "watch_rules"
        private const val SECRET = "watch-rules-secret"
        private val suffix = UUID.randomUUID().toString().take(8)
        private val administration by lazy { JdbcTemplate(EngineSupport.dataSource(size = 1)) }

        @JvmStatic
        @DynamicPropertySource
        fun properties(registry: DynamicPropertyRegistry) {
            administration.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm SCHEMA public")
            administration.execute("DROP SCHEMA IF EXISTS $SCHEMA CASCADE")
            administration.execute("CREATE SCHEMA $SCHEMA")
            registry.add("observe.db.url") { EngineSupport.databaseUrl + "?currentSchema=$SCHEMA,public" }
            registry.add("observe.db.user") { EngineSupport.databaseUser }
            registry.add("observe.db.password") { EngineSupport.databasePassword }
            registry.add("spring.data.redis.url") { requireNotNull(System.getenv("OBSERVE_TEST_REDIS_URL")) { "OBSERVE_TEST_REDIS_URL 이 없다" } }
            registry.add("observe.stream") { "watch-rules-logs-$suffix" }
            registry.add("observe.group") { "watch-rules-$suffix" }
            registry.add("observe.metrics.stream") { "watch-rules-metrics-$suffix" }
            registry.add("observe.metrics.group") { "watch-rules-$suffix" }
            registry.add("observe.metrics.judge-interval-ms") { "3600000" }
            registry.add("observe.log-alerts.warm-up") { "1h" }
            registry.add("observe.secret") { SECRET }
            // 자원 규칙 — 모든 칸을 기본값과 다르게(서로도 다르게)
            for ((key, value) in listOf(
                "disk-warning-pct" to "81.5", "disk-critical-pct" to "93.5", "disk-resolve-margin-pct" to "4.5", "disk-consecutive" to "4",
                "disk-recent" to "7m", "memory-pct" to "77.5", "memory-for" to "6m", "memory-resolve-pct" to "71.5", "memory-resolve-for" to "8m",
                "cpu-pct" to "66.5", "cpu-for" to "9m", "cpu-resolve-pct" to "55.5", "cpu-resolve-for" to "11m",
                "restart-increase" to "5", "restart-window" to "13m", "silent-after" to "4m", "remind-every" to "2h", "sample-interval" to "20s",
            )) registry.add("observe.metrics.alert.$key") { value }
            registry.add("observe.log-alerts.services") { "zeta@ci-agent-158=7,alpha@ci-agent-9=11,mid@ci-agent-164=13" }
            registry.add("observe.log-alerts.all-threshold-minutes") { "17" }
            registry.add("observe.log-alerts.patterns") { "needle_rule|backend|warning|NEEDLE-XYZ-123;second_rule|front|critical|ANOTHER-NEEDLE-456" }
        }
    }
}
