package xyz.junproject.observe.engine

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
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.TimeUnit

/**
 * 실제 앱 — 걸려 있는 감시 규칙 `GET /watch/rules` 의 `log_silent` 가 무소식 판정이 실제로 돈 뒤 `judging` true 와 그 판정의 시각(`last_judged_at`)을 낸다.
 * 판정은 짧게(warm-up 1초 · 주기 300ms) 돈다. 표는 전용 스키마(`watch_rules_judging`).
 * 끝나면 예약 실행을 먼저 멈추고 스키마를 지운다(도는 판정과 `DROP SCHEMA` 가 서로 기다리지 않게).
 */
@Tag("engine")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@DirtiesContext
class WatchRulesJudgingEngineTest {
    @Autowired private lateinit var environment: Environment
    @Autowired private lateinit var scheduler: ThreadPoolTaskScheduler

    private val http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()
    private val json = JsonMapper.builder().build()
    private val base get() = "http://127.0.0.1:${environment.getProperty("local.server.port")}"

    @Suppress("UNCHECKED_CAST")
    private fun logSilent(): Map<String, Any?> {
        val response = http.send(HttpRequest.newBuilder(URI("$base/watch/rules")).timeout(Duration.ofSeconds(10)).header("X-Observe-Secret", SECRET).GET().build(),
            HttpResponse.BodyHandlers.ofString())
        assertEquals(200, response.statusCode(), response.body())
        val body = json.readValue(response.body(), Map::class.java) as Map<String, Any?>
        return (body["data"] as Map<String, Any?>)["log_silent"] as Map<String, Any?>
    }

    private fun <T> eventually(what: String, timeout: Duration = Duration.ofSeconds(40), probe: () -> T?): T {
        val deadline = System.nanoTime() + timeout.toNanos()
        while (System.nanoTime() < deadline) {
            runCatching(probe).getOrNull()?.let { return it }
            Thread.sleep(200)
        }
        fail<Unit>("$what — ${timeout.seconds}초 안에 되지 않았다")
        throw IllegalStateException()
    }

    @Test
    fun `로그 무소식 감시의 대상과 상태를 낸다 - 판정이 돌면 judging 은 true 이고 last_judged_at 은 그 판정의 시각이다`() {
        val started = Instant.now()
        @Suppress("UNCHECKED_CAST")
        val logSilent = eventually("판정이 돈 뒤의 log_silent") {
            logSilent().takeIf { it["judging"] == true && it["last_judged_at"] != null &&
                (it["services"] as List<Map<String, Any?>>).first()["firing"] != null }
        }
        val answered = Instant.now()
        val judgedAt = Instant.parse(logSilent["last_judged_at"] as String)
        assertFalse(judgedAt.isAfter(answered), "판정의 시각이 응답보다 뒤다: $judgedAt")
        assertTrue(judgedAt.isAfter(started.minusSeconds(60)), "판정의 시각이 너무 오래됐다: $judgedAt")
        @Suppress("UNCHECKED_CAST")
        val zeta = (logSilent["services"] as List<Map<String, Any?>>).single()
        assertEquals("zeta", zeta["service"])
        assertEquals(true, zeta["firing"], "로그를 한 번도 보내지 않은 서비스를 판정했으면 넘어 있다: $logSilent")
    }

    @AfterAll
    fun cleanUp() {
        // 예약 실행을 먼저 멈추고 도는 것이 끝나기를 기다린다 — 도는 판정과 DROP SCHEMA 가 서로 기다리지 않게(문맥 닫기는 @DirtiesContext 가 한다)
        scheduler.scheduledExecutor.shutdownNow()
        assertTrue(scheduler.scheduledExecutor.awaitTermination(30, TimeUnit.SECONDS), "예약 실행이 30초 안에 멈추지 않았다")
        administration.execute("DROP SCHEMA IF EXISTS $SCHEMA CASCADE")
    }

    companion object {
        private const val SCHEMA = "watch_rules_judging"
        private const val SECRET = "watch-rules-judging-secret"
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
            registry.add("observe.stream") { "watch-rules-judging-logs-$suffix" }
            registry.add("observe.group") { "watch-rules-judging-$suffix" }
            registry.add("observe.metrics.stream") { "watch-rules-judging-metrics-$suffix" }
            registry.add("observe.metrics.group") { "watch-rules-judging-$suffix" }
            registry.add("observe.metrics.judge-interval-ms") { "300" }
            registry.add("observe.log-alerts.warm-up") { "1s" }
            registry.add("observe.log-alerts.services") { "zeta@ci-agent-158=7" }
            registry.add("observe.secret") { SECRET }
        }
    }
}
