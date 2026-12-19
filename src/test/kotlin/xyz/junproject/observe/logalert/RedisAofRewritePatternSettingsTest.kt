package xyz.junproject.observe.logalert

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import xyz.junproject.observe.log.LogLineParser
import xyz.junproject.observe.log.StreamId
import xyz.junproject.observe.threshold.AlertSeverity

/**
 * backend 의 곁 컨테이너 `redis-aof-rewrite` 가 실패할 때만 스트림에 넣는 줄과, 그 줄을 알리려고 운영에 넣는 글자 규칙(`LOG_ALERT_PATTERNS`).
 * 이 층에서 보는 것: 규칙 글자를 그대로 넣으면 버리는 규칙 없이 둘 다 받아들이고, 그 줄들이 서비스 `redis-aof-rewrite` · 요청 ID `-` 로 나뉘며
 * 내용에 규칙의 글자가 남는다. 글자 그대로의 맞춤과 사건은 저장소의 엔진 테스트([xyz.junproject.observe.engine.LogPatternEngineTest])가 본다.
 */
class RedisAofRewritePatternSettingsTest {
    private val id = StreamId(1_766_100_000_000, 0)

    @Test
    fun `redis-aof-rewrite 의 규칙 글자를 그대로 넣으면 둘 다 받아들이고 버리는 규칙이 없다`() {
        val settings = LogPatternSettings.parse(RULES)
        assertEquals(listOf(
            LogPattern("aof_rewrite_failed", "redis-aof-rewrite", AlertSeverity.CRITICAL, "redis-aof-rewrite: FAILED"),
            LogPattern("aof_rewrite_bad_interval", "redis-aof-rewrite", AlertSeverity.WARNING, "redis-aof-rewrite: BAD-INTERVAL"),
        ), settings.patterns)
        assertEquals(emptyList<SettingsProblem>(), settings.problems)
        assertEquals(listOf(
            "log pattern alerts watching aof_rewrite_failed on redis-aof-rewrite (critical)",
            "log pattern alerts watching aof_rewrite_bad_interval on redis-aof-rewrite (warning)",
        ), settings.startupLines())
    }

    @Test
    fun `redis-aof-rewrite 가 실패할 때 넣는 줄은 서비스 redis-aof-rewrite 와 요청 ID 하이픈으로 나뉘고 내용에 규칙의 글자가 남는다`() {
        for (line in FAILED_LINES + BAD_INTERVAL_LINE) {
            val entry = LogLineParser.parse(id, "error", line)
            assertEquals("redis-aof-rewrite", entry.service, line)
            assertEquals("-", entry.requestId, line)
            assertEquals(line.removePrefix("-:redis-aof-rewrite:"), entry.message, line)
        }
        assertTrue(FAILED_LINES.all { LogLineParser.parse(id, "error", it).message.startsWith("redis-aof-rewrite: FAILED ") })
        assertTrue(LogLineParser.parse(id, "warning", BAD_INTERVAL_LINE).message.startsWith("redis-aof-rewrite: BAD-INTERVAL "))
    }

    companion object {
        /** 운영에 넣으려는 규칙 — 글자 그대로 */
        const val RULES = "aof_rewrite_failed|redis-aof-rewrite|critical|redis-aof-rewrite: FAILED;" +
            "aof_rewrite_bad_interval|redis-aof-rewrite|warning|redis-aof-rewrite: BAD-INTERVAL"

        /** 곁 컨테이너가 다시 쓰기에 실패한 차례마다 넣는 줄(`level=error`) */
        val FAILED_LINES = listOf(
            "-:redis-aof-rewrite:redis-aof-rewrite: FAILED rewrite-timeout — 다시 쓰기가 1800초 안에 끝나지 않았다. 끝날 때까지 지운 방문의 원문이 디스크에 남아 있다",
            "-:redis-aof-rewrite:redis-aof-rewrite: FAILED rewrite-error aof_last_bgrewrite_status=err — 다시 쓰기가 실패했다. 지운 방문의 원문이 디스크에 남아 있다",
            "-:redis-aof-rewrite:redis-aof-rewrite: FAILED rewrite-error reply='ERR Background append only file rewriting already in progress' — 다시 쓰기를 시작하지 못했다. 지운 방문의 원문이 디스크에 남아 있다",
            "-:redis-aof-rewrite:redis-aof-rewrite: FAILED rewrite-unknown — Redis 에서 다시 쓰기의 결과를 읽지 못했다. 지운 방문의 원문이 디스크에 남아 있을 수 있다",
        )

        /** 간격 설정이 틀렸을 때 뜰 때 한 번 넣는 줄 */
        const val BAD_INTERVAL_LINE =
            "-:redis-aof-rewrite:redis-aof-rewrite: BAD-INTERVAL REDIS_AOF_REWRITE_INTERVAL_SECONDS='abc' 는 60 이상의 정수가 아니다 — 1800초로 돈다"
    }
}
