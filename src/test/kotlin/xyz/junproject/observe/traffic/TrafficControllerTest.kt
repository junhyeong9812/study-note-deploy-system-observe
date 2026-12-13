package xyz.junproject.observe.traffic

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.springframework.dao.DataAccessResourceFailureException
import org.springframework.dao.QueryTimeoutException
import org.springframework.http.ResponseEntity
import org.springframework.mock.web.MockHttpServletRequest
import java.time.Duration
import java.time.Instant

/**
 * 규약 4.2 · 4.5 의 조회 — 경로 셋(`/traffic/map` · `/traffic/series` · `/traffic/requests`)의 인증(입력 검사보다 먼저 · 빈 설정이면 전부 거절),
 * 질의 검증, 답의 꼴, "채우는 중" 칸이 판정 수치에서 빠지고 따로 드러나는 것, 서버마다의 읽기 진도 · 수신 지연 · 순번의 틈, 상한과 절단.
 * 저장소는 가짜 — 저장소를 거친 것은 엔진 테스트.
 */
class TrafficControllerTest {
    private val now = Instant.parse("2026-11-25T04:10:00Z")

    private class FakeTrafficReader : TrafficReader {
        val cellQueries = mutableListOf<TrafficCellQuery>()
        val spanQueries = mutableListOf<Pair<String, Int>>()
        var cellRows: (TrafficCellQuery) -> List<TrafficCell> = { emptyList() }
        var progress: List<TrafficServerProgress> = emptyList()
        var summaries: Map<String, TrafficEntrySummary> = emptyMap()
        var spans: (Int) -> List<TrafficSpan> = { emptyList() }
        var failure: RuntimeException? = null
        val touched get() = cellQueries.size + spanQueries.size

        override fun cells(query: TrafficCellQuery): List<TrafficCell> { failure?.let { throw it }; cellQueries += query; return cellRows(query) }
        override fun serverProgress(): List<TrafficServerProgress> { failure?.let { throw it }; return progress }
        override fun entrySummaries(from: Instant, to: Instant): Map<String, TrafficEntrySummary> = summaries
        override fun requestSpans(requestId: String, limit: Int): List<TrafficSpan> { failure?.let { throw it }; spanQueries += requestId to limit; return spans(limit) }
    }

    private val reader = FakeTrafficReader()
    private val controller = TrafficController(reader, "the-secret")

    private fun request(secret: String? = "the-secret") = MockHttpServletRequest("GET", "/traffic").apply { if (secret != null) addHeader("X-Observe-Secret", secret) }

    @Suppress("UNCHECKED_CAST")
    private fun data(response: ResponseEntity<out Any>): Map<String, Any?> {
        assertEquals(200, response.statusCode.value(), "${response.body}")
        val body = response.body as Map<String, Any?>
        assertEquals(true, body["success"])
        return body["data"] as Map<String, Any?>
    }

    @Suppress("UNCHECKED_CAST")
    private fun errorCode(response: ResponseEntity<out Any>) = ((response.body as Map<String, Any?>)["error"] as Map<String, Any?>)["code"]

    @Suppress("UNCHECKED_CAST")
    private fun edgesWithoutByServer(data: Map<String, Any?>) = (data["edges"] as List<Map<String, Any?>>).map { it - "by_server" }

    private fun buckets(vararg pairs: Pair<Int, Long>) = LongArray(20).also { array -> pairs.forEach { (index, value) -> array[index] = value } }.toList()

    private fun cell(server: String, start: Instant, count: Long, status5xx: Long = 0, buckets: List<Long> = buckets(3 to count), maxMs: Long? = 40,
                     service: String = "backend", caller: String = "front", trafficClass: TrafficClass = TrafficClass.REQUEST, width: Duration = Duration.ofSeconds(30)) =
        TrafficCell(server, start, width, service, caller, trafficClass, TrafficTotals(count, TrafficStatusCounts(count - status5xx, 0, 0, status5xx, 0), buckets, maxMs))

    @Test
    fun `세 경로는 비밀값이 없거나 틀리거나 설정이 비면 401 이고 입력 검사 · 저장소보다 먼저다`() {
        val blank = TrafficController(reader, "")
        val calls: List<Pair<String, (TrafficController, String?) -> ResponseEntity<out Any>>> = listOf(
            "map" to { target, secret -> target.map(request(secret), "nope", null, now) },
            "series" to { target, secret -> target.series(request(secret), null, null, "visit", "nope", null, now) },
            "requests" to { target, secret -> target.requests(request(secret), "bad id!", now) },
        )
        for ((label, call) in calls) {
            for ((target, secret) in listOf(controller to null, controller to "wrong", blank to "", blank to "the-secret")) {
                val response = call(target, secret)
                assertEquals(401, response.statusCode.value(), "$label secret=$secret")
                assertEquals("unauthorized", errorCode(response), label)
            }
        }
        assertEquals(0, reader.touched, "인증 전에 저장소에 닿았다")
    }

    @Test
    fun `질의가 틀리면 422 invalid_request 이고 저장소에 닿지 않는다`() {
        val cases = listOf<Pair<String, () -> ResponseEntity<out Any>>>(
            "map from 이 ISO 가 아님" to { controller.map(request(), "yesterday", null, now) },
            "map 거꾸로" to { controller.map(request(), now.toString(), now.minusSeconds(1).toString(), now) },
            "map 24시간 초과" to { controller.map(request(), now.minus(Duration.ofHours(24)).minusMillis(1).toString(), now.toString(), now) },
            "series service 없음" to { controller.series(request(), null, null, null, null, null, now) },
            "series service 꼴" to { controller.series(request(), "Back End", null, null, null, null, now) },
            "series caller 꼴" to { controller.series(request(), "backend", "FRONT!", null, null, null, now) },
            "series 모르는 갈래" to { controller.series(request(), "backend", null, "visit", null, null, now) },
            "series 31일 초과" to { controller.series(request(), "backend", null, null, now.minus(Duration.ofDays(31)).minusMillis(1).toString(), now.toString(), now) },
            "requests 요청 ID 없음" to { controller.requests(request(), null, now) },
            "requests 요청 ID 꼴" to { controller.requests(request(), "req:1", now) },
            "requests 요청 ID 81자" to { controller.requests(request(), "a".repeat(81), now) },
        )
        for ((label, call) in cases) {
            val response = call()
            assertEquals(422, response.statusCode.value(), "$label: ${response.body}")
            assertEquals("invalid_request", errorCode(response), label)
        }
        assertEquals(0, reader.touched)
        // 경계의 안쪽은 받는다
        assertEquals(200, controller.map(request(), now.minus(Duration.ofHours(24)).toString(), now.toString(), now).statusCode.value())
        assertEquals(200, controller.series(request(), "backend", null, null, now.minus(Duration.ofDays(31)).toString(), now.toString(), now).statusCode.value())
        assertEquals(200, controller.requests(request(), "a".repeat(80), now).statusCode.value())
    }

    @Test
    fun `지도는 기간을 주지 않으면 최근 5분의 원본 칸을 묻고 선마다 수 · 오류율 · 중앙값 · 95% 를 채워진 칸에서만 낸다`() {
        val progress = Instant.parse("2026-11-25T04:09:00Z")
        reader.progress = listOf(TrafficServerProgress("ci-agent-158", progress, now.minusSeconds(20), 1, now.minusSeconds(20), firstSeqSeen = 5))
        reader.summaries = mapOf("ci-agent-158" to TrafficEntrySummary(listOf("backend-nginx:rotated"), 7, 3))
        val settled = Instant.parse("2026-11-25T04:08:00Z")             // 04:08:30 에 끝난다 — 진도 − 30초 = 04:08:30, 같으면 채워진 칸
        val filling = Instant.parse("2026-11-25T04:08:30Z")             // 04:09:00 에 끝난다 — 채우는 중
        reader.cellRows = { listOf(
            cell("ci-agent-158", settled, count = 20, status5xx = 2, buckets = buckets(0 to 10L, 5 to 8L, 7 to 1L, 19 to 1L), maxMs = 200_000),
            cell("ci-agent-158", filling, count = 50, status5xx = 50, buckets = buckets(19 to 50L), maxMs = 900_000),
            cell("ci-agent-158", settled, count = 4, service = "observe", caller = "alert", trafficClass = TrafficClass.HEALTH, buckets = List(20) { 0L }, maxMs = null),
        ) }
        val data = data(controller.map(request(), null, null, now))
        assertEquals(listOf(TrafficCellQuery(now.minus(Duration.ofMinutes(5)), now, now.minus(Duration.ofMinutes(5)))), reader.cellQueries)
        assertEquals(now.minus(Duration.ofMinutes(5)).toString(), data["from"])
        assertEquals(now.toString(), data["to"])
        assertEquals(
            listOf(mapOf("server" to "ci-agent-158", "read_progress_at" to progress.toString(), "receive_delayed" to false, "sequence_gaps" to 1L,
                "last_received_at" to now.minusSeconds(20).toString(), "missing" to listOf("backend-nginx:rotated"), "requests_dropped" to 7L,
                "requests_rejected" to 3L, "first_seq_seen" to 5L)),
            data["servers"],
        )
        assertEquals(
            listOf(
                mapOf("service" to "backend", "caller" to "front", "class" to "request", "count" to 20L,
                    "status" to mapOf("2xx" to 18L, "3xx" to 0L, "4xx" to 0L, "5xx" to 2L, "other" to 0L), "error_rate" to 0.1,
                    "p50" to mapOf("le_ms" to 5L), "p95" to mapOf("le_ms" to 1000L), "max_ms" to 200_000L, "filling_count" to 50L),
                mapOf("service" to "observe", "caller" to "alert", "class" to "health", "count" to 4L,
                    "status" to mapOf("2xx" to 4L, "3xx" to 0L, "4xx" to 0L, "5xx" to 0L, "other" to 0L), "error_rate" to 0.0,
                    "p50" to null, "p95" to null, "max_ms" to null, "filling_count" to 0L),
            ),
            // 서버별 몫(by_server)은 따로 덧붙은 칸이다 — 여기서는 선의 기존 칸만 견준다
            edgesWithoutByServer(data),
        )
    }

    @Test
    fun `읽기 진도가 없는 서버의 칸은 모두 채우는 중이고 진도가 2분 넘게 멈춘 서버는 수신 지연이다`() {
        reader.progress = listOf(
            TrafficServerProgress("ci-agent-158", null, null, 0, now.minusSeconds(5)),
            TrafficServerProgress("ci-agent-164", now.minus(Duration.ofMinutes(5)), now.minus(Duration.ofMinutes(2)).minusMillis(1), 3, now.minusSeconds(5)),
            TrafficServerProgress("ci-agent-170", now.minus(Duration.ofMinutes(5)), now.minus(Duration.ofMinutes(2)), 0, now.minusSeconds(5)),
        )
        reader.cellRows = { listOf(cell("ci-agent-158", now.minus(Duration.ofMinutes(4)), count = 9)) }
        val data = data(controller.map(request(), null, null, now))
        @Suppress("UNCHECKED_CAST")
        val servers = (data["servers"] as List<Map<String, Any?>>).associateBy { it["server"] }
        assertEquals(true, servers.getValue("ci-agent-158")["receive_delayed"])
        assertNull(servers.getValue("ci-agent-158")["read_progress_at"])
        assertEquals(true, servers.getValue("ci-agent-164")["receive_delayed"])
        assertEquals(3L, servers.getValue("ci-agent-164")["sequence_gaps"])
        assertEquals(false, servers.getValue("ci-agent-170")["receive_delayed"])
        @Suppress("UNCHECKED_CAST")
        val edge = (data["edges"] as List<Map<String, Any?>>).single()
        assertEquals(0L, edge["count"], "읽기 진도가 없는 서버의 칸을 판정 수치에 넣었다")
        assertEquals(9L, edge["filling_count"])
        assertNull(edge["error_rate"])
    }

    @Test
    fun `시계열은 간격마다 합친 수치와 채우는 중 표시를 내고 갈래의 기본은 request 다`() {
        val progress = Instant.parse("2026-11-25T04:09:00Z")
        reader.progress = listOf(TrafficServerProgress("ci-agent-158", progress, now.minusSeconds(20), 0, now.minusSeconds(20)))
        val from = Instant.parse("2026-11-25T03:10:00Z")
        reader.cellRows = { listOf(
            cell("ci-agent-158", Instant.parse("2026-11-25T03:10:00Z"), count = 3, status5xx = 1),
            cell("ci-agent-164", Instant.parse("2026-11-25T03:10:00Z"), count = 1),
            cell("ci-agent-158", Instant.parse("2026-11-25T04:08:30Z"), count = 2),
        ) }
        val data = data(controller.series(request(), "backend", null, null, null, null, now))
        val query = reader.cellQueries.single()
        assertEquals(TrafficCellQuery(from, now, query.rawSince, "backend", null, TrafficClass.REQUEST), query)
        assertEquals(mapOf("service" to "backend", "caller" to null, "class" to "request", "from" to from.toString(), "to" to now.toString(),
            "step_ms" to 30_000L, "source" to "raw"), data.filterKeys { it in setOf("service", "caller", "class", "from", "to", "step_ms", "source") })
        @Suppress("UNCHECKED_CAST")
        val points = data["points"] as List<Map<String, Any?>>
        assertEquals(listOf("2026-11-25T03:10:00Z", "2026-11-25T04:08:30Z"), points.map { it["at"] })
        assertEquals(4L, points[0]["count"])
        assertEquals(0.25, points[0]["error_rate"])
        assertEquals(true, points[0]["filling"], "진도가 없는 서버(ci-agent-164)의 칸이 섞인 점을 채워진 것으로 보였다")
        assertEquals(true, points[1]["filling"])
        assertNotNull(data["servers"])
    }

    @Test
    fun `요청 구간은 상한 500 개까지 싣고 넘치면 truncated 로 드러낸다`() {
        val line = TrafficRequest("req-1", "backend", "front", "GET", "/api/doc", false, 200, now.minusSeconds(3), 41, null, "200", "blue", 5120)
        reader.spans = { limit -> List(limit) { TrafficSpan("ci-agent-158", line) } }
        val data = data(controller.requests(request(), "req-1", now))
        assertEquals(listOf("req-1" to 501), reader.spanQueries, "넘쳤는지 보려면 하나 더 물어야 한다")
        @Suppress("UNCHECKED_CAST")
        val spans = data["spans"] as List<Map<String, Any?>>
        assertEquals(500, spans.size)
        assertEquals(true, data["truncated"])
        assertEquals(
            mapOf("server" to "ci-agent-158", "service" to "backend", "caller" to "front", "method" to "GET", "path" to "/api/doc", "path_truncated" to false,
                "status" to 200, "end_at" to now.minusSeconds(3).toString(), "duration_ms" to 41L, "upstream_ms" to null, "upstream_status" to "200",
                "slot" to "blue", "bytes_sent" to 5120L),
            spans.first(),
        )
        reader.spans = { listOf(TrafficSpan("ci-agent-158", line)) }
        assertEquals(false, data(controller.requests(request(), "req-1", now))["truncated"])
    }

    // ── 지도의 서버별 몫(by_server) ──────────────────────────────────────────────────────────────────────────────

    /** 서버별 몫의 한 줄에 있는 칸 — 명세(traffic-map-flow 2절 task 01 · 9절)의 꼴 */
    private val serverShareFields = setOf("server", "count", "filling_count", "status", "error_rate", "p50", "p95", "max_ms")
    /** 선의 기존 칸(by_server 를 더하기 전의 답) */
    private val edgeFields = setOf("service", "caller", "class", "count", "status", "error_rate", "p50", "p95", "max_ms", "filling_count")
    private val statusKeys = listOf("2xx", "3xx", "4xx", "5xx", "other")

    /** 읽기 진도 04:09:00 → 경계 04:08:30. 04:08:00 에 시작하는 칸까지 채워진 칸이고 04:08:30 에 시작하는 칸은 채우는 중 */
    private val readProgressAt = Instant.parse("2026-11-25T04:09:00Z")
    private val settledEarlier = Instant.parse("2026-11-25T04:07:30Z")
    private val settledLast = Instant.parse("2026-11-25T04:08:00Z")
    private val fillingStart = Instant.parse("2026-11-25T04:08:30Z")

    private fun progressOf(vararg servers: String) = servers.map { TrafficServerProgress(it, readProgressAt, now.minusSeconds(20), 0, now.minusSeconds(20)) }

    private fun statusOf(status2xx: Long = 0, status3xx: Long = 0, status4xx: Long = 0, status5xx: Long = 0, other: Long = 0) =
        mapOf("2xx" to status2xx, "3xx" to status3xx, "4xx" to status4xx, "5xx" to status5xx, "other" to other)

    /** 상태를 칸마다 정해 만드는 칸 — 요청 수는 상태별 수의 합 */
    private fun cellWithStatus(server: String, start: Instant, status: TrafficStatusCounts, buckets: List<Long>, maxMs: Long?,
                               service: String = "backend", caller: String = "front", trafficClass: TrafficClass = TrafficClass.REQUEST) =
        TrafficCell(server, start, Duration.ofSeconds(30), service, caller, trafficClass,
            TrafficTotals(status.status2xx + status.status3xx + status.status4xx + status.status5xx + status.other, status, buckets, maxMs))

    @Suppress("UNCHECKED_CAST")
    private fun edgeList(data: Map<String, Any?>) = data["edges"] as List<Map<String, Any?>>

    @Suppress("UNCHECKED_CAST")
    private fun serverShares(edge: Map<String, Any?>) = edge["by_server"] as List<Map<String, Any?>>

    private fun edgeOf(data: Map<String, Any?>, service: String, caller: String, trafficClass: String = "request") =
        edgeList(data).single { it["service"] == service && it["caller"] == caller && it["class"] == trafficClass }

    @Test
    fun `선마다 받은 서버별 수를 낸다`() {
        reader.progress = progressOf("ci-agent-9", "ci-agent-10")
        // 저장소가 주는 차례는 서버 이름순이 아니다(ci-agent-9 를 먼저) — 답은 서버 이름의 글자 차례
        reader.cellRows = { listOf(
            cell("ci-agent-9", settledEarlier, count = 10, status5xx = 1, buckets = buckets(0 to 9L, 5 to 1L), maxMs = 300),
            cell("ci-agent-9", settledLast, count = 6, buckets = buckets(2 to 6L), maxMs = 20),
            cell("ci-agent-9", settledLast, count = 4, service = "observe", caller = "alert", trafficClass = TrafficClass.HEALTH, buckets = List(20) { 0L }, maxMs = null),
            cell("ci-agent-10", settledLast, count = 4, status5xx = 2, buckets = buckets(7 to 4L), maxMs = 900),
            cell("ci-agent-10", fillingStart, count = 3, status5xx = 3, buckets = buckets(19 to 3L), maxMs = 500_000),
        ) }
        val data = data(controller.map(request(), null, null, now))

        val requestEdge = edgeOf(data, "backend", "front")
        assertEquals(
            listOf(
                mapOf("server" to "ci-agent-10", "count" to 4L, "filling_count" to 3L, "status" to statusOf(status2xx = 2, status5xx = 2),
                    "error_rate" to 0.5, "p50" to mapOf("le_ms" to 1000L), "p95" to mapOf("le_ms" to 1000L), "max_ms" to 900L),
                mapOf("server" to "ci-agent-9", "count" to 16L, "filling_count" to 0L, "status" to statusOf(status2xx = 15, status5xx = 1),
                    "error_rate" to 1.0 / 16, "p50" to mapOf("le_ms" to 5L), "p95" to mapOf("le_ms" to 250L), "max_ms" to 300L),
            ),
            serverShares(requestEdge),
            "두 서버가 받은 선의 서버별 몫 — 서버마다 그 서버의 칸만으로 낸 수 · 상태 · 오류율 · 분포 · 최대, 채우는 중은 그 서버의 filling_count 에만",
        )
        // 한 서버만 받은 선(헬스)은 한 줄 — 분포가 없으면 백분위 · 최대는 선에서처럼 null
        assertEquals(
            listOf(mapOf("server" to "ci-agent-9", "count" to 4L, "filling_count" to 0L, "status" to statusOf(status2xx = 4), "error_rate" to 0.0,
                "p50" to null, "p95" to null, "max_ms" to null)),
            serverShares(edgeOf(data, "observe", "alert", "health")),
        )
        for (edge in edgeList(data)) for (share in serverShares(edge)) assertEquals(serverShareFields, share.keys, "서버별 몫의 칸 이름: $share")
    }

    @Test
    fun `채우는 중인 칸만 받은 서버는 그 몫의 수가 0 이고 오류율 · 백분위 · 최대가 null 이다`() {
        reader.progress = progressOf("ci-agent-9")                          // ci-agent-12 는 읽기 진도가 없다 — 그 서버의 칸은 모두 채우는 중
        reader.cellRows = { listOf(
            cell("ci-agent-9", settledLast, count = 5, status5xx = 1, buckets = buckets(3 to 5L), maxMs = 45),
            cell("ci-agent-9", fillingStart, count = 2, buckets = buckets(3 to 2L), maxMs = 41),
            cell("ci-agent-12", Instant.parse("2026-11-25T04:06:00Z"), count = 7, status5xx = 7, buckets = buckets(19 to 7L), maxMs = 700_000),
        ) }
        val edge = edgeOf(data(controller.map(request(), null, null, now)), "backend", "front")
        val fillingOnly = serverShares(edge).single { it["server"] == "ci-agent-12" }
        assertEquals(
            mapOf("server" to "ci-agent-12", "count" to 0L, "filling_count" to 7L, "status" to statusOf(), "error_rate" to null,
                "p50" to null, "p95" to null, "max_ms" to null),
            fillingOnly,
            "채우는 중인 칸의 수치(5xx 7 · 700초)가 서버의 몫에 들었거나 몫이 빠졌다",
        )
        assertEquals(
            mapOf("server" to "ci-agent-9", "count" to 5L, "filling_count" to 2L, "status" to statusOf(status2xx = 4, status5xx = 1), "error_rate" to 0.2,
                "p50" to mapOf("le_ms" to 50L), "p95" to mapOf("le_ms" to 50L), "max_ms" to 45L),
            serverShares(edge).single { it["server"] == "ci-agent-9" },
        )
        assertEquals(listOf("ci-agent-12", "ci-agent-9"), serverShares(edge).map { it["server"] })
        assertEquals(9L, edge["filling_count"])
        assertEquals(5L, edge["count"])
    }

    @Test
    fun `서버별 수의 합은 선의 수와 같다`() {
        reader.progress = progressOf("ci-agent-9", "ci-agent-10", "ci-agent-2")   // ci-agent-12 는 진도가 없다
        val servers = listOf("ci-agent-9", "ci-agent-10", "ci-agent-2", "ci-agent-12")
        val lines = listOf(Triple("backend", "front", TrafficClass.REQUEST), Triple("backend", "admin", TrafficClass.REQUEST),
            Triple("observe", "alert", TrafficClass.HEALTH), Triple("llm-wrapper", "backend", TrafficClass.STREAM))
        val starts = listOf(settledEarlier, settledLast, fillingStart)
        reader.cellRows = { buildList {
            for ((serverIndex, server) in servers.withIndex()) for ((lineIndex, line) in lines.withIndex()) for ((startIndex, start) in starts.withIndex()) {
                val seed = serverIndex * 7L + lineIndex * 3L + startIndex
                if (seed % 4 == 3L) continue                                     // 어떤 서버는 어떤 선 · 칸을 받지 않는다
                val status = TrafficStatusCounts(1 + seed % 5, seed % 2, seed % 3, seed % 4, seed % 2)
                val total = status.status2xx + status.status3xx + status.status4xx + status.status5xx + status.other
                val isRequest = line.third == TrafficClass.REQUEST
                add(cellWithStatus(server, start, status, if (isRequest) buckets((seed % 20).toInt() to total) else List(20) { 0L },
                    if (isRequest) 10 + seed else null, line.first, line.second, line.third))
            }
        } }
        val edges = edgeList(data(controller.map(request(), null, null, now)))
        assertEquals(lines.size, edges.size)
        for (edge in edges) {
            val label = "${edge["service"]}/${edge["caller"]}/${edge["class"]}"
            val shares = serverShares(edge)
            assertTrue(shares.size >= 2, "$label — 여러 서버가 받은 선이어야 한다")
            assertEquals(edge["count"], shares.sumOf { it["count"] as Long }, "$label count")
            assertEquals(edge["filling_count"], shares.sumOf { it["filling_count"] as Long }, "$label filling_count")
            @Suppress("UNCHECKED_CAST")
            for (key in statusKeys) assertEquals((edge["status"] as Map<String, Any?>)[key], shares.sumOf { (it["status"] as Map<String, Any?>)[key] as Long }, "$label status.$key")
        }
        // 사례의 세기 — 채우는 중 · 채워진 칸이 모두 들었다(합의 검사가 0 끼리의 비교로 통과하지 않게)
        assertTrue(edges.all { (it["count"] as Long) > 0 && (it["filling_count"] as Long) > 0 }, "사례가 약하다: $edges")
    }

    @Test
    fun `여러 서버가 받은 선은 서버마다 갈린다`() {
        reader.progress = progressOf("ci-agent-9", "ci-agent-10", "ci-agent-2")
        reader.cellRows = { listOf(
            cell("ci-agent-9", settledLast, count = 1),
            cell("ci-agent-2", settledLast, count = 20),
            cell("ci-agent-10", settledEarlier, count = 300),
            cell("ci-agent-10", settledLast, count = 4000),                                                   // 같은 서버의 칸 둘은 한 줄로
            cell("ci-agent-2", settledLast, count = 5, service = "llm-wrapper", caller = "backend"),          // 한 서버만 받은 선
            cell("ci-agent-9", settledLast, count = 60, caller = "admin"),                                    // 같은 서비스 · 다른 호출자는 다른 선
            cell("ci-agent-9", settledLast, count = 7, trafficClass = TrafficClass.HEALTH, buckets = List(20) { 0L }, maxMs = null),  // 같은 선 · 다른 갈래
        ) }
        val data = data(controller.map(request(), null, null, now))
        fun shares(service: String, caller: String, trafficClass: String = "request") =
            serverShares(edgeOf(data, service, caller, trafficClass)).map { it["server"] to it["count"] }
        assertEquals(listOf("ci-agent-10" to 4300L, "ci-agent-2" to 20L, "ci-agent-9" to 1L), shares("backend", "front"), "서버 이름의 글자 차례로 서버마다 한 줄")
        assertEquals(listOf("ci-agent-2" to 5L), shares("llm-wrapper", "backend"))
        assertEquals(listOf("ci-agent-9" to 60L), shares("backend", "admin"))
        assertEquals(listOf("ci-agent-9" to 7L), shares("backend", "front", "health"))
    }

    @Test
    fun `기존 칸과 선의 차례는 그대로다`() {
        reader.progress = progressOf("ci-agent-9", "ci-agent-10")
        reader.summaries = mapOf("ci-agent-9" to TrafficEntrySummary(emptyList(), 0))
        // 저장소가 주는 차례를 뒤섞어 둔다 — 선은 서비스 · 호출자 · 갈래의 글자 차례
        reader.cellRows = { listOf(
            cell("ci-agent-10", settledLast, count = 2, service = "observe", caller = "alert", trafficClass = TrafficClass.HEALTH, buckets = List(20) { 0L }, maxMs = null),
            cell("ci-agent-9", settledLast, count = 3, service = "backend", caller = "front", trafficClass = TrafficClass.STREAM, buckets = List(20) { 0L }, maxMs = null),
            cell("ci-agent-9", fillingStart, count = 9, service = "backend", caller = "front"),
            cell("ci-agent-10", settledLast, count = 8, status5xx = 2, service = "backend", caller = "front", buckets = buckets(4 to 8L), maxMs = 77),
            cell("ci-agent-9", settledLast, count = 5, service = "backend", caller = "admin", buckets = buckets(1 to 5L), maxMs = 9),
            cell("ci-agent-10", settledLast, count = 6, service = "backend", caller = "front", trafficClass = TrafficClass.HEALTH, buckets = List(20) { 0L }, maxMs = null),
        ) }
        val response = controller.map(request(), null, null, now)
        assertEquals(200, response.statusCode.value())
        val data = data(response)
        assertEquals(setOf("from", "to", "servers", "edges"), data.keys, "답의 윗단 칸")
        val edges = edgeList(data)
        assertEquals(
            listOf(Triple("backend", "admin", "request"), Triple("backend", "front", "health"), Triple("backend", "front", "request"),
                Triple("backend", "front", "stream"), Triple("observe", "alert", "health")),
            edges.map { Triple(it["service"], it["caller"], it["class"]) },
            "선의 수와 차례",
        )
        for (edge in edges) assertEquals(edgeFields + "by_server", edge.keys, "선의 칸 = 기존 칸 + by_server: $edge")
        // 한 서버만 받은 선은 선의 기존 칸 값이 그 서버의 몫과 같다 — 선의 값이 서버 몫 계산 때문에 바뀌지 않았다
        val singleServerEdges = edges.filter { serverShares(it).size == 1 }
        assertEquals(4, singleServerEdges.size)
        for (edge in singleServerEdges) {
            val share = serverShares(edge).single()
            assertEquals(edge - setOf("service", "caller", "class", "by_server"), share - "server", "${edge["service"]}/${edge["caller"]}/${edge["class"]}")
        }
        val front = edgeOf(data, "backend", "front")
        assertEquals(listOf("ci-agent-10", "ci-agent-9"), serverShares(front).map { it["server"] })
        assertEquals(8L, front["count"])
        assertEquals(9L, front["filling_count"])
        assertEquals(0.25, front["error_rate"])
        assertEquals(mapOf("le_ms" to 100L), front["p50"])
        assertEquals(77L, front["max_ms"])
    }

    @Test
    fun `선이 없으면 edges 는 빈 목록이다`() {
        reader.progress = progressOf("ci-agent-9")
        val data = data(controller.map(request(), null, null, now))
        assertEquals(emptyList<Any?>(), data["edges"])
        assertEquals(setOf("from", "to", "servers", "edges"), data.keys)
    }

    @Test
    fun `DB 오류는 503 query_failed 이고 시간 초과는 504 query_timeout 이다`() {
        reader.failure = DataAccessResourceFailureException("connection refused")
        assertEquals(503, controller.map(request(), null, null, now).statusCode.value())
        assertEquals("query_failed", errorCode(controller.requests(request(), "req-1", now)))
        reader.failure = QueryTimeoutException("canceling statement due to statement timeout")
        val timedOut = controller.series(request(), "backend", null, null, null, null, now)
        assertEquals(504, timedOut.statusCode.value())
        assertEquals("query_timeout", errorCode(timedOut))
    }
}
