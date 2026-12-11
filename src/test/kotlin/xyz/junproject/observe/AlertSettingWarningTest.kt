package xyz.junproject.observe

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.slf4j.LoggerFactory

/**
 * 알림 경로의 감시(명세 2026-12-11 alert-path-watch 2절 [observe]) — 알림 서버 주소(`observe.alert.events-url`)나 비밀값(`observe.alert.secret`)
 * 가운데 하나라도 비어 있으면 시작할 때(알림 보내는 쪽을 만들 때) 경고 한 줄 — 어느 것이 비었는지만, 값은 찍지 않는다.
 */
class AlertSettingWarningTest {
    private val url = "http://alert-stand-in.example:18080/events"
    private val secret = "s3cret-value-never-logged-7f3a"
    private val appender = ListAppender<ILoggingEvent>().also { it.start(); (LoggerFactory.getLogger("observe") as Logger).addAppender(it) }
    @AfterEach fun detach() { (LoggerFactory.getLogger("observe") as Logger).detachAppender(appender) }

    private fun startWith(eventsUrl: String, alertSecret: String): List<ILoggingEvent> {
        appender.list.clear()
        ObserveConfiguration().httpAlertSender(eventsUrl, alertSecret, 3000)
        return appender.list.toList()
    }

    private fun settingWarnings(events: List<ILoggingEvent>) =
        events.filter { it.level == Level.WARN && it.formattedMessage.contains("not configured") }

    /** 남긴 모든 줄(글과 인자)에 [value] 가 없다 */
    private fun assertNotLogged(events: List<ILoggingEvent>, value: String, what: String) {
        for (event in events) {
            assertFalse(event.formattedMessage.contains(value), "$what 이 로그에 찍혔다: ${event.formattedMessage}")
            assertFalse(event.argumentArray.orEmpty().any { it.toString().contains(value) }, "$what 이 로그의 인자에 실렸다")
        }
    }

    @Test
    fun `알림 설정이 비어 있으면 시작할 때 경고한다`() {
        val urlOnly = settingWarnings(startWith("", secret))
        assertEquals(1, urlOnly.size, "주소만 비었을 때 경고가 한 줄이 아니다: ${urlOnly.map { it.formattedMessage }}")
        assertTrue(urlOnly.single().formattedMessage.contains("events url"), "비어 있는 것(주소)을 말하지 않는다: ${urlOnly.single().formattedMessage}")
        assertFalse(urlOnly.single().formattedMessage.contains("secret"), "비지 않은 비밀값을 비었다고 했다: ${urlOnly.single().formattedMessage}")

        val secretOnly = settingWarnings(startWith(url, ""))
        assertEquals(1, secretOnly.size, "비밀값만 비었을 때 경고가 한 줄이 아니다: ${secretOnly.map { it.formattedMessage }}")
        assertTrue(secretOnly.single().formattedMessage.contains("secret"), "비어 있는 것(비밀값)을 말하지 않는다: ${secretOnly.single().formattedMessage}")
        assertFalse(secretOnly.single().formattedMessage.contains("events url"), "비지 않은 주소를 비었다고 했다: ${secretOnly.single().formattedMessage}")

        val both = settingWarnings(startWith("", ""))
        assertEquals(1, both.size, "둘 다 비었을 때 경고가 한 줄이 아니다: ${both.map { it.formattedMessage }}")
        assertTrue(both.single().formattedMessage.let { it.contains("events url") && it.contains("secret") }, "둘 다 비었다고 말하지 않는다: ${both.single().formattedMessage}")

        val blankSecret = settingWarnings(startWith(url, "   "))
        assertEquals(1, blankSecret.size, "공백뿐인 비밀값을 비어 있는 것으로 보지 않았다")
    }

    @Test
    fun `알림 설정이 다 있으면 시작할 때 경고하지 않는다`() {
        val events = startWith(url, secret)
        assertEquals(emptyList<String>(), events.filter { it.level.isGreaterOrEqual(Level.WARN) }.map { it.formattedMessage })
    }

    @Test
    fun `알림 설정의 경고에 비밀값과 주소가 찍히지 않는다`() {
        val urlMissing = startWith("", secret)
        assertEquals(1, settingWarnings(urlMissing).size, "준비: 주소가 비어 경고가 나와야 한다")
        assertNotLogged(urlMissing, secret, "비밀값")

        val secretMissing = startWith(url, "")
        assertEquals(1, settingWarnings(secretMissing).size, "준비: 비밀값이 비어 경고가 나와야 한다")
        assertNotLogged(secretMissing, url, "알림 서버 주소")
        assertNotLogged(secretMissing, "alert-stand-in", "알림 서버 주소")
    }
}
