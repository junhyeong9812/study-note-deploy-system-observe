package xyz.junproject.observe.log

import ch.qos.logback.classic.AsyncAppender
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.LoggerContext
import ch.qos.logback.classic.joran.JoranConfigurator
import ch.qos.logback.classic.util.LogbackMDCAdapter
import java.io.ByteArrayOutputStream
import java.io.PrintStream

/** 운영과 같은 `logback-spring.xml` 을 통째로 읽어 띄우는 받침 — 테스트가 보내기의 앞단(AsyncAppender · ThresholdFilter)까지 함께 시험한다 */
object LogStreamConfiguration {
    const val SPRING_XML = "logback-spring.xml"

    /** Spring Boot 가 설정 파일 없이 하던 출력(기본 + 콘솔) — 보내기를 더하기 전의 출력의 기준 */
    const val BOOT_DEFAULT_XML = """<configuration>
  <include resource="org/springframework/boot/logging/logback/defaults.xml"/>
  <include resource="org/springframework/boot/logging/logback/console-appender.xml"/>
  <root level="INFO"><appender-ref ref="CONSOLE"/></root>
</configuration>"""

    /** [context] 를 비우고 [xml](없으면 클래스패스의 logback-spring.xml) 로 띄운다. [redisUrl] 이 null 이면 LOG_REDIS_URL 을 두지 않는다 */
    fun configure(context: LoggerContext, redisUrl: String?, xml: String? = null) {
        context.reset()
        context.statusManager.clear()
        if (context.mdcAdapter == null) context.mdcAdapter = LogbackMDCAdapter()   // 새로 만든 맥락에는 없다 — 없으면 출력 · 보내기가 모두 조용히 실패한다
        if (redisUrl != null) context.putProperty("LOG_REDIS_URL", redisUrl)
        val configurator = JoranConfigurator().apply { setContext(context) }
        if (xml == null) {
            val resource = checkNotNull(javaClass.classLoader.getResource(SPRING_XML)) { "$SPRING_XML 이 클래스패스에 없다" }
            configurator.doConfigure(resource)
        } else {
            configurator.doConfigure(xml.byteInputStream())
        }
        val errors = context.statusManager.copyOfStatusList.filter { it.level >= ch.qos.logback.core.status.Status.ERROR }
        check(errors.isEmpty()) { "설정을 읽다 오류: $errors" }
        context.start()   // 멈춘 맥락(새로 만든 것 · stop 한 것)은 사건을 appender 로 흘리지 않는다
    }

    /** 띄운 설정의 보내는 appender(AsyncAppender `LOG_STREAM` 뒤의 `LOG_STREAM_SENDER`) */
    fun sender(context: LoggerContext): LogStreamAppender {
        val async = context.getLogger(Logger.ROOT_LOGGER_NAME).getAppender("LOG_STREAM") as AsyncAppender
        return async.getAppender("LOG_STREAM_SENDER") as LogStreamAppender
    }

    /** [block] 동안 표준 출력에 나간 글을 모은다(콘솔 appender 는 쓸 때마다 System.out 을 찾는다) */
    fun captureStandardOutput(block: () -> Unit): String {
        val original = System.out
        val captured = ByteArrayOutputStream()
        System.setOut(PrintStream(captured, true, Charsets.UTF_8))
        try {
            block()
        } finally {
            System.out.flush()
            System.setOut(original)
        }
        return captured.toString(Charsets.UTF_8)
    }
}
