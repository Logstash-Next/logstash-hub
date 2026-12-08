package org.n2elg.log.configuration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.CloseableThreadContext;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.async.AsyncLoggerConfig;
import org.apache.logging.log4j.core.config.ConfigurationSource;
import org.apache.logging.log4j.core.config.xml.XmlConfiguration;
import org.apache.logging.log4j.status.StatusData;
import org.apache.logging.log4j.status.StatusListener;
import org.apache.logging.log4j.status.StatusLogger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LoggingConfigurationTest {

    @TempDir
    Path logDirectory;

    @Test
    void componentPropertiesArePackagedUnderTheRecognizedFilename() throws Exception {
        Properties properties = new Properties();
        try (InputStream resource = getClass().getResourceAsStream("/log4j2.component.properties")) {
            assertNotNull(resource);
            properties.load(resource);
        }
        assertEquals("log4j2.xml", properties.getProperty("log4j2.configurationFile"));
        assertEquals("4096", properties.getProperty("log4j2.layoutStringBuilderMaxSize"));
    }

    @Test
    void productionConfigurationInitializesAndFlushesServiceMessagesOnShutdown() throws Exception {
        String xml;
        try (InputStream resource = getClass().getResourceAsStream("/log4j2.xml")) {
            assertNotNull(resource);
            xml = new String(resource.readAllBytes(), StandardCharsets.UTF_8);
        }
        // Isolate filesystem writes while retaining the production appenders, policies and loggers.
        String directory = logDirectory.toUri().getPath().replace("&", "&amp;").replace("\"", "&quot;");
        xml = xml.replace("${env:LOG_FOLDER:-logs}", directory)
                .replace("${sys:CON_LOG_PATH:-xds_logs}", directory)
                .replace("${env:LOG_NAME:-logstash-hub}", "application");
        List<String> configurationErrors = new CopyOnWriteArrayList<>();
        StatusListener listener = new StatusListener() {
            @Override
            public Level getStatusLevel() {
                return Level.WARN;
            }

            @Override
            public void log(StatusData data) {
                configurationErrors.add(data.getFormattedStatus());
            }

            @Override
            public void close() {
            }
        };
        StatusLogger statusLogger = StatusLogger.getLogger();
        statusLogger.registerListener(listener);
        LoggerContext context = new LoggerContext("production-configuration-test");
        try (InputStream source = new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8))) {
            XmlConfiguration configuration = new XmlConfiguration(context, new ConfigurationSource(source));
            context.start(configuration);
            assertEquals(List.of(), configurationErrors, "Production configuration must initialize without warnings");
            assertEquals(Set.of("Console", "LogstashHubFileAppender", "ServicesLogAppender"),
                    configuration.getAppenders().keySet());
            assertInstanceOf(AsyncLoggerConfig.class, configuration.getRootLogger());
            assertEquals(Set.of("Console", "LogstashHubFileAppender"),
                    configuration.getRootLogger().getAppenders().keySet());
            var writer = configuration.getLoggerConfig("org.n2elg.log.logstash.writer");
            assertInstanceOf(AsyncLoggerConfig.class, writer);
            assertFalse(writer.isAdditive());
            assertEquals(Set.of("ServicesLogAppender"), writer.getAppenders().keySet());

            try (var ignored = CloseableThreadContext
                    .put("TS", "2026-12-09T00:00:00Z").put("LL", "WARN")
                    .put("HN", "test-host").put("SN", "test-service")
                    .put("PID", "42").put("TX_ID", "transaction-1").put("UN", "tester")) {
                context.getLogger("org.n2elg.log.logstash.writer").info("service-message");
            }
            assertTrue(context.stop(5, TimeUnit.SECONDS));
            assertEquals("2026-12-09T00:00:00Z WARN [h:test-host] [s:test-service] [pid:42] "
                    + "[txId:transaction-1] [u:tester] service-message" + System.lineSeparator(),
                    Files.readString(logDirectory.resolve("Hub.log")));
            assertEquals("", Files.readString(logDirectory.resolve("application.log")),
                    "The non-additive service logger must not duplicate records in the application log");
            assertEquals(List.of(), configurationErrors);
        } finally {
            context.stop(5, TimeUnit.SECONDS);
            statusLogger.removeListener(listener);
        }
    }
}
