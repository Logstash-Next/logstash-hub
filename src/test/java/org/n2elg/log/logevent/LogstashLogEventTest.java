package org.n2elg.log.logevent;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.json.JsonMapper;

class LogstashLogEventTest {

    private final JsonMapper mapper = new JsonMapper();

    @Test
    void readsLogstashFieldNamesAfterThePackageMove() {
        LogstashLogEvent event = mapper.readValue("""
                {"@timestamp":"2026-12-09T00:00:00Z","@version":"1","message":"hello",
                 "logger_name":"Service","thread_name":"worker","level":"WARN","source_host":"host",
                 "PID":"42","serviceName":"api","caller_method_name":"save","caller_class_name":"Service",
                 "caller_line_number":"17","caller_file_name":"Service.java","transactionId":"tx-1",
                 "stackTrace":"failure\\nat save"}
                """, LogstashLogEvent.class);

        assertAll(
                () -> assertEquals("2026-12-09T00:00:00Z", event.getTimestamp()),
                () -> assertEquals("1", event.getVersion()),
                () -> assertEquals("hello", event.getMessage()),
                () -> assertEquals("Service", event.getLoggerName()),
                () -> assertEquals("worker", event.getThreadName()),
                () -> assertEquals("WARN", event.getLevel()),
                () -> assertEquals("host", event.getSourceHost()),
                () -> assertEquals("42", event.getPID()),
                () -> assertEquals("api", event.getServiceName()),
                () -> assertEquals("save", event.getCallerMethodName()),
                () -> assertEquals("Service", event.getCallerClassName()),
                () -> assertEquals("17", event.getCallerLineNumber()),
                () -> assertEquals("Service.java", event.getCallerFileName()),
                () -> assertEquals("tx-1", event.getTransactionId()),
                () -> assertEquals("failure\nat save", event.getStackTrace()));
    }

    @Test
    void missingOptionalFieldsKeepTheirDefaults() {
        LogstashLogEvent event = mapper.readValue("{}", LogstashLogEvent.class);

        assertEquals("", event.getPID());
        assertEquals("unknown-service", event.getServiceName());
        assertEquals("?", event.getCallerMethodName());
        assertNull(event.getTimestamp());
        assertNull(event.getStackTrace());
    }

    @Test
    void serializationUsesWireNamesAndOmitsNullFields() {
        String json = """
                {"@timestamp":"2026-12-09T00:00:00Z","@version":"1","message":"hello",
                 "logger_name":"Service","thread_name":"worker","level":"INFO","source_host":"host",
                 "PID":"42","serviceName":"api","caller_method_name":"save"}
                """;
        LogstashLogEvent event = mapper.readValue(json, LogstashLogEvent.class);

        assertEquals(mapper.readTree(json), mapper.readTree(mapper.writeValueAsString(event)));
    }
}
