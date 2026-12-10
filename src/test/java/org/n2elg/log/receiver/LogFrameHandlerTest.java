package org.n2elg.log.receiver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.DefaultChannelId;
import io.netty.channel.embedded.EmbeddedChannel;
import tools.jackson.databind.json.JsonMapper;

class LogFrameHandlerTest {

    private static final JsonMapper JSON = new JsonMapper();
    private final FreeMsgAsyncExecutor releaseExecutor = new FreeMsgAsyncExecutor(1024);
    private final List<EmbeddedChannel> channels = new ArrayList<>();
    private final List<ByteBuf> buffers = new ArrayList<>();

    @AfterEach
    void close() throws InterruptedException {
        try {
            for (EmbeddedChannel channel : channels) {
                channel.finishAndReleaseAll();
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (buffers.stream().anyMatch(buffer -> buffer.refCnt() != 0) && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            for (ByteBuf buffer : buffers) {
                assertEquals(0, buffer.refCnt(), "Every incoming buffer must be released, including partial packets");
            }
        } finally {
            releaseExecutor.shutdown();
        }
    }

    @Test
    void forwardsAStandardLogstashEncoderEventWithTheSystemLineSeparator() {
        EmbeddedChannel channel = channel();
        String event = event("Order accepted", System.lineSeparator());

        assertTrue(send(channel, event));
        assertEquals(event, channel.readInbound());
        assertNull(channel.readInbound());
    }

    @ParameterizedTest
    @ValueSource(strings = { "\n", "\r\n" })
    void forwardsCoalescedEncoderEventsWithUnixOrWindowsLineSeparators(String separator) {
        EmbeddedChannel channel = channel();
        String batch = event("Order accepted", separator) + event("Order shipped", separator);

        assertTrue(send(channel, batch));
        assertEquals(batch, channel.readInbound());
        assertNull(channel.readInbound());
    }

    @ParameterizedTest
    @ValueSource(strings = { "\n", "\r\n" })
    void reassemblesAnEncoderStreamSplitAtEveryByteBoundary(String separator) {
        EmbeddedChannel channel = channel();
        String first = event("Order accepted", separator);
        String second = event("Order shipped", separator);
        byte[] bytes = first.getBytes(StandardCharsets.UTF_8);

        for (int split = 1; split < bytes.length; split++) {
            // TCP may split inside a field, before the separator, or between CR and LF.
            send(channel, bytes, 0, split);
            String output = readAvailable(channel);
            send(channel, bytes, split, bytes.length - split);
            output += readAvailable(channel);
            send(channel, second);
            output += readAvailable(channel);

            // A channelRead callback need not correspond to exactly one encoder event.
            assertEquals(first + second, output, "The stream changed at byte boundary " + split);
        }
    }

    @Test
    void emitsCompleteEventsAndRetainsTheNextPartialEncoderEvent() {
        EmbeddedChannel channel = channel();
        String first = event("Order accepted", "\n");
        String second = event("Order shipped", "\n");
        String third = event("Order delivered", "\n");
        int split = second.indexOf("shipped") + 3;

        assertTrue(send(channel, first + second.substring(0, split)));
        assertEquals(first, channel.readInbound());
        assertNull(channel.readInbound());
        assertFalse(send(channel, second.substring(split, split + 2)));
        assertTrue(send(channel, second.substring(split + 2) + third));
        assertEquals(second + third, channel.readInbound());
        assertNull(channel.readInbound());
    }

    @Test
    void keepsPartialEncoderEventsFromDifferentConnectionsSeparate() {
        EmbeddedChannel firstChannel = channel();
        EmbeddedChannel secondChannel = channel();
        String first = event("Order accepted", "\n");
        String second = event("Payment accepted", "\n");
        int firstSplit = first.indexOf("Order") + 2;
        int secondSplit = second.indexOf("Payment") + 3;

        assertFalse(send(firstChannel, first.substring(0, firstSplit)));
        assertFalse(send(secondChannel, second.substring(0, secondSplit)));
        assertTrue(send(secondChannel, second.substring(secondSplit)));
        assertTrue(send(firstChannel, first.substring(firstSplit)));
        assertEquals(first, firstChannel.readInbound());
        assertEquals(second, secondChannel.readInbound());
        assertNull(firstChannel.readInbound());
        assertNull(secondChannel.readInbound());
    }

    @Test
    void preservesMdcCallerDataTagsAndNestedCustomFields() {
        EmbeddedChannel channel = channel();
        String event = event("Order accepted", "\n", Map.of(
                "transactionId", "tx-42", "serviceName", "orders", "PID", "1234",
                "caller_class_name", "com.example.OrderService", "caller_method_name", "submit",
                "caller_file_name", "OrderService.java", "caller_line_number", 42,
                "tags", List.of("AUDIT"),
                "order", Map.of("id", 42, "items", List.of(Map.of("sku", "A1", "quantity", 2)))));
        int split = event.indexOf("quantity");

        assertFalse(send(channel, event.substring(0, split)));
        assertTrue(send(channel, event.substring(split)));
        assertEquals(event, channel.readInbound());
        assertNull(channel.readInbound());
    }

    @Test
    void escapedMessageAndStackTraceNewlinesAreNotEventSeparators() {
        EmbeddedChannel channel = channel();
        String event = event("Order failed\nRetry scheduled", "\r\n", Map.of(
                "level", "ERROR", "level_value", 40000,
                "stack_trace", "java.lang.IllegalStateException: failed\r\n"
                        + "\tat com.example.OrderService.submit(OrderService.java:42)\r\n"));
        int split = event.indexOf("\\r\\n") + 1;

        assertFalse(send(channel, event.substring(0, split)));
        assertTrue(send(channel, event.substring(split)));
        assertEquals(event, channel.readInbound());
        assertNull(channel.readInbound());
    }

    @ParameterizedTest
    @ValueSource(strings = { "\n", "\r\n" })
    void preservesNestedCausesAndSuppressedExceptions(String separator) {
        EmbeddedChannel channel = channel();
        String stackTrace = String.join(separator,
                "java.lang.IllegalStateException: Unable to submit order",
                "\tat com.example.OrderService.submit(OrderService.java:42)",
                "\tSuppressed: java.io.IOException: Unable to close connection",
                "\t\tat com.example.OrderRepository.close(OrderRepository.java:91)",
                "Caused by: java.sql.SQLException: Transaction failed",
                "\tat com.example.OrderRepository.save(OrderRepository.java:67)",
                "\t... 1 common frames omitted",
                "Caused by: java.net.SocketTimeoutException: Read timed out",
                "\tat java.base/sun.nio.ch.NioSocketImpl.timedRead(NioSocketImpl.java:278)",
                "\t... 2 common frames omitted") + separator;
        String payload = exceptionEvent("Unable to submit order", stackTrace, separator);

        assertTrue(send(channel, payload));
        assertEquals(payload, channel.readInbound());
        assertNull(channel.readInbound());
    }

    @ParameterizedTest
    @ValueSource(ints = { 1, 7, 64 })
    void reassemblesExceptionLogsWithEscapedQuotesPathsAndStackFrames(int chunkSize) {
        EmbeddedChannel channel = channel();
        String stackTrace = "java.io.IOException: Cannot open \"C:\\logs\\orders.log\"\r\n"
                + "\tat com.example.OrderWriter.open(OrderWriter.java:28)\r\n"
                + "Caused by: java.nio.file.AccessDeniedException: C:\\logs\\orders.log\r\n"
                + "\tat com.example.OrderWriter.write(OrderWriter.java:51)\r\n";
        String payload = exceptionEvent("Failed to write \"orders.log\"", stackTrace, "\n");
        byte[] bytes = payload.getBytes(StandardCharsets.UTF_8);
        StringBuilder output = new StringBuilder();

        // Split the encoded JSON, including its escaped quotes, backslashes, CR/LF and tabs.
        for (int offset = 0; offset < bytes.length; offset += chunkSize) {
            send(channel, bytes, offset, Math.min(chunkSize, bytes.length - offset));
            output.append(readAvailable(channel));
        }
        String next = event("Writer recovered", "\n");
        send(channel, next);
        output.append(readAvailable(channel));

        assertEquals(payload + next, output.toString());
        assertNull(channel.readInbound());
    }

    @ParameterizedTest
    @ValueSource(strings = { "\n", "\r\n" })
    void forwardsMixedNormalAndExceptionLogsInOrder(String separator) {
        EmbeddedChannel channel = channel();
        String firstFailure = exceptionEvent("Order submission failed",
                "java.lang.IllegalArgumentException: Invalid order" + separator
                        + "\tat com.example.OrderService.submit(OrderService.java:42)" + separator,
                separator);
        String secondFailure = exceptionEvent("Retry failed",
                "java.net.SocketTimeoutException: Read timed out" + separator
                        + "\tat com.example.OrderClient.send(OrderClient.java:73)" + separator,
                separator);
        String batch = event("Submitting order", separator) + firstFailure
                + secondFailure + event("Order queued for retry", separator);

        assertTrue(send(channel, batch));
        assertEquals(batch, channel.readInbound());
        assertNull(channel.readInbound());
    }

    @Test
    void retainsAPartialStackTraceWhileEmittingThePrecedingCompleteLog() {
        EmbeddedChannel channel = channel();
        String before = event("Submitting order", "\n");
        String failure = exceptionEvent("Order submission failed",
                "java.lang.IllegalStateException: Submission failed\n"
                        + "\tat com.example.OrderService.submit(OrderService.java:42)\n"
                        + "Caused by: java.sql.SQLException: Connection unavailable\n"
                        + "\tat com.example.OrderRepository.save(OrderRepository.java:67)\n",
                "\n");
        String after = event("Order queued for retry", "\n");
        int firstSplit = failure.indexOf("Caused by:") + 4;
        int secondSplit = failure.indexOf("OrderRepository") + 5;

        assertTrue(send(channel, before + failure.substring(0, firstSplit)));
        assertEquals(before, channel.readInbound());
        assertNull(channel.readInbound());
        assertFalse(send(channel, failure.substring(firstSplit, secondSplit)));
        assertNull(channel.readInbound());
        assertTrue(send(channel, failure.substring(secondSplit) + after));
        assertEquals(failure + after, channel.readInbound());
        assertNull(channel.readInbound());
    }

    @Test
    void reassemblesALargeExceptionLogWithoutLosingStackFrames() {
        EmbeddedChannel channel = channel();
        StringBuilder stackTrace = new StringBuilder("java.lang.StackOverflowError\n");
        for (int frame = 0; frame < 500; frame++) {
            stackTrace.append("\tat com.example.OrderService.resolve(OrderService.java:")
                    .append(frame + 1).append(")\n");
        }
        String payload = exceptionEvent("Order resolution failed", stackTrace.toString(), "\n");
        byte[] bytes = payload.getBytes(StandardCharsets.UTF_8);
        // Keep the closing object brace and LF together in the final packet.
        int bodyLength = bytes.length - 2;
        for (int offset = 0; offset < bodyLength; offset += 1024) {
            assertFalse(send(channel, bytes, offset, Math.min(1024, bodyLength - offset)),
                    "The incomplete exception log must not be dispatched");
        }

        assertTrue(send(channel, bytes, bodyLength, 2));
        assertEquals(payload, channel.readInbound());
        assertNull(channel.readInbound());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            """
            {"@timestamp":"2026-12-09T02:00:00.000+08:00","@version":"1",\
            "message":"Order accepted","logger_name":"com.example.OrderService",\
            "thread_name":"http-nio-8080-exec-1","level":"INFO","level_value":20000}
            """,
            """
            {"@timestamp":"2026-12-09T02:00:01.000+08:00","@version":"1",\
            "message":"Order \\"42\\" accepted","logger_name":"com.example.OrderService",\
            "thread_name":"http-nio-8080-exec-1","level":"INFO","level_value":20000,\
            "transactionId":"tx-42","serviceName":"orders"}
            """,
            """
            {"@timestamp":"2026-12-09T02:00:02.000+08:00","@version":"1",\
            "message":"Received order","logger_name":"com.example.OrderService",\
            "thread_name":"http-nio-8080-exec-1","level":"INFO","level_value":20000,\
            "order":{"id":42,"items":[{"sku":"A1","quantity":2}]}}
            """
    })
    void preservesLogstashJsonPayloadAcrossPackets(String payload) {
        EmbeddedChannel channel = channel();
        // Each parameter is a complete JSON event, including the encoder's trailing LF.
        assertTrue(JSON.readTree(payload).isObject(), "The fixture must be a JSON object");
        String event = payload;
        byte[] bytes = event.getBytes(StandardCharsets.UTF_8);

        // Includes splits within JSON escape sequences, not just between JSON fields.
        for (int split = 1; split < bytes.length - 1; split++) {
            assertFalse(send(channel, bytes, 0, split), "Premature event at byte boundary " + split);
            assertTrue(send(channel, bytes, split, bytes.length - split));
            assertEquals(event, channel.readInbound());
            assertNull(channel.readInbound());
        }
    }

    @Test
    void preservesUtf8InACompleteLogstashJsonPayload() {
        EmbeddedChannel channel = channel();
        String event = event("订单已创建", "\n");
        byte[] bytes = event.getBytes(StandardCharsets.UTF_8);

        assertTrue(send(channel, bytes, 0, bytes.length));
        assertEquals(event, channel.readInbound());
        assertNull(channel.readInbound());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "unexpected }", "expected {", "nested {{ braces }} and }",
            "quoted \"}\" and \"{\"", "backslash before brace \\}",
            "backslash then quote \\\"} and {", "trailing backslash \\",
            "two trailing backslashes \\\\", "three trailing backslashes \\\\\\"
    })
    void ignoresBracesInStringsAcrossEveryPacketBoundary(String message) {
        EmbeddedChannel channel = channel();
        String payload = JSON.writeValueAsString(Map.of("message", message)) + "\n";
        byte[] bytes = payload.getBytes(StandardCharsets.UTF_8);
        assertEquals(message, JSON.readTree(payload).get("message").asString());

        // Keep the final object brace and LF together. Every earlier split must
        // wait, including splits between a backslash and an escaped quote.
        for (int split = 1; split < bytes.length - 1; split++) {
            assertFalse(send(channel, bytes, 0, split), "Premature frame at byte boundary " + split);
            assertNull(channel.readInbound());
            assertTrue(send(channel, bytes, split, bytes.length - split));
            assertEquals(payload, channel.readInbound());
            assertNull(channel.readInbound());
        }
    }

    @Test
    void handlesBracesInKeysAndNestedValuesWithoutMergingTheFollowingPartialEvent() {
        EmbeddedChannel channel = channel();
        String first = JSON.writeValueAsString(Map.of("key}with{braces", Map.of(
                "items", List.of(Map.of("message", "unexpected }"), Map.of("message", "expected {"))))) + "\n";
        String second = "{\"message\":\"next } event\"}\n";
        int split = second.indexOf('}') + 1;

        assertTrue(send(channel, first + second.substring(0, split)));
        assertEquals(first, channel.readInbound());
        assertNull(channel.readInbound());
        assertTrue(send(channel, second.substring(split)));
        assertEquals(second, channel.readInbound());
        assertNull(channel.readInbound());

        assertTrue(send(channel, first + second));
        assertEquals(first + second, channel.readInbound());
        assertNull(channel.readInbound());
    }

    @Test
    void emptyBufferDoesNotDiscardAPartialEncoderEvent() {
        EmbeddedChannel channel = channel();
        String event = event("Order accepted", "\n");
        int split = event.indexOf("accepted") + 3;

        assertFalse(send(channel, ""));
        assertFalse(send(channel, event.substring(0, split)));
        assertFalse(send(channel, ""));
        assertTrue(send(channel, event.substring(split)));
        assertEquals(event, channel.readInbound());
        assertNull(channel.readInbound());
    }

    @Test
    void releasesInputEvenWhenADownstreamHandlerThrows() {
        EmbeddedChannel channel = channel();
        IllegalStateException failure = new IllegalStateException("downstream failure");
        channel.pipeline().addLast(new ChannelInboundHandlerAdapter() {
            @Override
            public void channelRead(ChannelHandlerContext context, Object message) {
                throw failure;
            }
        });

        assertSame(failure, assertThrows(IllegalStateException.class,
                () -> send(channel, event("Order accepted", "\n"))));
    }

    @Test
    void reassemblesMultiByteUtf8CharactersSplitAcrossPackets() {
        EmbeddedChannel channel = channel();
        String expected = event("订单支付成功 🎉 日本語テスト", "\n");
        byte[] utf8 = expected.getBytes(StandardCharsets.UTF_8);

        // Split right inside 3-byte CJK and 4-byte emoji UTF-8 sequences.
        int firstSplit = expected.indexOf("订单") + 1;
        int emojiByteOffset = expected.substring(0, expected.indexOf("🎉")).getBytes(StandardCharsets.UTF_8).length + 2;
        assertTrue(firstSplit < emojiByteOffset && emojiByteOffset < utf8.length);
        assertFalse(send(channel, utf8, 0, firstSplit));
        assertFalse(send(channel, utf8, firstSplit, emojiByteOffset - firstSplit));
        assertTrue(send(channel, utf8, emojiByteOffset, utf8.length - emojiByteOffset));

        assertEquals(expected, channel.readInbound());
        assertNull(channel.readInbound());
    }

    @Test
    void handlesEscapedQuotesAndTrailingBackslashesSplitAcrossPackets() {
        EmbeddedChannel channel = channel();
        // Odd backslash before quote: \" is escaped and does not close the string.
        String escapedQuoteEvent = "{\"message\":\"prefix \\\" } still inside\"}\n";
        int splitAtEscapedQuote = escapedQuoteEvent.indexOf("\\\"") + 1;
        assertFalse(send(channel, escapedQuoteEvent.substring(0, splitAtEscapedQuote)));
        assertTrue(send(channel, escapedQuoteEvent.substring(splitAtEscapedQuote)));
        assertEquals(escapedQuoteEvent, channel.readInbound());
        assertNull(channel.readInbound());

        // Even backslashes before quote: \\" closes the string, so } closes the JSON object.
        String evenBackslashEvent = "{\"message\":\"path\\\\\"}\n";
        int splitBeforeClosingQuote = evenBackslashEvent.indexOf("\\\\\"") + 2;
        assertFalse(send(channel, evenBackslashEvent.substring(0, splitBeforeClosingQuote)));
        assertTrue(send(channel, evenBackslashEvent.substring(splitBeforeClosingQuote)));
        assertEquals(evenBackslashEvent, channel.readInbound());
        assertNull(channel.readInbound());
    }

    @Test
    void honorsNonZeroReaderIndexOnIncomingByteBuf() {
        EmbeddedChannel channel = channel();
        String first = event("Fast path non-zero readerIndex", "\n");
        byte[] firstBytes = ("IGNORED_PREFIX" + first).getBytes(StandardCharsets.UTF_8);
        ByteBuf firstBuf = Unpooled.buffer(firstBytes.length);
        firstBuf.writeBytes(firstBytes);
        firstBuf.readerIndex("IGNORED_PREFIX".length());
        buffers.add(firstBuf);

        assertTrue(channel.writeInbound(firstBuf));
        assertEquals(first, channel.readInbound());
        assertNull(channel.readInbound());

        // Also verify non-zero readerIndex when appending to a pending partial packet.
        String second = event("Pending path non-zero readerIndex", "\n");
        int split = second.indexOf("non-zero");
        assertFalse(send(channel, second.substring(0, split)));

        byte[] tailBytes = ("SKIP_ME" + second.substring(split)).getBytes(StandardCharsets.UTF_8);
        ByteBuf tailBuf = Unpooled.buffer(tailBytes.length);
        tailBuf.writeBytes(tailBytes);
        tailBuf.readerIndex("SKIP_ME".length());
        buffers.add(tailBuf);

        assertTrue(channel.writeInbound(tailBuf));
        assertEquals(second, channel.readInbound());
        assertNull(channel.readInbound());
    }

    @Test
    void compactsPendingBufferWhenWritableSpaceExhaustedAndShrinksAfterLargeFrame() {
        EmbeddedChannel channel = channel();
        // Keep a non-zero readerIndex inside pendingBuf, then push a >64KB payload to force compaction and shrinking.
        String first = "{\"id\":1}\n";
        String largeMessage = "x".repeat(70 * 1024);
        String second = event(largeMessage, "\n");
        int firstSplit = first.length() - 2;
        int secondPrefixLen = 200;

        assertFalse(send(channel, first.substring(0, firstSplit)));
        assertTrue(send(channel, first.substring(firstSplit) + second.substring(0, secondPrefixLen)));
        assertEquals(first, channel.readInbound());
        assertNull(channel.readInbound());

        // Now pendingBuf has readerIndex > 0; sending the remaining >64KB tail triggers discardReadBytes() compaction.
        assertTrue(send(channel, second.substring(secondPrefixLen)));
        assertEquals(second, channel.readInbound());
        assertNull(channel.readInbound());

        // Verify subsequent normal frames work cleanly after buffer shrink/reset.
        String third = event("Post-shrink event", "\n");
        assertTrue(send(channel, third));
        assertEquals(third, channel.readInbound());
        assertNull(channel.readInbound());
    }

    @Test
    void resetsPendingStateOnChannelInactive() {
        EmbeddedChannel channel = channel();
        assertFalse(send(channel, "{\"message\":\"unterminated"));
        channel.pipeline().fireChannelInactive();
        assertNull(channel.readInbound());

        // After reset, a fresh complete frame on the pipeline is parsed cleanly from depth 0.
        String fresh = event("Fresh after inactive", "\n");
        assertTrue(send(channel, fresh));
        assertEquals(fresh, channel.readInbound());
        assertNull(channel.readInbound());
    }

    // Representative default LogstashEncoder fields; optional providers/MDC add
    // fields at the root.
    // https://github.com/logfellow/logstash-logback-encoder#standard-fields
    // Serialize strings so quotes, backslashes, and stack-trace newlines have
    // proper JSON escaping.
    // These fixtures model encoder output without adding a competing Logback SLF4J
    // backend to tests.
    private String exceptionEvent(String message, String stackTrace, String separator) {
        return event(message, separator, Map.of(
                "level", "ERROR", "level_value", 40000, "stack_trace", stackTrace,
                "transactionId", "tx-42", "serviceName", "orders"));
    }

    private String event(String message, String separator) {
        return event(message, separator, Map.of());
    }

    private String event(String message, String separator, Map<String, Object> additionalFields) {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("@timestamp", "2026-12-09T02:00:00.000+08:00");
        fields.put("@version", "1");
        fields.put("message", message);
        fields.put("logger_name", "com.example.OrderService");
        fields.put("thread_name", "http-nio-8080-exec-1");
        fields.put("level", "INFO");
        fields.put("level_value", 20000);
        fields.putAll(additionalFields);
        return JSON.writeValueAsString(fields) + separator;
    }

    private EmbeddedChannel channel() {
        EmbeddedChannel channel = new EmbeddedChannel(DefaultChannelId.newInstance(),
                new LogFrameHandler(releaseExecutor));
        channels.add(channel);
        return channel;
    }

    private boolean send(EmbeddedChannel channel, String content) {
        byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
        return send(channel, bytes, 0, bytes.length);
    }

    private boolean send(EmbeddedChannel channel, byte[] content, int offset, int length) {
        ByteBuf buffer = Unpooled.buffer(length);
        buffer.writeBytes(content, offset, length);
        buffers.add(buffer);
        return channel.writeInbound(buffer);
    }

    private String readAvailable(EmbeddedChannel channel) {
        StringBuilder output = new StringBuilder();
        String batch;
        while ((batch = channel.readInbound()) != null) {
            output.append(batch);
        }
        return output.toString();
    }
}
