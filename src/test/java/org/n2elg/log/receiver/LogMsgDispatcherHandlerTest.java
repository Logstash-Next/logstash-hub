package org.n2elg.log.receiver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.n2elg.log.MsgDispatcher;

import io.netty.channel.DefaultChannelId;
import io.netty.channel.embedded.EmbeddedChannel;

class LogMsgDispatcherHandlerTest {

    private static final String ORDER_ACCEPTED = """
            {"@timestamp":"2026-12-09T02:00:00.000+08:00","@version":"1",\
            "message":"Order accepted","logger_name":"com.example.OrderService",\
            "thread_name":"http-nio-8080-exec-1","level":"INFO","level_value":20000,\
            "transactionId":"tx-42","serviceName":"orders"}
            """;
    private static final String ORDER_SHIPPED = """
            {"@timestamp":"2026-12-09T02:00:01.000+08:00","@version":"1",\
            "message":"Order shipped","logger_name":"com.example.OrderService",\
            "thread_name":"http-nio-8080-exec-1","level":"INFO","level_value":20000,\
            "transactionId":"tx-42","serviceName":"orders"}
            """;

    @Test
    void sendsTheUnmodifiedBatchToSseAndDisk() throws InterruptedException {
        RecordingDispatcher disk = new RecordingDispatcher();
        EmbeddedChannel channel = new EmbeddedChannel(new LogMsgDispatcherHandler(disk));
        String batch = ORDER_ACCEPTED + ORDER_SHIPPED;
        try (var sse = new SseSubscriber()) {
            assertFalse(channel.writeInbound(batch));
            sse.assertNext(batch);
            sse.assertNoMoreEvents();
            assertEquals(List.of(new Delivery(batch, channel.id().hashCode())), disk.deliveries);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void acceptsLaterMessagesAfterADispatcherFailure() throws InterruptedException {
        RecordingDispatcher disk = new RecordingDispatcher() {
            @Override
            public void transfer(String message, int channelHash) {
                if (message.equals(ORDER_ACCEPTED)) {
                    throw new IllegalStateException("writer unavailable");
                }
                super.transfer(message, channelHash);
            }
        };
        EmbeddedChannel channel = new EmbeddedChannel(new LogMsgDispatcherHandler(disk));
        try (var sse = new SseSubscriber()) {
            assertFalse(channel.writeInbound(ORDER_ACCEPTED));
            assertTrue(channel.isActive());
            assertFalse(channel.writeInbound(ORDER_SHIPPED));
            sse.assertNext(ORDER_ACCEPTED);
            sse.assertNext(ORDER_SHIPPED);
            sse.assertNoMoreEvents();
            assertEquals(List.of(new Delivery(ORDER_SHIPPED, channel.id().hashCode())), disk.deliveries);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void sequencesSseEventsAndPreservesDiskRoutingAcrossInterleavedConnections() throws InterruptedException {
        RecordingDispatcher disk = new RecordingDispatcher();
        EmbeddedChannel first = new EmbeddedChannel(DefaultChannelId.newInstance(), new LogMsgDispatcherHandler(disk));
        EmbeddedChannel second = new EmbeddedChannel(DefaultChannelId.newInstance(), new LogMsgDispatcherHandler(disk));
        try (var sse = new SseSubscriber()) {
            first.writeInbound(ORDER_ACCEPTED);
            second.writeInbound(ORDER_ACCEPTED);
            first.writeInbound(ORDER_SHIPPED);

            int firstId = sse.assertNext(ORDER_ACCEPTED);
            assertEquals(firstId + 1, sse.assertNext(ORDER_ACCEPTED));
            assertEquals(firstId + 2, sse.assertNext(ORDER_SHIPPED));
            sse.assertNoMoreEvents();
            assertEquals(List.of(
                    new Delivery(ORDER_ACCEPTED, first.id().hashCode()),
                    new Delivery(ORDER_ACCEPTED, second.id().hashCode()),
                    new Delivery(ORDER_SHIPPED, first.id().hashCode())), disk.deliveries);
        } finally {
            first.finishAndReleaseAll();
            second.finishAndReleaseAll();
        }
    }

    private record Delivery(String message, int channelHash) {
    }

    private static class RecordingDispatcher implements MsgDispatcher {
        final List<Delivery> deliveries = new ArrayList<>();

        @Override
        public void transfer(String message, int channelHash) {
            deliveries.add(new Delivery(message, channelHash));
        }

        @Override
        public void shutdown() {
        }
    }
}
