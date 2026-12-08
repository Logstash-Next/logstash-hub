package org.n2elg.log.receiver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.n2elg.log.MsgDispatcher;

import io.netty.channel.ChannelId;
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
    void sendsTheUnmodifiedBatchAndChannelIdToBothDestinations() {
        RecordingDispatcher sse = new RecordingDispatcher();
        RecordingDispatcher disk = new RecordingDispatcher();
        EmbeddedChannel channel = new EmbeddedChannel(new LogMsgDispatcherHandler(sse, disk));
        String batch = ORDER_ACCEPTED + ORDER_SHIPPED;
        try {
            assertFalse(channel.writeInbound(batch));
            List<Delivery> expected = List.of(new Delivery(batch, channel.id()));
            assertEquals(expected, sse.deliveries);
            assertEquals(expected, disk.deliveries);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void acceptsLaterMessagesAfterADispatcherFailure() {
        RecordingDispatcher sse = new RecordingDispatcher();
        RecordingDispatcher disk = new RecordingDispatcher() {
            @Override
            public void transfer(String message, ChannelId channelId) {
                if (message.equals(ORDER_ACCEPTED)) {
                    throw new IllegalStateException("writer unavailable");
                }
                super.transfer(message, channelId);
            }
        };
        EmbeddedChannel channel = new EmbeddedChannel(new LogMsgDispatcherHandler(sse, disk));
        try {
            assertFalse(channel.writeInbound(ORDER_ACCEPTED));
            assertTrue(channel.isActive());
            assertFalse(channel.writeInbound(ORDER_SHIPPED));
            assertEquals(List.of(new Delivery(ORDER_ACCEPTED, channel.id()), new Delivery(ORDER_SHIPPED, channel.id())),
                    sse.deliveries);
            assertEquals(List.of(new Delivery(ORDER_SHIPPED, channel.id())), disk.deliveries);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private record Delivery(String message, ChannelId channelId) {
    }

    private static class RecordingDispatcher implements MsgDispatcher {
        final List<Delivery> deliveries = new ArrayList<>();

        @Override
        public void transfer(String message, ChannelId channelId) {
            deliveries.add(new Delivery(message, channelId));
        }

        @Override
        public void shutdown() {
        }
    }
}
