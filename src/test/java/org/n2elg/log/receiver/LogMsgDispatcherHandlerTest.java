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

    @Test
    void sendsTheUnmodifiedBatchAndChannelIdToBothDestinations() {
        RecordingDispatcher sse = new RecordingDispatcher();
        RecordingDispatcher disk = new RecordingDispatcher();
        EmbeddedChannel channel = new EmbeddedChannel(new LogMsgDispatcherHandler(sse, disk));
        String batch = "{\"message\":\"one\"}\n{\"message\":\"two\"}\n";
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
                if (message.equals("failed")) {
                    throw new IllegalStateException("writer unavailable");
                }
                super.transfer(message, channelId);
            }
        };
        EmbeddedChannel channel = new EmbeddedChannel(new LogMsgDispatcherHandler(sse, disk));
        try {
            assertFalse(channel.writeInbound("failed"));
            assertTrue(channel.isActive());
            assertFalse(channel.writeInbound("next"));
            assertEquals(List.of(new Delivery("failed", channel.id()), new Delivery("next", channel.id())),
                    sse.deliveries);
            assertEquals(List.of(new Delivery("next", channel.id())), disk.deliveries);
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
