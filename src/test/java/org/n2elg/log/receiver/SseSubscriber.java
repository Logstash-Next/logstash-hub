package org.n2elg.log.receiver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import org.n2elg.log.web.sse.SseStreamPublisher;

import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.DefaultChannelId;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.HttpContent;
import io.netty.util.ReferenceCountUtil;

final class SseSubscriber implements AutoCloseable {
    private static final Pattern LOG_EVENT = Pattern.compile("id: ([0-9]+)\nevent: logevent\ndata: (.*)\n\n", Pattern.DOTALL);

    private final BlockingQueue<String> events = new LinkedBlockingQueue<>();
    private final EmbeddedChannel client = new EmbeddedChannel(DefaultChannelId.newInstance(),
            new ChannelInboundHandlerAdapter()) {
        @Override
        protected void handleOutboundMessage(Object message) {
            try {
                if (message instanceof HttpContent content) {
                    String frame = content.content().toString(StandardCharsets.UTF_8);
                    // Ignore stream setup and heartbeat frames.
                    if (!frame.startsWith("retry:") && !frame.startsWith("event: connected") && !frame.startsWith(":")) {
                        events.add(frame);
                    }
                }
            } finally {
                ReferenceCountUtil.release(message);
            }
        }
    };

    SseSubscriber() {
        SseStreamPublisher.getInstance().add(client.pipeline().firstContext());
    }

    int assertNext(String message) throws InterruptedException {
        String frame = events.poll(5, TimeUnit.SECONDS);
        assertNotNull(frame, "Timed out waiting for a log event");
        var event = LOG_EVENT.matcher(frame);
        assertTrue(event.matches(), () -> "Unexpected SSE frame: " + frame);
        assertEquals(message, event.group(2));
        return Integer.parseInt(event.group(1));
    }

    void assertNoMoreEvents() {
        assertNull(events.poll(), "Events must not be dispatched more than once");
    }

    @Override
    public void close() {
        SseStreamPublisher.getInstance().remove(client.pipeline().firstContext());
        client.finishAndReleaseAll();
    }
}
