package org.n2elg.log.receiver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import org.n2elg.log.web.SseStreamPublisher;

import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.DefaultChannelId;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.HttpContent;
import io.netty.util.ReferenceCountUtil;

final class SseSubscriber implements AutoCloseable {
    private final BlockingQueue<String> events = new LinkedBlockingQueue<>();
    private final EmbeddedChannel client = new EmbeddedChannel(DefaultChannelId.newInstance(),
            new ChannelInboundHandlerAdapter()) {
        @Override
        protected void handleOutboundMessage(Object message) {
            try {
                if (message instanceof HttpContent content) {
                    String frame = content.content().toString(StandardCharsets.UTF_8);
                    // Ignore stream setup and heartbeat frames.
                    if (frame.startsWith("data: ")) {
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

    void assertNext(String message) throws InterruptedException {
        assertEquals("data: " + message + "\n\n", events.poll(5, TimeUnit.SECONDS));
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
