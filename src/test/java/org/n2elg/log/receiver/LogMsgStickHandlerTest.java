package org.n2elg.log.receiver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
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
import io.netty.util.CharsetUtil;

class LogMsgStickHandlerTest {

    private final FreeMsgAsyncExecutor releaseExecutor = new FreeMsgAsyncExecutor(16);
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

    @ParameterizedTest
    @ValueSource(strings = {"", "\n", "\r", "\r\n"})
    void forwardsCompleteBatchesIncludingTheirLineEndings(String separator) {
        EmbeddedChannel channel = channel();
        String batch = "{\"message\":\"one\"}" + separator + "{\"message\":\"two\"}" + separator;

        assertTrue(send(channel, batch));
        assertEquals(batch, channel.readInbound());
        assertNull(channel.readInbound());
    }

    @Test
    void reassemblesAnObjectSplitAtEveryCharacterBoundary() {
        String event = "{\"message\":\"hello\",\"context\":{\"ids\":[1,2]}}";
        EmbeddedChannel channel = channel();
        for (int split = 1; split < event.length(); split++) {
            assertFalse(send(channel, event.substring(0, split)), "Unexpected output at split " + split);
            assertTrue(send(channel, event.substring(split)));
            assertEquals(event, channel.readInbound());
            assertNull(channel.readInbound());
        }
    }

    @Test
    void emitsCompletePrefixAndRetainsOnlyTheUnfinishedSuffix() {
        EmbeddedChannel channel = channel();
        assertTrue(send(channel, "{\"id\":1}\r\n{\"id\":"));
        assertEquals("{\"id\":1}\r\n", channel.readInbound());
        assertFalse(send(channel, "2"));
        assertTrue(send(channel, "}\r\n"));
        assertEquals("{\"id\":2}\r\n", channel.readInbound());
        assertTrue(send(channel, "{\"id\":3}"));
        assertEquals("{\"id\":3}", channel.readInbound());
        assertNull(channel.readInbound());
    }

    @Test
    void keepsInterleavedConnectionsSeparate() {
        EmbeddedChannel first = channel();
        EmbeddedChannel second = channel();
        assertFalse(send(first, "{\"id\":1"));
        assertFalse(send(second, "{\"id\":2"));
        assertTrue(send(second, "}"));
        assertTrue(send(first, "}"));
        assertEquals("{\"id\":1}", first.readInbound());
        assertEquals("{\"id\":2}", second.readInbound());
        assertNull(first.readInbound());
        assertNull(second.readInbound());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"message\":\"an unmatched { brace\"}",
            "{\"message\":\"an unmatched } brace\"}",
            "{\"message\":\"escaped \\\" quote and { brace\"}",
            "{\"message\":\"backslash \\\\\",\"context\":{\"id\":1}}"
    })
    void ignoresBracesInsideStringsAcrossPacketBoundaries(String event) {
        EmbeddedChannel channel = channel();
        for (int split = 1; split < event.length(); split++) {
            assertFalse(send(channel, event.substring(0, split)), "Unexpected output at split " + split);
            assertTrue(send(channel, event.substring(split)));
            assertEquals(event, channel.readInbound());
            assertNull(channel.readInbound());
        }
    }

    @Test
    void emptyPacketProducesNoEventAndDoesNotDiscardAPartialObject() {
        EmbeddedChannel channel = channel();
        assertFalse(send(channel, ""));
        assertFalse(send(channel, "{\"id\":"));
        assertFalse(send(channel, ""));
        assertTrue(send(channel, "1}"));
        assertEquals("{\"id\":1}", channel.readInbound());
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

        assertSame(failure, assertThrows(IllegalStateException.class, () -> send(channel, "{}")));
    }

    private EmbeddedChannel channel() {
        EmbeddedChannel channel = new EmbeddedChannel(DefaultChannelId.newInstance(),
                new LogMsgStickHandler(releaseExecutor));
        channels.add(channel);
        return channel;
    }

    private boolean send(EmbeddedChannel channel, String content) {
        ByteBuf buffer = Unpooled.buffer();
        buffer.writeCharSequence(content, CharsetUtil.UTF_8);
        buffers.add(buffer);
        return channel.writeInbound(buffer);
    }
}
