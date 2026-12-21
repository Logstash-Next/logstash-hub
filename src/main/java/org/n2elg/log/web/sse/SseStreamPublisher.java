package org.n2elg.log.web.sse;

import static io.netty.handler.codec.http.HttpVersion.HTTP_1_1;
import static io.netty.handler.codec.http.HttpHeaderNames.*;
import static io.netty.handler.codec.http.HttpHeaderValues.KEEP_ALIVE;
import static io.netty.handler.codec.http.HttpHeaderValues.CHUNKED;
import static io.netty.handler.codec.http.HttpResponseStatus.OK;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.n2elg.log.MsgDispatcher;

import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.handler.codec.http.DefaultHttpContent;
import io.netty.handler.codec.http.DefaultHttpResponse;
import io.netty.util.AttributeKey;
import io.netty.util.CharsetUtil;
import io.netty.util.NettyRuntime;
import io.netty.util.concurrent.DefaultEventExecutor;
import io.netty.util.concurrent.DefaultEventExecutorGroup;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.netty.util.concurrent.EventExecutor;
import io.netty.util.concurrent.EventExecutorGroup;
import io.netty.util.concurrent.GlobalEventExecutor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class SseStreamPublisher implements MsgDispatcher {
    private static final long HEARTBEAT_INTERVAL_MILLIS = 15000L;
    private static final String HEARTBEAT_COMMENT = ": heartbeat\n\n";
    private static final String CONNECTED_EVENT = "event: connected\ndata: ok\n\n";
    private static final String SSE_EVENT_END = "\n\n";
    private static final String SSE_LINE_END = "\n";
    private static final Object LOCK = new Object();
    private static final AttributeKey<EventExecutor> RENDER_EXECUTOR = AttributeKey.valueOf("sse.render");
    private static volatile SseStreamPublisher instance;
    private final ChannelGroup channels = new DefaultChannelGroup("sse-channels", GlobalEventExecutor.INSTANCE);
    private final EventExecutorGroup renderGroup = new DefaultEventExecutorGroup(NettyRuntime.availableProcessors()/2, 
                                                                new DefaultThreadFactory("SSE-Render", true));
    private final ScheduledExecutorService heartbeatExecutor;
    private final AtomicLong lastMessageTimestampMillis;

    private SseStreamPublisher() {
        this.lastMessageTimestampMillis = new AtomicLong(System.currentTimeMillis());
        this.heartbeatExecutor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "SSE-Heartbeater");
            thread.setDaemon(true);
            return thread;
        });
        heartbeatExecutor.scheduleAtFixedRate(this::sendHeartbeatWhenIdle, HEARTBEAT_INTERVAL_MILLIS, HEARTBEAT_INTERVAL_MILLIS, TimeUnit.MILLISECONDS);
    }

    public static SseStreamPublisher getInstance() {
        if (instance == null) {
            synchronized (LOCK) {
                if (instance == null) {
                    instance = new SseStreamPublisher();
                }
            }
        }
        return instance;
    }

    public void add(ChannelHandlerContext ctx) {
        DefaultHttpResponse response = new DefaultHttpResponse(HTTP_1_1, OK);
        response.headers().set(CONTENT_TYPE, "text/event-stream;charset=UTF-8");
        response.headers().set(CACHE_CONTROL, "no-cache,no-transform");
        response.headers().set(CONNECTION, KEEP_ALIVE);
        response.headers().set("X-Accel-Buffering", "no");
        response.headers().set(TRANSFER_ENCODING, CHUNKED);
        ctx.writeAndFlush(response);
        ctx.writeAndFlush(new DefaultHttpContent(Unpooled.copiedBuffer(("retry: " + HEARTBEAT_INTERVAL_MILLIS + "\n\n").getBytes(CharsetUtil.UTF_8))));
        ctx.writeAndFlush(new DefaultHttpContent(Unpooled.copiedBuffer(CONNECTED_EVENT.getBytes(CharsetUtil.UTF_8))));
        ctx.channel().attr(RENDER_EXECUTOR).set(renderGroup.next());
        this.channels.add(ctx.channel());
        lastMessageTimestampMillis.set(System.currentTimeMillis());
        log.info("SSE Client connected: {}", ctx.channel().id().asShortText());
    }

    public void remove(ChannelHandlerContext ctx) {
        this.channels.remove(ctx.channel());
        log.info("SSE client disconnected: {}", ctx.channel().id().asShortText());
    }

    /**
     * @param message parameter message should has been well formatted
     * 
     * 
     */
    @Override
    public void transfer(String message, int id) {
        if (channels.isEmpty() || message == null || message.isBlank()) {
            return;
        }
        StringBuilder payload = new StringBuilder();
        payload.append("id: ").append(id).append(SSE_LINE_END);
        payload.append("event: logevent").append(SSE_LINE_END);
        payload.append("data: ").append(message).append(SSE_EVENT_END);
        channels.writeAndFlush(new DefaultHttpContent(Unpooled.wrappedBuffer(payload.toString().getBytes(CharsetUtil.UTF_8))));
        lastMessageTimestampMillis.set(System.currentTimeMillis());
    }

    @Override
    public void shutdown() {
        heartbeatExecutor.shutdown();
        channels.close();
        channels.clear();
    }

    private void sendHeartbeatWhenIdle() {
        try {
            if (channels.isEmpty()) {
                return;
            }
            long now = System.currentTimeMillis();
            long lastSent = lastMessageTimestampMillis.get();
            if (now - lastSent < HEARTBEAT_INTERVAL_MILLIS) {
                return;
            }
            channels.writeAndFlush(new DefaultHttpContent(Unpooled.wrappedBuffer(HEARTBEAT_COMMENT.getBytes(CharsetUtil.UTF_8))));
            lastMessageTimestampMillis.set(now);
        } catch (Exception ex) {
            log.warn("Failed to send SSE heartbeater", ex);
        }
    }
}
