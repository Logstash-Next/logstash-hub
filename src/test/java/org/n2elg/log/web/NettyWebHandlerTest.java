package org.n2elg.log.web;

import static io.netty.handler.codec.http.HttpHeaderNames.CONTENT_LENGTH;
import static io.netty.handler.codec.http.HttpHeaderNames.CONTENT_TYPE;
import static io.netty.handler.codec.http.HttpMethod.GET;
import static io.netty.handler.codec.http.HttpMethod.POST;
import static io.netty.handler.codec.http.HttpResponseStatus.INTERNAL_SERVER_ERROR;
import static io.netty.handler.codec.http.HttpResponseStatus.METHOD_NOT_ALLOWED;
import static io.netty.handler.codec.http.HttpResponseStatus.NOT_FOUND;
import static io.netty.handler.codec.http.HttpResponseStatus.OK;
import static io.netty.handler.codec.http.HttpResponseStatus.UNAUTHORIZED;
import static io.netty.handler.codec.http.HttpVersion.HTTP_1_1;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.n2elg.log.authentication.DefaultAuthenticationChecker;
import org.n2elg.log.web.common.HttpContentController;
import org.n2elg.log.web.common.NettyWebContainer;
import org.n2elg.log.web.handlers.LogStreamHandler;
import org.n2elg.log.web.sse.SseStreamPublisher;

import io.netty.channel.DefaultChannelId;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;

class NettyWebHandlerTest {

    private final HttpContentController responses = new HttpContentController() {};
    private final NettyWebContainer handler = new NettyWebContainer(new DefaultAuthenticationChecker() {
        @Override
        public boolean isEnabled() {
            return false;
        }
    });
    private final EmbeddedChannel channel = new EmbeddedChannel(DefaultChannelId.newInstance(), handler);

    @AfterEach
    void close() {
        channel.finishAndReleaseAll();
    }

    @Test
    void routesByMethodAndPathWhilePreservingTheQueryForTheController() {
        handler.registerHandler(GET, "/logs", request -> responses.getResponse(OK, request.uri(), null));
        handler.registerHandler(POST, "/logs", request -> fail("GET must not invoke the POST controller"));

        channel.writeInbound(new DefaultFullHttpRequest(HTTP_1_1, GET, "/logs?level=WARN"));

        assertResponse(OK, "/logs?level=WARN");
        assertFalse(channel.isOpen());
    }

    @Test
    void rejectsUnregisteredMethods() {
        handler.registerHandler(GET, "/logs", request -> responses.okResponse());
        channel.writeInbound(new DefaultFullHttpRequest(HTTP_1_1, POST, "/logs"));

        assertResponse(METHOD_NOT_ALLOWED, "Method Not Allowed");
        assertFalse(channel.isOpen());
    }

    @Test
    void rejectsUnknownPathsForRegisteredMethods() {
        handler.registerHandler(GET, "/logs", request -> responses.okResponse());
        channel.writeInbound(new DefaultFullHttpRequest(HTTP_1_1, GET, "/missing"));

        assertResponse(NOT_FOUND, "Resource endpoint not exists");
        assertFalse(channel.isOpen());
    }

    @Test
    void rejectsExpiredCredentialsBeforeInvokingTheController() {
        NettyWebContainer secured = new NettyWebContainer(new DefaultAuthenticationChecker());
        secured.registerHandler(GET, "/logs", request -> fail("Expired credentials must prevent access"));
        channel.pipeline().replace(handler, "secured", secured);

        channel.writeInbound(new DefaultFullHttpRequest(HTTP_1_1, GET, "/logs"));

        assertResponse(UNAUTHORIZED, "You are not permitted to access this resource");
    }

    @Test
    void sendsAnErrorResponseWhenTheControllerThrows() {
        handler.registerHandler(POST, "/logs", request -> {
            throw new IllegalStateException("Writer unavailable");
        });
        channel.writeInbound(new DefaultFullHttpRequest(HTTP_1_1, POST, "/logs"));

        assertResponse(INTERNAL_SERVER_ERROR, "Writer unavailable");
    }

    @Test
    void opensAStreamAndPublishesLogsUntilTheClientDisconnects() {
        handler.registerHandler(GET, "/sse/logstream", new LogStreamHandler());
        channel.writeInbound(new DefaultFullHttpRequest(HTTP_1_1, GET, "/sse/logstream"));

        HttpResponse response = assertInstanceOf(HttpResponse.class, channel.readOutbound());
        assertEquals(OK, response.status());
        assertEquals("text/event-stream;charset=UTF-8", response.headers().get(CONTENT_TYPE));
        assertTrue(HttpUtil.isTransferEncodingChunked(response));
        assertTrue(HttpUtil.isKeepAlive(response));
        assertTrue(readFrame().matches("retry: [0-9]+\\n\\n"));
        assertEquals("event: connected\ndata: ok\n\n", readFrame());

        SseStreamPublisher publisher = SseStreamPublisher.getInstance();
        publisher.transfer(" ", 41);
        assertNull(channel.readOutbound());
        publisher.transfer("first", 42);
        assertEquals("id: 42\nevent: logevent\ndata: first\n\n", readFrame());
        assertTrue(channel.isActive());
        channel.close();
        publisher.transfer("later", 43);
        assertNull(channel.readOutbound());
    }

    @Test
    void preservesCustomContentTypeAndCountsUtf8Bytes() {
        String body = "{\"message\":\"订单\"}";
        var headers = new DefaultHttpHeaders().set(CONTENT_TYPE, "application/json");
        FullHttpResponse response = responses.getResponse(OK, body, headers);
        try {
            assertEquals("application/json", response.headers().get(CONTENT_TYPE));
            assertEquals(body.getBytes(UTF_8).length, response.headers().getInt(CONTENT_LENGTH));
            assertEquals(body, response.content().toString(UTF_8));
        } finally {
            response.release();
        }
    }

    @Test
    void createsAnEmptySuccessResponse() {
        FullHttpResponse response = responses.okResponse();
        try {
            assertEquals(OK, response.status());
            assertFalse(response.content().isReadable());
        } finally {
            response.release();
        }
    }

    private void assertResponse(HttpResponseStatus status, String body) {
        FullHttpResponse response = assertInstanceOf(FullHttpResponse.class, channel.readOutbound());
        try {
            assertEquals(status, response.status());
            assertEquals("text/plain;charset=UTF-8", response.headers().get(CONTENT_TYPE));
            assertEquals(body.getBytes(UTF_8).length, response.headers().getInt(CONTENT_LENGTH));
            assertEquals(body, response.content().toString(UTF_8));
            assertNull(channel.readOutbound());
        } finally {
            response.release();
        }
    }

    private String readFrame() {
        HttpContent frame = assertInstanceOf(HttpContent.class, channel.readOutbound());
        try {
            return frame.content().toString(UTF_8);
        } finally {
            frame.release();
        }
    }
}
