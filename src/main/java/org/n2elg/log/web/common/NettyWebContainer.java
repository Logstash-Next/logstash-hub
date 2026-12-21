package org.n2elg.log.web.common;

import lombok.extern.slf4j.Slf4j;

import static io.netty.handler.codec.http.HttpHeaderNames.CONTENT_LENGTH;
import static io.netty.handler.codec.http.HttpHeaderNames.CONTENT_TYPE;
import static io.netty.handler.codec.http.HttpResponseStatus.BAD_REQUEST;
import static io.netty.handler.codec.http.HttpResponseStatus.METHOD_NOT_ALLOWED;
import static io.netty.handler.codec.http.HttpResponseStatus.NOT_FOUND;
import static io.netty.handler.codec.http.HttpVersion.HTTP_1_1;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

import org.n2elg.log.authentication.AuthenticaionChecker;
import org.n2elg.log.web.handlers.LogStreamHandler;
import org.n2elg.log.web.sse.SseStreamPublisher;

import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.QueryStringDecoder;
import io.netty.util.CharsetUtil;

@Slf4j
@ChannelHandler.Sharable

public class NettyWebContainer extends SimpleChannelInboundHandler<FullHttpRequest>{

    private final SseStreamPublisher publisher;
    private final Map<HttpMethod, Map<String, BasicHttpController>> methodControllerMap = new ConcurrentHashMap<>();
    private final AuthenticaionChecker checker;

    public NettyWebContainer(AuthenticaionChecker checker) {
        this.checker = checker;
        publisher = SseStreamPublisher.getInstance();
    }

    public void registerHandler(HttpMethod method, String path, BasicHttpController handler){
        methodControllerMap.computeIfAbsent(method, m -> new ConcurrentHashMap<>());
        methodControllerMap.get(method).put(path, handler);
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest request) throws Exception {
        if (request.decoderResult().isFailure()) {
            sendRequest(ctx, BAD_REQUEST, "Malformed request", true);
        }
        String path = new QueryStringDecoder(request.uri()).path();
        Map<String, BasicHttpController> handlerMap = methodControllerMap.get(request.method());
        if (Objects.isNull(handlerMap)) {
            sendRequest(ctx, METHOD_NOT_ALLOWED, "Method Not Allowed", true);
            return;
        }
        BasicHttpController controller = handlerMap.get(path);
        if (Objects.isNull(controller)) {
            sendRequest(ctx, NOT_FOUND, "Resource endpoint not exists", true);
            return;
        }
        HttpResponse response = controller.handle(request, this.checker);
        if (controller instanceof LogStreamHandler) {
            publisher.add(ctx);
            ctx.channel().closeFuture().addListener(future -> {
                log.warn("Channel {} is closed, remove it from publisher", ctx.channel().id());
                publisher.remove(ctx);
            });
        } else {
            sendRequest(ctx, (FullHttpResponse) response);
        }
    }

    private void sendRequest(ChannelHandlerContext ctx, FullHttpResponse response){
        boolean close = (response.status().code() / 100 == 2);
        if (close) {
            ctx.writeAndFlush(response).addListener(f -> ctx.close());
        } else {
            ctx.writeAndFlush(response);
        }
    }

    private void sendRequest(ChannelHandlerContext ctx, HttpResponseStatus status, String body,boolean close) {
        byte[] bytes = body == null ? new byte[0]:body.getBytes(CharsetUtil.UTF_8);
        FullHttpResponse response = new DefaultFullHttpResponse(HTTP_1_1,status,Unpooled.wrappedBuffer(bytes));
        response.headers().set(CONTENT_TYPE,"text/plain;charset=UTF-8");
        response.headers().set(CONTENT_LENGTH,bytes.length);
        if (close) {
            ctx.writeAndFlush(response).addListener(f -> ctx.close());
        } else {
            ctx.writeAndFlush(response);
        }
    }

}
