package org.n2elg.log.web.common;

import static io.netty.handler.codec.http.HttpHeaderNames.COOKIE;
import static io.netty.handler.codec.http.HttpHeaderNames.SET_COOKIE;
import static io.netty.handler.codec.http.HttpVersion.HTTP_1_1;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.QueryStringDecoder;

public class SimpleAuthenticationInterceptor extends ChannelDuplexHandler implements HttpContentFactory{

    private static final Set<String> cookieSet = ConcurrentHashMap.newKeySet();
 
    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        if (!(msg instanceof FullHttpRequest request)) {
            throw new UnsupportedOperationException("");
        }
        String path = new QueryStringDecoder(request.uri()).path();
        if (path.equals("/sse/auth")) {
            if (request.headers().contains(HttpHeaderNames.AUTHORIZATION)) {

            } else {
                FullHttpResponse response = new DefaultFullHttpResponse(HTTP_1_1, HttpResponseStatus.UNAUTHORIZED, Unpooled.EMPTY_BUFFER);
                ctx.channel().writeAndFlush(response);
            }
        } else {
            String cookie = request.headers().get(COOKIE);
            if(cookie == null || cookie.isBlank()){

            }
        }
    }

        @Override
    public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
        if (msg instanceof HttpResponse response) {
            if(response.headers().contains(SET_COOKIE));
        }
        ctx.write(msg, promise);
    }

    
}
