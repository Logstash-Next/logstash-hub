package org.n2elg.log.web.common;



import static io.netty.handler.codec.http.HttpHeaderNames.CONTENT_LENGTH;
import static io.netty.handler.codec.http.HttpHeaderNames.CONTENT_TYPE;
import static io.netty.handler.codec.http.HttpResponseStatus.BAD_REQUEST;
import static io.netty.handler.codec.http.HttpResponseStatus.METHOD_NOT_ALLOWED;
import static io.netty.handler.codec.http.HttpResponseStatus.NOT_FOUND;
import static io.netty.handler.codec.http.HttpVersion.HTTP_1_1;
import static io.netty.handler.codec.http.HttpResponseStatus.OK;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaders;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.util.CharsetUtil;
import java.util.Objects;

public interface HttpContentFactory {

    default FullHttpResponse getResponse(HttpResponseStatus status, HttpHeaders headers, String body) {
        ByteBuf bodyBytes;
        if (Objects.isNull(headers)) {
            headers = new DefaultHttpHeaders();
        }
        if (Objects.isNull(body)) {
            bodyBytes = Unpooled.EMPTY_BUFFER;
        } else {
            bodyBytes = Unpooled.wrappedBuffer(body.getBytes(CharsetUtil.UTF_8));
            if (!headers.contains(CONTENT_TYPE)) {
                headers.set(CONTENT_TYPE, "text/plain;charset=UTF-8");
            }
            if (!headers.contains(CONTENT_LENGTH)) {
                headers.set(CONTENT_LENGTH, bodyBytes.array().length);
            }
        }
        if (Objects.isNull(status)) {
            status = OK;
        }
        FullHttpResponse response = new DefaultFullHttpResponse(HTTP_1_1, status, bodyBytes);
        response.headers().set(headers);
        return response;
    }

    default FullHttpResponse getResponse(HttpResponseStatus status, HttpHeaders headers) {
        return getResponse(status, headers, null);
    }

    default FullHttpResponse getResponse(HttpResponseStatus status) {
        return getResponse(status, null, null);
    }

    default FullHttpResponse okResponse() {
        return getResponse(null, null, null);
    }
    
}
