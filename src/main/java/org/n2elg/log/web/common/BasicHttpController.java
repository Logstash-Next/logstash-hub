package org.n2elg.log.web.common;

import static io.netty.handler.codec.http.HttpResponseStatus.INTERNAL_SERVER_ERROR;
import static io.netty.handler.codec.http.HttpResponseStatus.UNAUTHORIZED;
import static io.netty.handler.codec.http.HttpHeaderNames.CONTENT_LENGTH;
import static io.netty.handler.codec.http.HttpHeaderNames.CONTENT_TYPE;
import static io.netty.handler.codec.http.HttpVersion.HTTP_1_1;
import static io.netty.handler.codec.http.HttpResponseStatus.OK;

import java.util.Objects;

import org.apache.logging.log4j.util.Strings;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaders;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.util.CharsetUtil;

import org.n2elg.log.authentication.AuthenticaionChecker;

import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponse;

public interface BasicHttpController {
    String BASIC_AUTH_PREFIX = "Basic";

    HttpResponse doHandle(HttpRequest request);

    default HttpResponse handle(HttpRequest request, AuthenticaionChecker checker) {
        String auth = request.headers().get(HttpHeaderNames.AUTHORIZATION);
        try {
            if(checker.isEnabled() && checker.isExpired() && checker.isPermitted(auth)){
                return getResponse(UNAUTHORIZED, "You are not permitted to access this resource", null);
            }else{
                return doHandle(request);
            }
        } catch (Exception e) {
            return getResponse(INTERNAL_SERVER_ERROR, e.getMessage(), null);
        }
    }

    default boolean isNullAuth(String auth) {
        return Strings.isBlank(auth) || !auth.startsWith(BASIC_AUTH_PREFIX);
    }

    default FullHttpResponse getResponse(HttpResponseStatus status, String body, HttpHeaders headers) {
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

    default FullHttpResponse okResponse() {
        return getResponse(null, null, null);
    }
}
