package org.n2elg.log.web.common;

import static io.netty.handler.codec.http.HttpResponseStatus.INTERNAL_SERVER_ERROR;
import static io.netty.handler.codec.http.HttpResponseStatus.UNAUTHORIZED;

import org.n2elg.log.authentication.AuthenticaionChecker;

import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponse;

public interface BasicHttpController extends HttpContentController {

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
}
