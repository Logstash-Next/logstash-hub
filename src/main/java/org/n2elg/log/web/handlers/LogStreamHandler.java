package org.n2elg.log.web.handlers;

import org.n2elg.log.web.common.BasicHttpController;
import org.n2elg.log.web.context.SseResponse;

import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponse;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class LogStreamHandler implements BasicHttpController{

    @Override
    public HttpResponse doHandle(HttpRequest request) {
        log.info("Realtime logs will be returned");
        return new SseResponse();
    }
    
}
