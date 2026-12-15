package org.n2elg.log.web.context;

import java.util.Objects;

import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.DefaultHttpMessage;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import lombok.EqualsAndHashCode;

@EqualsAndHashCode(callSuper = false)
public class SseResponse extends DefaultHttpMessage implements HttpResponse {

    private HttpResponseStatus status;

    public SseResponse() {
        super(HttpVersion.HTTP_1_1, new DefaultHttpHeaders());
        this.status = HttpResponseStatus.OK;

    }

    @Override
    public HttpResponseStatus getStatus() {
        return status();
    }

    @Override
    public HttpResponseStatus status() {
        return status;
    }

    @Override
    public HttpResponse setStatus(HttpResponseStatus status) {
        this.status = Objects.requireNonNull(status, "HTTP status can't be null");
        return this;
    }

    @Override
    public HttpResponse setProtocolVersion(HttpVersion version) {
        super.setProtocolVersion(version);
        return this;
    }

}
