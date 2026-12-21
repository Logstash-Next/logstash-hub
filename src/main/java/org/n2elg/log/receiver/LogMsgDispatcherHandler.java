package org.n2elg.log.receiver;

import org.n2elg.log.MsgDispatcher;
import org.n2elg.log.web.sse.SseStreamPublisher;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class LogMsgDispatcherHandler extends ChannelInboundHandlerAdapter {

    private final MsgDispatcher sseDispatcher;
    private final MsgDispatcher consolDispatcher;
    private static Integer eventId = Integer.valueOf(0);

    public LogMsgDispatcherHandler(MsgDispatcher consolDispatcher) {
        this.sseDispatcher = SseStreamPublisher.getInstance();
        this.consolDispatcher = consolDispatcher;
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        String logMsg = (String) msg;
        log.debug("Log message {} would be sent to destination", logMsg);
        try {
            sseDispatcher.transfer(logMsg, (++eventId & Integer.MAX_VALUE));
            consolDispatcher.transfer(logMsg, ctx.channel().id().hashCode());
        } catch (Exception e) {
            log.error("Unknown exception happen", e);
        }
    }
}
