package org.n2elg.log;

import io.netty.channel.ChannelId;

public interface MsgDispatcher {

    /**
     * @param message
     * 
     * 
     */
    void transfer(String message, ChannelId channelId);

    void shutdown();
}
