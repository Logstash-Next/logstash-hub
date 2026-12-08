package org.n2elg.log.web;

import org.n2elg.log.MsgDispatcher;

import io.netty.channel.ChannelId;

public class PooledSseLogDispatcher implements MsgDispatcher {

    @Override
    public void transfer(String message, ChannelId channelId) {

    }

    @Override
    public void shutdown() {

    }

}
