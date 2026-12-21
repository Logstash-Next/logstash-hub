package org.n2elg.log.logevent;

import io.netty.channel.ChannelId;

public record BatchRawLogEvent(String logString, ChannelId channelId) {

}