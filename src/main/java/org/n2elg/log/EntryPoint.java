package org.n2elg.log;

import java.io.IOException;
import java.net.URISyntaxException;

import io.netty.channel.IoHandlerFactory;
import io.netty.channel.ServerChannel;
import io.netty.channel.epoll.Epoll;
import io.netty.channel.epoll.EpollIoHandler;
import io.netty.channel.epoll.EpollServerSocketChannel;
import io.netty.channel.kqueue.KQueue;
import io.netty.channel.kqueue.KQueueIoHandler;
import io.netty.channel.kqueue.KQueueServerSocketChannel;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.channel.uring.IoUring;
import io.netty.channel.uring.IoUringIoHandler;
import io.netty.channel.uring.IoUringServerSocketChannel;

public interface EntryPoint {

    static final boolean useEpoll = Epoll.isAvailable();
    static final boolean useIOUring = IoUring.isAvailable();
    static final boolean useKequeue = KQueue.isAvailable();

    void start() throws InterruptedException, URISyntaxException, IOException;

    void stop();

    default IoHandlerFactory getHandlerFactory() {
        return useIOUring ? IoUringIoHandler.newFactory() : 
                useEpoll ? EpollIoHandler.newFactory() : 
                useKequeue ? KQueueIoHandler.newFactory() : NioIoHandler.newFactory();
    }

    default Class<? extends ServerChannel> getChannel() {
        return useIOUring ? IoUringServerSocketChannel.class : 
                useEpoll ? EpollServerSocketChannel.class : 
                useKequeue ? KQueueServerSocketChannel.class : NioServerSocketChannel.class;
    }
}
