package org.n2elg.log.web;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URISyntaxException;

import org.n2elg.log.EntryPoint;
import org.n2elg.log.authentication.AuthenticaionChecker;
import org.n2elg.log.configuration.SSEConfiguration;
import org.n2elg.log.web.common.SimpleAuthenticationInterceptor;
import org.n2elg.log.web.common.NettyWebContainer;
import org.n2elg.log.web.handlers.AuthenticationHandler;
import org.n2elg.log.web.handlers.LogStreamHandler;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.stream.ChunkedWriteHandler;
import io.netty.util.NettyRuntime;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class LogStashWebServer implements EntryPoint {

    private final int port;
    private final EventLoopGroup bossGroup;
    private final EventLoopGroup workerGroup;
    private final NettyWebContainer webHandler;
    private Channel serverChannel;

    public LogStashWebServer(SSEConfiguration config, AuthenticaionChecker checker) {
        this.port = config.getPort();
        this.bossGroup = new MultiThreadIoEventLoopGroup(2, getHandlerFactory());
        this.workerGroup = new MultiThreadIoEventLoopGroup(Math.min(2, NettyRuntime.availableProcessors() * 2), getHandlerFactory());
        this.webHandler = new NettyWebContainer(checker);
    }

    @Override
    public void start() throws InterruptedException, URISyntaxException, IOException {
        this.webHandler.registerHandler(HttpMethod.GET, "/sse/logstream", new LogStreamHandler());
        this.webHandler.registerHandler(HttpMethod.POST, "/sse/auth", new AuthenticationHandler());

        ServerBootstrap bootstrap = new ServerBootstrap();
        bootstrap
            .group(bossGroup, workerGroup)
            .channel(getChannel())
            .option(ChannelOption.SO_REUSEADDR, true)
            .childOption(ChannelOption.SO_KEEPALIVE, true)
            .childOption(ChannelOption.SO_SNDBUF, 4 * 1024 * 1024)
            .childOption(ChannelOption.SO_RCVBUF, 1024 * 1024)
                .childHandler(new ChannelInitializer<SocketChannel>() {

                    @Override
                    protected void initChannel(SocketChannel ch) throws Exception {
                        ch.pipeline()
                            .addLast(new HttpServerCodec())
                            .addLast(new HttpObjectAggregator(8 * 1024 * 1024))
                            .addLast(new ChunkedWriteHandler())
                            .addLast(new SimpleAuthenticationInterceptor())
                            .addLast(webHandler);
                    }
                });
        serverChannel = bootstrap.bind(port).sync().channel();
        log.info("Start log receiver with port: {}, ioThread:{}, io type:{}", boundPort(), NettyRuntime.availableProcessors(),
                (useIOUring ? "IOUring" : useEpoll ? "Epoll" : useKequeue ? "Keque" : "Nio"));
    }

    int boundPort() {
        return ((InetSocketAddress) serverChannel.localAddress()).getPort();
    }

    @Override
    public void stop() {
        if (serverChannel != null) {
            serverChannel.close();
        }
        if (bossGroup != null) {
            bossGroup.close();
        }
        if (workerGroup != null) {
            workerGroup.close();
        }
    }

}
