package org.n2elg.log.receiver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.n2elg.log.MsgDispatcher;
import org.n2elg.log.configuration.LogRecieverConfiguration;

import io.netty.channel.ChannelId;
import io.netty.handler.ssl.util.SelfSignedCertificate;

class LogReceiverEntryTest {

    @Test
    @Timeout(20)
    void receivesEventsFromIndependentConnectionsAndClosesTheListenerOnShutdown() throws Exception {
        BlockingQueue<Delivery> deliveries = new LinkedBlockingQueue<>();
        MsgDispatcher dispatcher = new MsgDispatcher() {
            @Override
            public void transfer(String message, ChannelId channelId) {
                deliveries.add(new Delivery(message, channelId));
            }

            @Override
            public void shutdown() {
            }
        };
        LogRecieverConfiguration config = new LogRecieverConfiguration();
        config.setPort(0); // Let the OS assign an unused port, avoiding a reservation race.
        config.setSocketBacklog(16);
        config.setSocketSendBuffSize(8192);
        config.setSocketReceiveBuffSize(8192);
        config.setDispatcherStrategy("HASH");
        config.setFreeMsgAsyncQueueSize(32);
        config.setLogDispatcherQueueSize(32);
        LogReceiverEntry receiver = new LogReceiverEntry(config, dispatcher);
        try {
            receiver.start();
            assertNotNull(receiver.f);
            assertTrue(receiver.f.isSuccess());
            int port = ((InetSocketAddress) receiver.f.channel().localAddress()).getPort();
            InetSocketAddress address = new InetSocketAddress("127.0.0.1", port);
            try (Socket first = new Socket(); Socket second = new Socket()) {
                first.connect(address, 5000);
                second.connect(address, 5000);

                String firstEvent = "{\"message\":\"first connection\"}\n";
                write(first, firstEvent);
                Delivery firstDelivery = deliveries.poll(5, TimeUnit.SECONDS);
                assertNotNull(firstDelivery, "The receiver must dispatch the first client's event");
                assertEquals(firstEvent, firstDelivery.message());

                String secondEvent = "{\"message\":\"second connection\"}\n";
                write(second, secondEvent);
                Delivery secondDelivery = deliveries.poll(5, TimeUnit.SECONDS);
                assertNotNull(secondDelivery, "The receiver must dispatch the second client's event");
                assertEquals(secondEvent, secondDelivery.message());
                assertNotEquals(firstDelivery.channelId(), secondDelivery.channelId());

                String nextEvent = "{\"message\":\"later event\"}\n";
                write(first, nextEvent);
                assertEquals(new Delivery(nextEvent, firstDelivery.channelId()),
                        deliveries.poll(5, TimeUnit.SECONDS),
                        "Subsequent events must retain the originating connection's identity");
            }
        } finally {
            receiver.stop();
        }
        assertFalse(receiver.f.channel().isOpen(), "Shutdown must close the listening socket");
        assertTrue(receiver.f.channel().closeFuture().isDone());
        assertTrue(deliveries.isEmpty(), "Events must not be dispatched more than once");
    }

    @Test
    @Timeout(20)
    @SuppressWarnings("deprecation")
    void receivesEncryptedEventsWhenTlsIsEnabled() throws Exception {
        SelfSignedCertificate ssc = new SelfSignedCertificate();
        BlockingQueue<Delivery> deliveries = new LinkedBlockingQueue<>();
        MsgDispatcher dispatcher = new MsgDispatcher() {
            @Override
            public void transfer(String message, ChannelId channelId) {
                deliveries.add(new Delivery(message, channelId));
            }

            @Override
            public void shutdown() {
            }
        };
        LogRecieverConfiguration config = new LogRecieverConfiguration();
        config.setPort(0);
        config.setSocketBacklog(16);
        config.setSocketSendBuffSize(8192);
        config.setSocketReceiveBuffSize(8192);
        config.setDispatcherStrategy("HASH");
        config.setFreeMsgAsyncQueueSize(32);
        config.setLogDispatcherQueueSize(32);
        config.setTlsEnabled(true);
        config.setTlsCertChainPath(ssc.certificate().getAbsolutePath());
        config.setTlsPrivateKeyPath(ssc.privateKey().getAbsolutePath());

        LogReceiverEntry receiver = new LogReceiverEntry(config, dispatcher);
        try {
            receiver.start();
            assertNotNull(receiver.f);
            assertTrue(receiver.f.isSuccess());
            int port = ((InetSocketAddress) receiver.f.channel().localAddress()).getPort();

            KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
            trustStore.load(null, null);
            trustStore.setCertificateEntry("server", ssc.cert());
            TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(trustStore);
            SSLContext clientSslContext = SSLContext.getInstance("TLS");
            clientSslContext.init(null, tmf.getTrustManagers(), null);

            try (SSLSocket sslSocket = (SSLSocket) clientSslContext.getSocketFactory().createSocket("127.0.0.1", port)) {
                sslSocket.startHandshake();
                String event = "{\"message\":\"tls encrypted event\"}\n";
                write(sslSocket, event);
                Delivery delivery = deliveries.poll(5, TimeUnit.SECONDS);
                assertNotNull(delivery, "The receiver must decrypt and dispatch TLS events");
                assertEquals(event, delivery.message());
            }
        } finally {
            receiver.stop();
            ssc.delete();
        }
    }

    @Test
    void throwsWhenTlsIsEnabledWithoutCertificatePaths() {
        MsgDispatcher noop = new MsgDispatcher() {
            @Override
            public void transfer(String message, ChannelId channelId) {
            }

            @Override
            public void shutdown() {
            }
        };
        LogRecieverConfiguration config = new LogRecieverConfiguration();
        config.setPort(0);
        config.setSocketBacklog(16);
        config.setSocketSendBuffSize(8192);
        config.setSocketReceiveBuffSize(8192);
        config.setDispatcherStrategy("HASH");
        config.setFreeMsgAsyncQueueSize(32);
        config.setLogDispatcherQueueSize(32);
        config.setTlsEnabled(true);

        assertThrows(IllegalArgumentException.class, () -> new LogReceiverEntry(config, noop));
    }

    @Test
    @Timeout(20)
    void closesIdleConnectionWhenReadTimeoutIsConfigured() throws Exception {
        MsgDispatcher noop = new MsgDispatcher() {
            @Override
            public void transfer(String message, ChannelId channelId) {
            }

            @Override
            public void shutdown() {
            }
        };
        LogRecieverConfiguration config = new LogRecieverConfiguration();
        config.setPort(0);
        config.setSocketBacklog(16);
        config.setSocketSendBuffSize(8192);
        config.setSocketReceiveBuffSize(8192);
        config.setDispatcherStrategy("HASH");
        config.setFreeMsgAsyncQueueSize(32);
        config.setLogDispatcherQueueSize(32);
        config.setReadTimeoutSeconds(1);

        LogReceiverEntry receiver = new LogReceiverEntry(config, noop);
        try {
            receiver.start();
            int port = ((InetSocketAddress) receiver.f.channel().localAddress()).getPort();
            try (Socket client = new Socket()) {
                client.connect(new InetSocketAddress("127.0.0.1", port), 5000);
                client.setSoTimeout(5000);
                // Server should close the idle socket after ~1 second without sending any data.
                assertEquals(-1, client.getInputStream().read());
            }
        } finally {
            receiver.stop();
        }
    }

    private static void write(Socket socket, String message) throws Exception {
        socket.getOutputStream().write(message.getBytes(StandardCharsets.UTF_8));
        socket.getOutputStream().flush();
    }

    private record Delivery(String message, ChannelId channelId) {
    }
}
