package org.n2elg.log.web;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.Proxy;
import java.net.URI;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.n2elg.log.authentication.DefaultAuthenticationChecker;
import org.n2elg.log.configuration.SSEConfiguration;

class LogStashWebServerTest {

    @Test
    @Timeout(20)
    void servesTheSseHandshakeOverHttp() throws Exception {
        SSEConfiguration config = new SSEConfiguration();
        config.setPort(0);
        LogStashWebServer server = new LogStashWebServer(config, new DefaultAuthenticationChecker() {
            @Override
            public boolean isEnabled() {
                return false;
            }
        });
        try {
            server.start();
            URI endpoint = URI.create("http://127.0.0.1:" + server.boundPort() + "/sse/logstream");
            HttpURLConnection connection = (HttpURLConnection) endpoint.toURL().openConnection(Proxy.NO_PROXY);
            connection.setConnectTimeout(5000);
            connection.setReadTimeout(5000);
            try {
                assertEquals(HttpURLConnection.HTTP_OK, connection.getResponseCode());
                assertEquals("text/event-stream;charset=UTF-8", connection.getContentType());
                assertEquals("chunked", connection.getHeaderField("Transfer-Encoding"));
                try (var stream = new BufferedReader(new InputStreamReader(connection.getInputStream(), UTF_8))) {
                    assertTrue(stream.readLine().matches("retry: [1-9][0-9]*"));
                    assertEquals("", stream.readLine());
                    assertEquals("event: connected", stream.readLine());
                    assertEquals("data: ok", stream.readLine());
                    assertEquals("", stream.readLine());
                }
            } finally {
                connection.disconnect();
            }
        } finally {
            server.stop();
        }
    }
}
