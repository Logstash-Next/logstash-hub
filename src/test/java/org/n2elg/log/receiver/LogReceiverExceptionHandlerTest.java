package org.n2elg.log.receiver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.SocketException;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.timeout.ReadTimeoutException;

class LogReceiverExceptionHandlerTest {

    static Stream<Arguments> exceptions() {
        return Stream.of(
                Arguments.of(new SocketException("Connection reset"), Level.WARN),
                Arguments.of(ReadTimeoutException.INSTANCE, Level.WARN),
                Arguments.of(new SocketException("Broken pipe"), Level.ERROR),
                Arguments.of(new IllegalStateException("unexpected failure"), Level.ERROR));
    }

    @ParameterizedTest
    @MethodSource("exceptions")
    void logsTheAppropriateSeverityAndKeepsTheChannelUsable(Throwable cause, Level expectedLevel) {
        List<LogEvent> events = new ArrayList<>();
        Logger logger = (Logger) LogManager.getLogger(LogReceiverExceptionHandler.class);
        Level previousLevel = logger.getLevel();
        AbstractAppender appender = new AbstractAppender("receiver-exception-test", null, null, false,
                Property.EMPTY_ARRAY) {
            @Override
            public void append(LogEvent event) {
                events.add(event.toImmutable());
            }
        };
        appender.start();
        logger.addAppender(appender);
        logger.setLevel(Level.WARN);
        EmbeddedChannel channel = new EmbeddedChannel(new LogReceiverExceptionHandler());
        try {
            channel.pipeline().fireExceptionCaught(cause);
            channel.checkException();

            assertEquals(1, events.size());
            LogEvent event = events.getFirst();
            assertEquals(expectedLevel, event.getLevel());
            if (expectedLevel == Level.WARN) {
                String message = event.getMessage().getFormattedMessage();
                assertTrue(message.contains("Connection reset") || message.contains("Read timeout"));
                assertTrue(message.contains(channel.remoteAddress().toString()));
            } else {
                assertSame(cause, event.getThrown(), "Unexpected errors must retain their stack trace");
            }
            assertTrue(channel.isActive());
            assertTrue(channel.writeInbound("next message"));
            assertEquals("next message", channel.readInbound());
        } finally {
            channel.finishAndReleaseAll();
            logger.removeAppender(appender);
            logger.setLevel(previousLevel);
            appender.stop();
        }
    }
}
