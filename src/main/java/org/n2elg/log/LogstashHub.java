package org.n2elg.log;

import java.io.IOException;
import java.net.URISyntaxException;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.util.Strings;
import org.n2elg.log.authentication.AuthenticaionChecker;
import org.n2elg.log.authentication.DefaultAuthenticationChecker;
import org.n2elg.log.configuration.ConfigurationLoader;
import org.n2elg.log.configuration.LogstashHubDelegatedConfiguration;
import org.n2elg.log.receiver.LogReceiverEntry;
import org.n2elg.log.web.LogStashWebServer;
import org.n2elg.log.web.SseStreamPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class LogstashHub {

    public static void main(String[] args) throws IOException, InterruptedException, URISyntaxException {
        String envProfile = System.getenv("HUB_PROFILE");
        if (Strings.isBlank(envProfile)) {
            envProfile = System.getProperty("HUB_PROFILE", "default");
        }
        ConfigurationLoader loader = new ConfigurationLoader();
        LogstashHubDelegatedConfiguration config = loader.load();
        System.setProperty("CON_LOG_PATH", config.getLog().getLogPath());
        System.setProperty("SRV_LOG_SIZE", config.getLog().getMaxSingleLogSize());
        System.setProperty("ACC_FILE_SIZE", config.getLog().getMaxAccumulatedLogSize());
        System.setProperty("LAST_MODIFY", config.getLog().getMaxLastModified());
        System.setProperty("COM_COUNT_PER_H", String.valueOf(config.getLog().getMaxCountOfCompressedPerHour()));
        Logger logger = LoggerFactory.getLogger(LogstashHub.class);
        logger.info("Load environment profile - {} ", envProfile);
        MsgDispatcher sseLogDispatcher = SseStreamPublisher.getInstance();
        EntryPoint logReceiverEntry = new LogReceiverEntry(config.getReceiver(), sseLogDispatcher);
        AuthenticaionChecker checker = new DefaultAuthenticationChecker();
        EntryPoint sseEntryPoint = new LogStashWebServer(config.getSseServer(), checker);
        gracefulShutdown(sseEntryPoint, logReceiverEntry);
        logReceiverEntry.start();
        sseEntryPoint.start();

    }

    private static void gracefulShutdown(EntryPoint sseEntry, EntryPoint logReceiverEntry) {
        Thread shutdownThread = new Thread(() -> {
            logReceiverEntry.stop();
            sseEntry.stop();
            LogManager.shutdown();
        });
        shutdownThread.setName("Graceful-shutdown");
        Runtime.getRuntime().addShutdownHook(shutdownThread);
    }
}