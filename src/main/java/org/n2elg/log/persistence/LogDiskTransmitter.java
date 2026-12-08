package org.n2elg.log.persistence;

import java.lang.invoke.MethodHandles;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import org.apache.logging.log4j.ThreadContext;
import org.jctools.queues.varhandle.MpscVarHandleArrayQueue;
import org.n2elg.log.logevent.LogstashLogEvent;
import org.slf4j.Logger;

import lombok.extern.slf4j.Slf4j;
import tools.jackson.core.JacksonException;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.ObjectReader;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.module.blackbird.BlackbirdModule;

@Slf4j
public class LogDiskTransmitter implements LogTransmitter, Runnable {
    private static final String SYSTEM_LINE_SEPARATOR = System.lineSeparator();
    private static final long INNER_THREAD_SLEEP_MILLIS = 20L;
    private static final int MAX_RETRY_TIME = 20;
    private final ObjectReader jsonReader;
    private final Logger logWriter;
    private MpscVarHandleArrayQueue<String> logStreamQueue;
    private final String writerName;
    private final Thread consumer;

    public LogDiskTransmitter(Logger logWriter, int maxConcurrentLog, int index) {
        ObjectMapper mapper = JsonMapper.builder()
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .addModule(new BlackbirdModule() {
                    @Override
                    protected Function<Class<?>, MethodHandles.Lookup> findLookup() {
                        var lookup = MethodHandles.lookup();
                        return type -> type == LogstashLogEvent.class ? lookup : null;
                    }
                })
                .build();
        this.jsonReader = mapper.readerFor(new TypeReference<LogstashLogEvent>() {
        });
        this.logWriter = logWriter;
        this.logStreamQueue = new MpscVarHandleArrayQueue<>(maxConcurrentLog);
        this.writerName = "DiskWriter-" + (index + 1);
        this.consumer = new Thread(this, this.writerName);
        this.consumer.setDaemon(false);
    }

    @Override
    public void run() {
        while (!this.consumer.isInterrupted()) {
            String batchJson = logStreamQueue.poll();
            try {
                if (batchJson == null) {
                    log.debug("There is no log event in queue");
                    TimeUnit.MILLISECONDS.sleep(INNER_THREAD_SLEEP_MILLIS);
                } else {
                    splitAndWriteLogs(batchJson);
                }
            } catch (InterruptedException e) {
                log.debug("Thread {} will quit because of {}", Thread.currentThread().getName(), e.getMessage());
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                log.warn("Unexpected error happens, skip this log event", e);
            }
        }
        log.debug("Before quit this dispatcher, clean up spoooled logs in {}", this.writerName);
        logStreamQueue.drain(this::splitAndWriteLogs);
        log.info("Spooled logs have been written to files, thread quits");
    }

    @Override
    public void transmit(String logContent) {
        boolean result = logStreamQueue.offer(logContent);
        if (!result) {
            log.warn("{}'s queue is full, skip this log event", this.writerName);
        }
    }

    @Override
    public void start() {
        this.consumer.start();
        log.info("{} has been created and started up", this.writerName);
    }

    @Override
    public void stop() {
        if (this.consumer.isAlive()) {
            this.consumer.interrupt();
        }
        for (int i = 0; i < MAX_RETRY_TIME; i++) {
            if (this.consumer.isAlive()) {
                try {
                    TimeUnit.MILLISECONDS.sleep(INNER_THREAD_SLEEP_MILLIS);
                } catch (InterruptedException e) {
                    log.warn("Sleeping in interrupted when waiting for close writer {}", this.writerName);
                }
            } else {
                break;
            }
        }
    }

    private void splitAndWriteLogs(String batchString) {
        String lineSeparator = getLineSeparator(batchString);
        String[] jsonStrings = batchString.split(lineSeparator);
        log.debug("{} logs are received", jsonStrings.length);
        Arrays.stream(jsonStrings).forEach(jsonString -> {
            if (!jsonString.isEmpty()) {
                try {
                    persistToDisk(jsonString, lineSeparator);
                } catch (JacksonException e) {
                    log.warn("Fail to deserialize this log event {} with line separator 0x{}", jsonString,
                            HexFormat.of().formatHex(lineSeparator.getBytes()), e);
                }
            }
        });
    }

    @SuppressWarnings("java:S2629")
    private void persistToDisk(String json, String lineSeparator) {
        LogstashLogEvent event = this.jsonReader.readValue(json);
        // Timestamp
        ThreadContext.put("TS", event.getTimestamp());
        // Log Level
        ThreadContext.put("LL", event.getLevel());
        // Host Name
        ThreadContext.put("HN", event.getSourceHost());
        // Service Name
        ThreadContext.put("SN", event.getServiceName());
        // Transaction ID
        ThreadContext.put("TX_ID", event.getTransactionId());
        ThreadContext.put("PID", event.getPID());
        /*
         * String.formart or String.join String.concat in some way is super slower than
         * StringBuilder. Although there are many articles introduce that there is no
         * difference with using operator "+" or StringBuilder (JVM will optimize it).
         * To 100% ensure there is no performanace degradation, I still choose
         * StringBuilder.
         * Output LOG_PATTERN = "[] [] %s  :%s"
         */
        StringBuilder sb = new StringBuilder(4096);
        sb.append("[t:").append(event.getThreadName()).append("][m:");
        sb.append(event.getCallerMethodName());
        sb.append("] ").append(event.getLoggerName()).append("  :  ");
        sb.append(event.getMessage());
        if (event.getStackTrace() != null && !event.getStackTrace().isEmpty()) {
            sb.append(SYSTEM_LINE_SEPARATOR);
            if (SYSTEM_LINE_SEPARATOR.equals(lineSeparator)) {
                sb.append(event.getStackTrace());
            } else {
                sb.append(event.getStackTrace().replace(lineSeparator, SYSTEM_LINE_SEPARATOR));
            }
        }
        logWriter.info(sb.toString());
        ThreadContext.clearMap();
    }

    /**
     * Windows/Linux/MacOS line separator
     */
    protected String getLineSeparator(String message) {
        for (int i = 0; i < message.length(); i++) {
            char c = message.charAt(i);
            if (c == '\r') {
                return message.startsWith("\n", i + 1) ? "\r\n" : "\r";
            }
            if (c == '\n') {
                return "\n";
            }
        }
        return SYSTEM_LINE_SEPARATOR;
    }
}
