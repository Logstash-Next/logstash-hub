package org.n2elg.log.receiver;

import java.util.concurrent.ConcurrentHashMap;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelId;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.util.CharsetUtil;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class LogFrameHandler extends ChannelInboundHandlerAdapter {

    private static final ConcurrentHashMap<Integer, String> halfPackets = new ConcurrentHashMap<>();
    private static final char JSON_START_FLAG = '{';
    private static final char JSON_END_FLAG = '}';
    private static final char LINE_FEED = '\n';
    private static final char CARRIAGE_RETURN = '\r';
    private final FreeMsgAsyncExecutor freeMsgAsyncExecutor;

    /**
     * This decoder is to resolve the problem of TCP sticky packet or half packet
     * which may cause by Nagle's algorithm (used as default in TCP layer) or
     * Sliding Window or TCP Congestion Control
     * 
     * Nagle's Algorithm:
     * is a means of improving the efficiency of TCP/IP networks
     * by reducing the number of packets that need to be sent over the network. It
     * was defined by John Nagle while working for Ford Aerospace. It was published
     * in 1984 as a Request for Comments (RFC) with title Congestion Control in
     * IP/TCP Internetworks in RFC 896.
     * 
     * The RFC describes what Nagle calls the "small-packet problem", where an
     * application repeatedly emits data in small chunks, frequently only 1 byte in
     * size. Since TCP packets have a 40-byte header (20 bytes for TCP, 20 bytes for
     * IPv4), this results in a 41-byte packet for 1 byte of useful information, a
     * huge overhead. This situation often occurs in Telnet sessions, where most
     * keypresses generate a single byte of data that is transmitted immediately.
     * Worse, over slow links, many such packets can be in transit at the same time,
     * potentially leading to congestion collapse.
     * 
     * Nagle's algorithm works by combining a number of small outgoing messages and
     * sending them all at once. Specifically, as long as there is a sent packet for
     * which the sender has received no acknowledgment, the sender should keep
     * buffering its output until it has a full packet's worth of output, thus
     * allowing output to be sent all at once.
     */

    public LogFrameHandler(FreeMsgAsyncExecutor freeMsgAsyncExecutor) {
        this.freeMsgAsyncExecutor = freeMsgAsyncExecutor;
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        ByteBuf in = (ByteBuf) msg;
        ChannelId channelId = ctx.channel().id();
        try {
            String incoming = in.toString(CharsetUtil.UTF_8);
            printIncomingMessages(channelId, incoming);
            int channelKey = channelId.hashCode();
            String mergedPayload = halfPackets.getOrDefault(channelKey, "") + incoming;
            PayloadSplitResult splitResult = splitCompletePayload(mergedPayload);
            if (splitResult.remainingPayload.isEmpty()) {
                halfPackets.remove(channelKey);
            } else {
                halfPackets.put(channelKey, splitResult.remainingPayload);
            }
            if (!splitResult.completePayload.isEmpty()) {
                ctx.fireChannelRead(splitResult.completePayload);
            }

        } finally {
            freeMsgAsyncExecutor.free(msg);
        }
    }

    private void printIncomingMessages(ChannelId channelId, String message) {
        if (log.isDebugEnabled()) {
            log.debug("Message Received in channel {}: {}", channelId, message);
        }
    }

    /*
     * Frame objects without parsing JSON values. Skip quoted strings using
     * indexOf instead of checking every character for braces and escapes.
     * The retained partial payload is rescanned on the next read.
     */

    private PayloadSplitResult splitCompletePayload(String payload) {
        if (payload == null || payload.isEmpty()) {
            return new PayloadSplitResult("", "");
        }
        int depth = 0;
        int lastCompleteIndexExclusive = 0;
        for (int index = 0; index < payload.length(); index++) {
            char currentChar = payload.charAt(index);
            if (currentChar == '"') {
                index = findStringEnd(payload, index);
                if (index < 0) {
                    break;
                }
                continue;
            }
            if (currentChar == JSON_START_FLAG) {
                depth++;
                continue;
            }
            if (currentChar == JSON_END_FLAG && depth-- > 0 && depth == 0) {
                lastCompleteIndexExclusive = skipLFCR(index, payload);
            }
        }
        if (lastCompleteIndexExclusive == 0) {
            return new PayloadSplitResult("", payload);
        }
        return new PayloadSplitResult(payload.substring(0, lastCompleteIndexExclusive),
                payload.substring(lastCompleteIndexExclusive));
    }

    private int findStringEnd(String payload, int openingQuote) {
        int quote = openingQuote;
        while ((quote = payload.indexOf('"', quote + 1)) >= 0) {
            int beforeBackslashes = quote - 1;
            while (beforeBackslashes > openingQuote && payload.charAt(beforeBackslashes) == '\\') {
                beforeBackslashes--;
            }
            // An odd number of consecutive backslashes escapes this quote.
            if (((quote - beforeBackslashes - 1) & 1) == 0) {
                return quote;
            }
        }
        return -1;
    }

    private int skipLFCR(int index, String payload) {
        int completeEnd = index + 1;
        while (completeEnd < payload.length()) {
            char separator = payload.charAt(completeEnd);
            if (separator == LINE_FEED || separator == CARRIAGE_RETURN) {
                completeEnd++;
            } else {
                break;
            }
        }
        return completeEnd;
    }

    private record PayloadSplitResult(String completePayload, String remainingPayload) {
    }

}
