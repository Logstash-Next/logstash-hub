package org.n2elg.log.receiver;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelId;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.util.CharsetUtil;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class LogFrameHandler extends ChannelInboundHandlerAdapter {

    private static final byte JSON_START_FLAG = '{';
    private static final byte JSON_END_FLAG = '}';
    private static final byte QUOTE_FLAG = '"';
    private static final byte ESCAPE_FLAG = '\\';
    private static final byte LINE_FEED = '\n';
    private static final byte CARRIAGE_RETURN = '\r';
    private static final int DEFAULT_PENDING_CAPACITY = 16 * 1024;
    private static final int SHRINK_THRESHOLD_BYTES = 256 * 1024;

    private final FreeMsgAsyncExecutor freeMsgAsyncExecutor;

    // Channel-scoped heap buffer and incremental parser state (single EventLoop
    // thread, lock-free).
    private ByteBuf pendingBuf = Unpooled.EMPTY_BUFFER;
    private int depth = 0;
    private boolean inString = false;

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
            int incomingLen = in.readableBytes();
            if (incomingLen == 0) {
                return;
            }
            int readerIndex = in.readerIndex();
            printIncomingMessages(channelId, in, readerIndex, incomingLen);

            if (pendingBuf.readableBytes() == 0) {
                handleWithoutPending(ctx, in, readerIndex, incomingLen);
            } else {
                handleWithPending(ctx, in, readerIndex, incomingLen);
            }
        } finally {
            freeMsgAsyncExecutor.free(msg);
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        resetState();
        super.channelInactive(ctx);
    }

    @Override
    public void handlerRemoved(ChannelHandlerContext ctx) throws Exception {
        resetState();
        super.handlerRemoved(ctx);
    }

    private void handleWithoutPending(ChannelHandlerContext ctx, ByteBuf in, int readerIndex, int incomingLen) {
        int endExclusive = readerIndex + incomingLen;
        int lastCompleteEnd = splitComplete(in, readerIndex, endExclusive);
        if (lastCompleteEnd == 0) {
            appendToPending(in, readerIndex, incomingLen);
            return;
        }
        String completePayload = in.toString(readerIndex, lastCompleteEnd - readerIndex, CharsetUtil.UTF_8);
        int remaining = endExclusive - lastCompleteEnd;
        if (remaining > 0) {
            appendToPending(in, lastCompleteEnd, remaining);
        }
        ctx.fireChannelRead(completePayload);
    }

    private void handleWithPending(ChannelHandlerContext ctx, ByteBuf in, int readerIndex, int incomingLen) {
        // Compact only when remaining writable space cannot fit the incoming chunk.
        if (pendingBuf.writableBytes() < incomingLen) {
            pendingBuf.discardReadBytes();
        }
        int oldWriterIndex = pendingBuf.writerIndex();
        appendToPending(in, readerIndex, incomingLen);
        int newWriterIndex = pendingBuf.writerIndex();

        int lastCompleteEnd = splitComplete(pendingBuf, oldWriterIndex, newWriterIndex);
        if (lastCompleteEnd == 0) {
            return;
        }

        int currentReaderIndex = pendingBuf.readerIndex();
        String completePayload = pendingBuf.toString(
                currentReaderIndex, lastCompleteEnd - currentReaderIndex, CharsetUtil.UTF_8);
        pendingBuf.readerIndex(lastCompleteEnd);
        if (pendingBuf.readableBytes() == 0) {
            pendingBuf.clear();
            if (pendingBuf.capacity() > SHRINK_THRESHOLD_BYTES) {
                pendingBuf = Unpooled.EMPTY_BUFFER;
            }
        }
        ctx.fireChannelRead(completePayload);
    }

    private void printIncomingMessages(ChannelId channelId, ByteBuf in, int readerIndex, int length) {
        if (log.isDebugEnabled()) {
            log.debug("Message Received in channel {}: {}", channelId,
                    in.toString(readerIndex, length, CharsetUtil.UTF_8));
        }
    }

    /*
     * Frame objects without parsing JSON values. Skip quoted strings using
     * indexOf instead of checking every character for braces and escapes.
     * The retained partial payload is rescanned on the next read.
     */

    private int splitComplete(ByteBuf buf, int startInclusive, int endExclusive) {
        int lastCompleteEnd = 0;
        int index = startInclusive;

        // Resume scanning inside an unclosed string from the previous packet.
        if (inString) {
            int closeQuote = findStringEnd(buf, index, endExclusive);
            if (closeQuote < 0) {
                return 0;
            }
            inString = false;
            index = closeQuote + 1;
        }

        for (; index < endExclusive; index++) {
            byte currentChar = buf.getByte(index);
            if (currentChar == QUOTE_FLAG) {
                int closeQuote = findStringEnd(buf, index + 1, endExclusive);
                if (closeQuote < 0) {
                    inString = true;
                    break;
                }
                index = closeQuote;
                continue;
            }
            if (currentChar == JSON_START_FLAG) {
                depth++;
                continue;
            }
            if (currentChar == JSON_END_FLAG && depth > 0 && --depth == 0) {
                index = skipLFCR(buf, index, endExclusive);
                lastCompleteEnd = index + 1;
            }
        }
        return lastCompleteEnd;
    }

    private int findStringEnd(ByteBuf buf, int searchFrom, int endExclusive) {
        int minIndex = buf.readerIndex();
        int quote;
        while ((quote = buf.indexOf(searchFrom, endExclusive, QUOTE_FLAG)) >= 0) {
            int beforeBackslashes = quote - 1;
            while (beforeBackslashes >= minIndex && buf.getByte(beforeBackslashes) == ESCAPE_FLAG) {
                beforeBackslashes--;
            }
            // An odd number of consecutive backslashes escapes this quote.
            if (((quote - beforeBackslashes - 1) & 1) == 0) {
                return quote;
            }
            searchFrom = quote + 1;
        }
        return -1;
    }

    private int skipLFCR(ByteBuf buf, int index, int endExclusive) {
        while (index + 1 < endExclusive) {
            byte separator = buf.getByte(index + 1);
            if (separator == LINE_FEED || separator == CARRIAGE_RETURN) {
                index++;
            } else {
                break;
            }
        }
        return index;
    }

    private void appendToPending(ByteBuf in, int srcIndex, int len) {
        if (pendingBuf == Unpooled.EMPTY_BUFFER) {
            pendingBuf = Unpooled.buffer(Math.max(DEFAULT_PENDING_CAPACITY, len));
        }
        pendingBuf.writeBytes(in, srcIndex, len);
    }

    private void resetState() {
        pendingBuf = Unpooled.EMPTY_BUFFER;
        depth = 0;
        inString = false;
    }

}
