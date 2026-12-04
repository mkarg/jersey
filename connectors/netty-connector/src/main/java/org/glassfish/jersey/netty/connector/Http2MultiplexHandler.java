/*
 * Copyright (c) 2026 Oracle and/or its affiliates. All rights reserved.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License v. 2.0, which is available at
 * http://www.eclipse.org/legal/epl-2.0.
 *
 * This Source Code may also be made available under the following Secondary
 * Licenses when the conditions for such availability set forth in the
 * Eclipse Public License v. 2.0 are satisfied: GNU General Public License,
 * version 2 with the GNU Classpath Exception, which is available at
 * https://www.gnu.org/software/classpath/license.html.
 *
 * SPDX-License-Identifier: EPL-2.0 OR GPL-2.0 WITH Classpath-exception-2.0
 */

package org.glassfish.jersey.netty.connector;

import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.handler.codec.http2.Http2Connection;
import io.netty.handler.codec.http2.Http2Exception;
import io.netty.handler.codec.http2.HttpToHttp2ConnectionHandler;
import io.netty.handler.codec.http2.Http2HeadersFrame;
import io.netty.handler.codec.http2.Http2Stream;
import io.netty.util.concurrent.Future;

/**
 * The stream router of the multiplexed HTTP/2 requests: one instance lives in the pipeline of every
 * HTTP/2 connection and dispatches the translated response parts to the request handler of the
 * stream they belong to, so many requests share one connection concurrently (the HTTP/2
 * multiplexing).
 * <p>
 * <b>Binding:</b> the stream id is allocated by the HTTP/2 connection handler when the request head
 * is written, on the channel's event loop. {@link #begin(JerseyClientHandler, Runnable)} enqueues
 * the request state together with the request head write as one event loop task, and the stream
 * creation (which happens synchronously inside that write) binds the allocated stream id to the
 * enqueued state: the event loop serializes the tasks, so the binding is race free.
 * <p>
 * <b>Capacity:</b> a server announces how many concurrent streams it accepts
 * (SETTINGS_MAX_CONCURRENT_STREAMS); opening more streams would be refused. Until the server's
 * settings are received, only one stream per fresh connection is opened; afterwards the announced
 * value governs, and a request that does not fit anymore is refused by
 * {@link #begin(JerseyClientHandler, Runnable)} so the caller opens another connection.
 * <p>
 * <b>Routing:</b> the response head arrives with the internal stream id header (set by the Netty
 * HTTP/2 conversion), the content chunks and the stream failures arrive as the
 * {@link Http2StreamContent} / {@link Http2StreamFailure} markers of the incremental frame
 * listener. The consumption of the flow controlled bytes is decided here per stream: the streams
 * that are surfaced early are consumed by their reader (backpressure), everything else (buffered
 * delivery, failed or unknown streams) is consumed immediately as the bytes arrive.
 */
final class Http2MultiplexHandler extends ChannelDuplexHandler {

    /** A routed content chunk of one HTTP/2 stream. */
    static final class Http2StreamContent extends io.netty.handler.codec.http.DefaultHttpContent {

        private final int streamId;

        Http2StreamContent(final int streamId, final ByteBuf content) {
            super(content);
            this.streamId = streamId;
        }

        int streamId() {
            return streamId;
        }
    }

    /** The end of the response body of one HTTP/2 stream (the END_STREAM). */
    static final class Http2StreamEnd {

        private final int streamId;

        Http2StreamEnd(final int streamId) {
            this.streamId = streamId;
        }

        int streamId() {
            return streamId;
        }
    }

    /** A failure of one HTTP/2 stream (RST_STREAM, or the GOAWAY invalidation). */
    static final class Http2StreamFailure {

        private final int streamId;
        private final Throwable cause;

        Http2StreamFailure(final int streamId, final Throwable cause) {
            this.streamId = streamId;
            this.cause = cause;
        }

        int streamId() {
            return streamId;
        }

        Throwable cause() {
            return cause;
        }
    }

    /** The marker the incremental frame listener fires when the server's settings arrived. */
    static final Http2SettingsReceived HTTP2_SETTINGS_RECEIVED = new Http2SettingsReceived();

    /** The server's settings arrived (the stream capacity is known now). */
    static final class Http2SettingsReceived {
    }

    private static final CharSequence STREAM_ID_HEADER =
            io.netty.handler.codec.http2.HttpConversionUtil.ExtensionHeaderNames.STREAM_ID.text();

    /** The per-request state of one multiplexed stream. */
    private final class StreamBinding {
        private final JerseyClientHandler handler;
        /** The inactivity timeout of this stream's request; a timer is armed if it is positive. */
        private final int readTimeoutMillis;
        /** The armed inactivity timer of this stream, or {@code null} if none. */
        private io.netty.util.concurrent.ScheduledFuture<?> inactivityTimeout;
        private boolean failed;

        StreamBinding(final JerseyClientHandler handler, final int readTimeoutMillis) {
            this.handler = handler;
            this.readTimeoutMillis = readTimeoutMillis;
        }
    }

    private final Http2Connection connection;
    private final ArrayDeque<JerseyClientHandler> pending = new ArrayDeque<>();
    private final Map<Integer, StreamBinding> streams = new HashMap<>();
    private final AtomicBoolean settingsReceived = new AtomicBoolean(false);
    private final CountDownLatch settingsLatch = new CountDownLatch(1);

    /**
     * The read timeout of the request whose head write is currently in flight: the stream binding
     * is created synchronously within that write (on the event loop, in order with the begins), so
     * it takes the timeout of the stream it belongs to. Accessed on the event loop only.
     */
    private int pendingReadTimeoutMillis;

    Http2MultiplexHandler(final Http2Connection connection) {
        this.connection = connection;
        // the binding of the allocated stream ids to the request states: onStreamAdded runs on the
        // event loop, synchronously inside the request head write, in the order of the pending queue
        connection.addListener(new io.netty.handler.codec.http2.Http2EventAdapter() {
            @Override
            public void onStreamAdded(final Http2Stream stream) {
                final JerseyClientHandler handler = pending.poll();
                if (handler != null) {
                    final StreamBinding binding = new StreamBinding(handler, pendingReadTimeoutMillis);
                    streams.put(stream.id(), binding);
                    armInactivityTimeout(binding, stream.id());
                }
            }
        });
    }

    /**
     * The server's settings arrived: from now on the announced stream capacity governs.
     */
    void settingsReceived() {
        settingsReceived.set(true);
        settingsLatch.countDown();
    }

    /**
     * Whether the request fits onto this connection: the capacity is the server's announced
     * concurrent stream limit; until the server's settings are received only one stream is opened,
     * so a fresh connection is never oversubscribed.
     *
     * @return the number of streams that may still be opened on this connection.
     */
    private int remainingCapacity() {
        if (!settingsReceived.get()) {
            return streams.isEmpty() && pending.isEmpty() ? 1 : 0;
        }
        // the server's announced SETTINGS_MAX_CONCURRENT_STREAMS is applied to the local endpoint
        // (DefaultHttp2ConnectionEncoder.remoteSettings), which is also the endpoint whose stream
        // creation Netty enforces it on (DefaultStream.open checks the creating endpoint), so this
        // mirrors exactly the gate Netty itself would apply to the request head write
        final int serverCapacity = connection.local().maxActiveStreams();
        return serverCapacity - connection.local().numActiveStreams();
    }

    /**
     * Begins a multiplexed request: the request state is bound to the stream id the connection
     * handler allocates for the request head, and the head is written. Runs on the channel's event
     * loop, in order with every other begin, so the binding is race free.
     * <p>
     * <b>Failed writes count as accepted:</b> if the submitted task fails (e.g. the write of the
     * request head throws), this method still returns {@code true}. That is intentional: a failed
     * request must not be retried on another connection, because the request was handed over to
     * this connection already - retrying it here would send the request twice (a duplicate). The
     * failure is reported through the request's own channel instead (the write future listener
     * completes the response exceptionally), so the caller gets the error without a resend.
     *
     * @param handler the request's handler.
     * @param requestHeadWrite the write of the request head (the stream is allocated within it).
     * @param readTimeoutMillis the inactivity timeout of this request ({@code 0} = unbounded).
     * @return whether the request fits onto this connection ({@code false} = saturated: the caller
     *         must open another connection; {@code true} = accepted, including the failed-write
     *         case above).
     */
    boolean begin(final JerseyClientHandler handler, final Runnable requestHeadWrite,
            final int readTimeoutMillis) {
        if (remainingCapacity() <= 0 && !settingsReceived.get()) {
            // the server's settings (the stream capacity) have not arrived yet, while this
            // connection already carries a stream: the settings travel on the very first exchange,
            // so the request waits briefly for them instead of opening another connection
            try {
                settingsLatch.await(1, TimeUnit.SECONDS);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        if (remainingCapacity() <= 0) {
            return false;
        }
        try {
            final Future<Boolean> accepted = ctx().channel().eventLoop()
                    .submit(() -> {
                        if (remainingCapacity() <= 0) {
                            return false;
                        }
                        if (Boolean.TRUE.equals(ctx().channel().attr(NettyConnector.HTTP2_GOAWAY).get())) {
                            // the channel was retired in the meantime (the server's GOAWAY, the
                            // idle pruning, or a full pool admission): no new stream is opened on
                            // it anymore, so this request takes another connection instead of
                            // racing the retirement and having the server refuse its stream
                            return false;
                        }
                        pending.add(handler);
                        pendingReadTimeoutMillis = readTimeoutMillis;
                        try {
                            requestHeadWrite.run();
                        } catch (final Throwable t) {
                            pending.remove(handler);
                            // the request head write failed synchronously, so there is no write
                            // future whose listener would fail the request: fail it here, or an
                            // invocation without a read timeout would hang forever
                            handler.fail(t);
                            throw t;
                        }
                        return true;
                    }).await();
            return !accepted.isSuccess() || accepted.getNow();
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private ChannelHandlerContext ctx() {
        return handlerAddedCtx;
    }

    private volatile ChannelHandlerContext handlerAddedCtx;

    @Override
    public void handlerAdded(final ChannelHandlerContext ctx) {
        handlerAddedCtx = ctx;
    }

    /**
     * Whether this connection still carries active streams (or begins that are being bound): the
     * connection pool asks this before closing a drained connection (the GOAWAY invalidation), so
     * the streams the GOAWAY still covers may finish. Must be asked on the channel's event loop for
     * an exact answer.
     *
     * @return whether an active stream or a pending begin exists.
     */
    boolean hasActiveStreams() {
        return !streams.isEmpty() || !pending.isEmpty();
    }

    /**
     * Ends a request: the binding is dropped, so a late frame of the stream is not routed anymore.
     *
     * @param handler the request's handler.
     */
    void end(final JerseyClientHandler handler) {
        ctx().channel().eventLoop().execute(() -> {
            streams.values().removeIf(binding -> binding.handler == handler);
            closeIfDrained(ctx());
        });
    }

    @Override
    public void channelRead(final ChannelHandlerContext ctx, final Object msg) throws Exception {
        if (msg instanceof HttpResponse) {
            final HttpResponse head = (HttpResponse) msg;
            final Integer streamId = head.headers().getInt(STREAM_ID_HEADER);
            final StreamBinding binding = streamId == null ? null : streams.get(streamId);
            if (binding == null || binding.failed) {
                // the stream is not bound (anymore): the head carries no flow controlled bytes,
                // so it is simply dropped
                return;
            }
            binding.handler.onResponseHead(ctx, head);
            armInactivityTimeout(binding, streamId);
            return;
        }
        if (msg instanceof Http2StreamContent) {
            final Http2StreamContent content = (Http2StreamContent) msg;
            final StreamBinding binding = streams.get(content.streamId());
            if (binding == null || binding.failed) {
                // the stream is not bound (anymore): its content is discarded, but the flow
                // controlled payload is credited nevertheless, otherwise a server that keeps
                // streaming the abandoned response could exhaust the connection window before
                // it could even send its END_STREAM, which would stall the other streams of
                // this connection too (the window of the abandoned stream settles with its close)
                final int discarded = content.content().readableBytes();
                content.release();
                consumeBytes(ctx, content.streamId(), discarded);
                return;
            }
            binding.handler.onContent(ctx, content.content());
            armInactivityTimeout(binding, content.streamId());
            if (!binding.handler.isSurfacedEarly()) {
                // the buffered delivery waits for the completed response, so the flow control bytes
                // must be granted immediately as they arrive (the caller is not reading yet)
                consumeBytes(ctx, content.streamId(), content.content().readableBytes());
            }
            return;
        }
        if (msg instanceof Http2StreamEnd) {
            final Http2StreamEnd end = (Http2StreamEnd) msg;
            final StreamBinding binding = streams.remove(end.streamId());
            if (binding != null) {
                cancelInactivityTimeout(binding);
                if (!binding.failed) {
                    binding.handler.onLastContent(ctx);
                }
            }
            closeIfDrained(ctx);
            return;
        }
        if (msg == HTTP2_SETTINGS_RECEIVED) {
            settingsReceived();
            return;
        }
        if (msg instanceof Http2StreamFailure) {
            final Http2StreamFailure failure = (Http2StreamFailure) msg;
            failStream(ctx, failure.streamId(), failure.cause());
            return;
        }
        super.channelRead(ctx, msg);
    }

    /**
     * The time window of the reset budget (thirty seconds), mirroring the frame rate limit of
     * the peer: two hundred reset frames within thirty seconds end the connection.
     */
    private static final long RST_WINDOW_NANOS = 30_000_000_000L;

    /**
     * The reset budget itself: thirty resets within the window are safely below the two hundred
     * the peer tolerates, even with the counter reset each of them draws for the data frames
     * already in flight.
     */
    private static final int RST_BUDGET = 30;

    /** The sending times of the recent resets, for the budget accounting. */
    private final java.util.ArrayDeque<Long> rstTimes = new java.util.ArrayDeque<>();

    /**
     * Abandons one stream: the caller closed its response before the end arrived. A single
     * abandonment resets the stream (RST_STREAM, CANCEL): the server drops the remaining body
     * immediately, and the stream closes at once. Sustained abandonment must not storm resets
     * though: the peer ends the connection after two hundred reset frames within thirty
     * seconds (an enhance your calm), and every reset draws a counter reset for each data
     * frame already in flight - so the budget of this connection is thirty resets per window,
     * and every abandoned stream beyond it deprioritizes instead: its remaining body drains in
     * the background through the flow control credit (bounded by the window) while the live
     * streams of the connection receive the scheduling share, and the abandoned stream ends at
     * its END_STREAM (its binding drops, its capacity is restored).
     */
    void abandonStream(final int streamId) {
        ctx().channel().eventLoop().execute(() -> {
            final Http2Stream stream = connection.stream(streamId);
            if (stream == null || stream.state() == Http2Stream.State.CLOSED) {
                // the stream ended meanwhile (its end raced the abandon of the caller): the
                // stream is already closing itself, nothing to abandon
                return;
            }
            final HttpToHttp2ConnectionHandler connectionHandler =
                    (HttpToHttp2ConnectionHandler) ctx().pipeline().get(HttpToHttp2ConnectionHandler.class);
            final long now = System.nanoTime();
            while (!rstTimes.isEmpty() && now - rstTimes.peekFirst() > RST_WINDOW_NANOS) {
                rstTimes.pollFirst();
            }
            try {
                if (rstTimes.size() < RST_BUDGET) {
                    // the budget still allows a reset: the server drops the remaining body now
                    rstTimes.addLast(now);
                    final StreamBinding binding = streams.remove(streamId);
                    if (binding != null) {
                        cancelInactivityTimeout(binding);
                        if (!binding.failed) {
                            binding.failed = true;
                            binding.handler.fail(new java.io.IOException("The response was abandoned before its end"));
                        }
                    }
                    connectionHandler.encoder().writeRstStream(ctx(), streamId,
                            io.netty.handler.codec.http2.Http2Error.CANCEL.code(), ctx().channel().newPromise());
                    ctx().channel().flush();
                    closeIfDrained(ctx());
                } else {
                    // the budget is spent: the abandoned stream drains deprioritized instead,
                    // slower than a reset but without the reset storm that would kill the
                    // connection - the live streams keep their scheduling share
                    connectionHandler.encoder().writePriority(ctx(), streamId, 0, (short) 1, false,
                            ctx().channel().newPromise());
                    ctx().channel().flush();
                }
            } catch (final RuntimeException e) {
                // the stream may have closed in the meantime: its window settles with its close
            }
        });
    }

    /**
     * Fails one stream (RST_STREAM, or the GOAWAY invalidation): the request completes
     * exceptionally instead of waiting for the read timeout.
     */
    private void failStream(final ChannelHandlerContext ctx, final int streamId, final Throwable cause) {
        final StreamBinding binding = streams.remove(streamId);
        if (binding != null) {
            cancelInactivityTimeout(binding);
            if (!binding.failed) {
                binding.failed = true;
                binding.handler.fail(cause);
            }
            closeIfDrained(ctx);
        } else {
            // the stream is not bound (anymore): its remaining flow controlled bytes are irrelevant
            // for a closed stream (the window is settled on the stream close)
        }
    }

    @Override
    public void userEventTriggered(final ChannelHandlerContext ctx, final Object evt) throws Exception {
        if (evt instanceof io.netty.handler.timeout.IdleStateEvent) {
            // the whole connection is inactive: every in-flight stream is closed (failing the
            // requests), as the connection-level read timeout is a property of the connection
            ctx.close();
            return;
        }
        super.userEventTriggered(ctx, evt);
    }

    @Override
    public void channelInactive(final ChannelHandlerContext ctx) throws Exception {
        // the connection is gone: every in-flight request fails
        failAll(new java.io.IOException("Stream closed"));
        super.channelInactive(ctx);
    }

    @Override
    public void exceptionCaught(final ChannelHandlerContext ctx, final Throwable cause) throws Exception {
        // a connection level error fails every in-flight request
        failAll(cause);
        super.exceptionCaught(ctx, cause);
    }

    private void failAll(final Throwable cause) {
        for (final StreamBinding binding : new HashMap<>(streams).values()) {
            cancelInactivityTimeout(binding);
            if (!binding.failed) {
                binding.failed = true;
                binding.handler.fail(cause);
            }
        }
        streams.clear();
        closeIfDrained(ctx());
    }

    /**
     * (Re-)arms the inactivity timer of one stream: when no frame of this stream arrives within the
     * read timeout of its request, only this stream fails (its request), not the whole connection
     * (the other streams are unaffected). This is the multiplexed counterpart of the connection
     * level idle timeout of the HTTP/1.1 pipeline: every routed frame of the stream resets its
     * timer, so a stalled stream times out on its own even while the sibling streams are busy.
     * <p>
     * The server is not notified of the timeout (no RST_STREAM is sent), so it may keep streaming
     * the abandoned response: the router discards its frames until the stream closes on its own,
     * and the flow control window of the connection settles with the stream's close.
     *
     * @param binding the state of the stream.
     * @param streamId the id of the stream.
     */
    private void armInactivityTimeout(final StreamBinding binding, final int streamId) {
        if (binding.readTimeoutMillis <= 0) {
            return;
        }
        cancelInactivityTimeout(binding);
        binding.inactivityTimeout = ctx().channel().eventLoop().schedule(() -> {
            failStream(ctx(), streamId, io.netty.handler.timeout.ReadTimeoutException.INSTANCE);
        }, binding.readTimeoutMillis, TimeUnit.MILLISECONDS);
    }

    /**
     * Cancels the inactivity timer of a stream (its response is done or failed).
     *
     * @param binding the state of the stream.
     */
    private void cancelInactivityTimeout(final StreamBinding binding) {
        if (binding.inactivityTimeout != null) {
            binding.inactivityTimeout.cancel(false);
            binding.inactivityTimeout = null;
        }
    }

    /**
     * Closes the channel of a drained connection (the server sent GOAWAY) once its last active
     * stream is done: the server will not accept any new stream on it anymore, so the channel is
     * closed now instead of idling unretired.
     */
    private void closeIfDrained(final ChannelHandlerContext ctx) {
        if (streams.isEmpty() && pending.isEmpty()
                && Boolean.TRUE.equals(ctx.channel().attr(NettyConnector.HTTP2_GOAWAY).get())) {
            ctx.close();
        }
    }

    private void consumeBytes(final ChannelHandlerContext ctx, final int streamId, final int bytes) {
        final Http2Stream stream = connection.stream(streamId);
        if (stream == null) {
            return;
        }
        try {
            connection.local().flowController().consumeBytes(stream, bytes);
            ctx.channel().flush();
        } catch (final Http2Exception | RuntimeException e) {
            // the stream may be closed already: the window of a closed stream is settled on its close
        }
    }
}
