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

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http2.Http2Connection;
import io.netty.handler.codec.http2.Http2Error;
import io.netty.handler.codec.http2.Http2EventAdapter;
import io.netty.handler.codec.http2.Http2Exception;
import io.netty.handler.codec.http2.Http2Headers;
import io.netty.handler.codec.http2.Http2Stream;
import io.netty.handler.codec.http2.HttpConversionUtil;

import static io.netty.handler.codec.http2.Http2Error.ENHANCE_YOUR_CALM;
import static io.netty.handler.codec.http2.Http2Error.PROTOCOL_ERROR;
import static io.netty.handler.codec.http2.Http2Exception.connectionError;
import static io.netty.handler.codec.http2.Http2Exception.streamError;

/**
 * Translates the inbound HTTP/2 frames into the HTTP objects incrementally: the response head is
 * fired as soon as the HEADERS frame arrived, and every DATA frame is fired as an own content chunk
 * while it arrives, so the request handler can publish the response body into the entity stream
 * while the stream is still open (server-sent events, incremental downloads). This is unlike
 * {@code InboundHttp2ToHttpAdapter}, which buffers the whole response until END_STREAM and hence
 * never hands an open stream to the caller.
 * <p>
 * The content limit is enforced by a running per-stream counter, so it does not require the
 * aggregation of the whole body either: exceeding the limit fails the stream (and the Jersey
 * request, through the error forwarding of the {@code NettyConnector}).
 * <p>
 * The delivery of the response body is paced by its consumption: when the caller reads the entity
 * stream while the stream is delivered (the response is surfaced early, see {@code JerseyClientHandler}),
 * the flow control window updates are deferred until the reader consumed the bytes (the listener
 * consumes the padding immediately, and the data bytes as the reader reports the consumption), so
 * the response body cannot accumulate in the client memory beyond the flow control window, no
 * matter how large the response is or how slowly the caller reads.
 * <p>
 * The GOAWAY receipt is recorded on the channel, so the connection pool retires the draining
 * connection instead of reusing it; the in-flight streams the GOAWAY does not cover anymore
 * (streams with an id greater than the announced last stream id) are failed immediately instead
 * of waiting for a response the server will never send.
 * <p>
 * <b>Design decision:</b> this connector runs exactly one in-flight request per HTTP/2 connection
 * (the connection pool hands a channel to a single request at a time), and this listener is
 * connection-scoped for that reason: the translated frames are not routed by the stream id, so
 * concurrent streams on one connection are not supported (server push is rejected for the same
 * reason, see {@code NettyConnector.createHttp2ConnectionHandler}). The single-in-flight design
 * lets the error forwarding deliver every stream error to the one currently installed request
 * handler; supporting true multiplexing would require stream-id-based routing instead.
 */
final class IncrementalHttp2FrameListener extends Http2EventAdapter {

    /** Per-stream translation state, hold on the {@link Http2Stream} as a property. */
    private static final class StreamState {
        private boolean ended;
        private long receivedBytes;
    }

    private final Http2Connection connection;
    private final Http2Connection.PropertyKey streamStateKey;
    private final int maxContentLength;

    IncrementalHttp2FrameListener(final Http2Connection connection, final int maxContentLength) {
        this.connection = connection;
        this.streamStateKey = connection.newKey();
        this.maxContentLength = maxContentLength;
        // the per-stream state is created when the stream is added (i.e. when the request is
        // written), not when the first response frame arrives, so the streams with an in-flight
        // request but no response head yet are tracked too (e.g. for the GOAWAY invalidation)
        connection.addListener(this);
    }

    @Override
    public void onStreamAdded(final Http2Stream stream) {
        stream.setProperty(streamStateKey, new StreamState());
    }

    @Override
    public void onHeadersRead(final ChannelHandlerContext ctx, final int streamId, final Http2Headers headers,
            final int padding, final boolean endOfStream) throws Http2Exception {
        translateHeaders(ctx, streamId, headers, endOfStream);
    }

    @Override
    public void onHeadersRead(final ChannelHandlerContext ctx, final int streamId, final Http2Headers headers,
            final int streamDependency, final short weight, final boolean exclusive, final int padding,
            final boolean endOfStream) throws Http2Exception {
        translateHeaders(ctx, streamId, headers, endOfStream);
    }

    private void translateHeaders(final ChannelHandlerContext ctx, final int streamId, final Http2Headers headers,
            final boolean endOfStream) throws Http2Exception {
        final Http2Stream stream = connection.stream(streamId);
        if (stream == null) {
            // the stream is already closed (e.g. after RST_STREAM): nothing to deliver anymore
            return;
        }
        StreamState state = stream.getProperty(streamStateKey);
        if (state == null) {
            state = new StreamState();
            stream.setProperty(streamStateKey, state);
        }
        // the stream is tracked since it was added (the request was written): it carries an
        // in-flight request even before the first response frame arrives
        if (headers.contains(io.netty.handler.codec.http2.Http2Headers.PseudoHeaderName.STATUS.value())) {
            // every HEADERS frame carrying a :status is a response head: the informational responses
            // (e.g. 103 Early Hints) precede the final response on the same stream, so each of them is
            // fired, and the request handler decides which one to skip and which one to deliver.
            // The trailing headers carry no :status and are ignored, as the Jersey response model
            // has no trailers.
            final HttpResponse response = HttpConversionUtil.toHttpResponse(streamId, headers, true);
            ctx.fireChannelRead(response);
        }
        if (endOfStream && !state.ended) {
            state.ended = true;
            ctx.fireChannelRead(new Http2MultiplexHandler.Http2StreamEnd(streamId));
        }
    }

    @Override
    public int onDataRead(final ChannelHandlerContext ctx, final int streamId, final ByteBuf data,
            final int padding, final boolean endOfStream) throws Http2Exception {
        final Http2Stream stream = connection.stream(streamId);
        final StreamState state = stream == null ? null : stream.getProperty(streamStateKey);
        if (state == null) {
            throw connectionError(PROTOCOL_ERROR, "Data Frame received for unknown stream id %d", streamId);
        }
        if (data.isReadable()) {
            if (state.receivedBytes + data.readableBytes() > maxContentLength) {
                throw streamError(streamId, ENHANCE_YOUR_CALM,
                        "Content length exceeded max of %d for stream id %d", maxContentLength, streamId);
            }
            state.receivedBytes += data.readableBytes();
            // fire every DATA frame as an own content chunk while it arrives, routed to the stream
            ctx.fireChannelRead(new Http2MultiplexHandler.Http2StreamContent(streamId, data.retainedDuplicate()));
        }
        if (endOfStream && !state.ended) {
            state.ended = true;
            ctx.fireChannelRead(new Http2MultiplexHandler.Http2StreamEnd(streamId));
        }
        // the flow control: the data bytes are consumed by the multiplexing router of the stream
        // (immediately for the buffered delivery, or by the reader for the early surfacing), so
        // they are not consumed here; the padding is consumed right away, as it is not delivered
        return padding;
    }

    @Override
    public void onRstStreamRead(final ChannelHandlerContext ctx, final int streamId, final long errorCode)
            throws Http2Exception {
        final Http2Stream stream = connection.stream(streamId);
        final StreamState state = stream == null ? null : stream.getProperty(streamStateKey);
        if (state != null && !state.ended) {
            state.ended = true;
            // the server reset the open stream: the request has to fail instead of waiting for the
            // read timeout; the failure is routed to the request of this stream
            ctx.fireChannelRead(new Http2MultiplexHandler.Http2StreamFailure(streamId,
                    streamError(streamId, Http2Error.STREAM_CLOSED,
                            "The server reset the stream %d (%s)", streamId, errorCode)));
        }
    }

    @Override
    public void onSettingsRead(final ChannelHandlerContext ctx, final io.netty.handler.codec.http2.Http2Settings settings)
            throws Http2Exception {
        // the server announced its settings, among them the concurrent stream capacity: the
        // multiplexing router opens the connection for further streams now
        ctx.fireChannelRead(Http2MultiplexHandler.HTTP2_SETTINGS_RECEIVED);
    }

    @Override
    public void onGoAwayRead(final ChannelHandlerContext ctx, final int lastStreamId, final long errorCode,
            final ByteBuf debugData) throws Http2Exception {
        // the server announced it will not accept new streams on this connection anymore: mark the
        // channel, so the connection pool retires the draining connection instead of reusing it
        ctx.channel().attr(NettyConnector.HTTP2_GOAWAY).set(Boolean.TRUE);
        final boolean[] inFlight = {false};
        connection.forEachActiveStream(stream -> {
            final StreamState state = stream.getProperty(streamStateKey);
            if (state == null || state.ended) {
                return true;
            }
            // the state exists since the request was written, so this covers the streams whose
            // response did not even start yet, too
            if (stream.id() > lastStreamId) {
                // the GOAWAY does not cover this stream anymore: the server will never respond
                // to it, so the request has to fail now instead of waiting for the read timeout;
                // the failure is routed to the request of this stream
                state.ended = true;
                ctx.fireChannelRead(new Http2MultiplexHandler.Http2StreamFailure(stream.id(),
                        streamError(stream.id(), Http2Error.STREAM_CLOSED,
                                "The server sent GOAWAY: the stream %d will not be processed anymore"
                                        + " (lastStreamId=%d, errorCode=%d)", stream.id(), lastStreamId, errorCode)));
            } else {
                // the stream the GOAWAY still covers may complete normally
                inFlight[0] = true;
            }
            return true;
        });
        if (!inFlight[0]) {
            // no stream is pending that the GOAWAY would let finish: the connection is draining
            // with nothing left to wait for, so retire it right away instead of letting it idle
            // in the pool until the next checkout or the idle prune
            ctx.close();
        }
    }
}
