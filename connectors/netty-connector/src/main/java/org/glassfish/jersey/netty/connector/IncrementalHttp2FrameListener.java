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
import io.netty.handler.codec.http.LastHttpContent;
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
 * The GOAWAY receipt is recorded on the channel, so the connection pool retires the draining
 * connection instead of reusing it.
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
            ctx.fireChannelRead(LastHttpContent.EMPTY_LAST_CONTENT);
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
            // fire every DATA frame as an own content chunk while it arrives
            ctx.fireChannelRead(new io.netty.handler.codec.http.DefaultHttpContent(data.retainedDuplicate()));
        }
        if (endOfStream && !state.ended) {
            state.ended = true;
            ctx.fireChannelRead(LastHttpContent.EMPTY_LAST_CONTENT);
        }
        return data.readableBytes() + padding;
    }

    @Override
    public void onRstStreamRead(final ChannelHandlerContext ctx, final int streamId, final long errorCode)
            throws Http2Exception {
        final Http2Stream stream = connection.stream(streamId);
        final StreamState state = stream == null ? null : stream.getProperty(streamStateKey);
        if (state != null && !state.ended) {
            state.ended = true;
            // the server reset the open stream: the request has to fail instead of waiting for the
            // read timeout (the exception is received by the currently installed request handler)
            ctx.fireExceptionCaught(streamError(streamId, Http2Error.STREAM_CLOSED,
                    "The server reset the stream %d (%s)", streamId, errorCode));
        }
    }

    @Override
    public void onGoAwayRead(final ChannelHandlerContext ctx, final int lastStreamId, final long errorCode,
            final ByteBuf debugData) throws Http2Exception {
        // the server announced it will not accept new streams on this connection anymore: mark the
        // channel, so the connection pool retires the draining connection instead of reusing it
        ctx.channel().attr(NettyConnector.HTTP2_GOAWAY).set(Boolean.TRUE);
    }
}
