/*
 * Copyright (c) 2026 Contributors to the Eclipse Foundation.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License v 2.0, which is available at
 * http://www.eclipse.org/legal/epl-2.0.
 *
 * This Source Code may also be made available under the following Secondary
 * Licenses when the conditions for such availability set forth in the
 * Eclipse Public License v 2.0 are satisfied: GNU General Public License,
 * version 2 with the GNU Classpath Exception, which is available at
 * https://www.gnu.org/software/classpath/license.html.
 *
 * SPDX-License-Identifier: EPL-2.0 OR GPL-2.0 WITH Classpath-exception-2.0
 */

package org.glassfish.jersey.netty.connector;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import jakarta.ws.rs.ProcessingException;
import jakarta.ws.rs.client.Client;
import jakarta.ws.rs.client.ClientBuilder;
import jakarta.ws.rs.client.Entity;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

import org.glassfish.jersey.client.ClientConfig;
import org.glassfish.jersey.client.ClientProperties;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http2.DefaultHttp2DataFrame;
import io.netty.handler.codec.http2.DefaultHttp2Headers;
import io.netty.handler.codec.http2.DefaultHttp2HeadersFrame;
import io.netty.handler.codec.http2.Http2FrameCodecBuilder;
import io.netty.handler.codec.http2.Http2ConnectionHandler;
import io.netty.handler.codec.http2.Http2Headers;
import io.netty.handler.codec.http2.Http2HeadersFrame;
import io.netty.handler.codec.http2.Http2MultiplexHandler;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;


/**
 * Tests the HTTP/2 (the cleartext HTTP/2 prior knowledge, i.e. h2c) support of the Netty connector.
 */
public class Http2Test {

    private static final String GET_RESPONSE = "Hello World!";
    private static final String POST_RESPONSE = "Posted!";
    private static final String SLOW_RESPONSE = "0123456789";

    private Channel serverChannel;
    private NioEventLoopGroup serverGroup;
    private int port;
    private final AtomicInteger acceptedConnections = new AtomicInteger();

    @BeforeEach
    public void startServer() throws Exception {
        serverGroup = new NioEventLoopGroup(1);
        ServerBootstrap b = new ServerBootstrap();
        b.group(serverGroup)
         .channel(NioServerSocketChannel.class)
         .childHandler(new ChannelInitializer<SocketChannel>() {
             @Override
             protected void initChannel(SocketChannel ch) {
                 acceptedConnections.incrementAndGet();
                 ch.attr(SERVER_PORT).set(port);
                 ch.pipeline().addLast(
                         Http2FrameCodecBuilder.forServer().build(),
                         new Http2MultiplexHandler(new Http2ServerStreamHandler()));
             }
         });
        serverChannel = b.bind(0).sync().channel();
        port = ((InetSocketAddress) serverChannel.localAddress()).getPort();
    }

    @AfterEach
    public void stopServer() {
        if (serverChannel != null) {
            serverChannel.close();
        }
        serverGroup.shutdownGracefully(0, 5, TimeUnit.SECONDS);
    }

    /** The server port, so the stream handler can compose absolute redirect locations. */
    private static final io.netty.util.AttributeKey<Integer> SERVER_PORT =
            io.netty.util.AttributeKey.valueOf("serverPort");

    /** Remembers the request headers of the HTTP/2 stream (the stream handler is shared). */
    private static final io.netty.util.AttributeKey<Http2Headers> STREAM_REQUEST_HEADERS =
            io.netty.util.AttributeKey.valueOf("streamRequestHeaders");
    /** Collects the request payload of the HTTP/2 stream until END_STREAM. */
    private static final io.netty.util.AttributeKey<StringBuilder> STREAM_REQUEST_BODY =
            io.netty.util.AttributeKey.valueOf("streamRequestBody");

    /**
     * A minimal HTTP/2 server stream handler: echoes the request method and the collected request payload
     * in the response.
     */
    @io.netty.channel.ChannelHandler.Sharable
    private static final class Http2ServerStreamHandler extends SimpleChannelInboundHandler<Object> {

        @Override
        protected void channelRead0(final ChannelHandlerContext ctx, final Object msg) {
            if (msg instanceof Http2HeadersFrame) {
                final Http2HeadersFrame headersFrame = (Http2HeadersFrame) msg;
                ctx.channel().attr(STREAM_REQUEST_HEADERS).set(headersFrame.headers());
                if (headersFrame.isEndStream()) {
                    // a request without an entity: respond immediately
                    respond(ctx, "");
                }
                return;
            }
            if (msg instanceof io.netty.handler.codec.http2.Http2DataFrame) {
                // collect the request payload across the DATA frames until END_STREAM
                final io.netty.handler.codec.http2.Http2DataFrame dataFrame =
                        (io.netty.handler.codec.http2.Http2DataFrame) msg;
                StringBuilder body = ctx.channel().attr(STREAM_REQUEST_BODY).get();
                if (body == null) {
                    body = new StringBuilder();
                    ctx.channel().attr(STREAM_REQUEST_BODY).set(body);
                }
                body.append(dataFrame.content().toString(StandardCharsets.UTF_8));
                if (dataFrame.isEndStream()) {
                    respond(ctx, body.toString());
                }
            }
        }

        private void respond(final ChannelHandlerContext ctx, final String requestBody) {
            final Http2Headers headers = ctx.channel().attr(STREAM_REQUEST_HEADERS).get();
            final boolean isPost = "POST".contentEquals(headers.method());
            final boolean isSlow = String.valueOf(headers.path()).contains("/slow");
            final boolean isInformational = String.valueOf(headers.path()).contains("/informational");
            final boolean isSmall = String.valueOf(headers.path()).contains("/small");
            final boolean isGoAway = String.valueOf(headers.path()).contains("/goaway");
            final boolean isGoAwayDooms = String.valueOf(headers.path()).contains("/goaway-dooms");
            final boolean isRedirect = String.valueOf(headers.path()).contains("/redirect");
            final boolean isLarge = String.valueOf(headers.path()).contains("/large");
            final boolean isSse = String.valueOf(headers.path()).contains("/sse");
            final boolean isQueryEcho = String.valueOf(headers.path()).contains("/echo-query");

            if (isInformational) {
                // the final response is preceded by an informational (103 Early Hints) response
                final Http2Headers earlyHints = new DefaultHttp2Headers()
                        .status("103")
                        .set("x-early-hints", "yes");
                ctx.write(new DefaultHttp2HeadersFrame(earlyHints, false));
                ctx.flush();
            }

            if (isGoAwayDooms) {
                // announce the GOAWAY with a last stream id that does not cover the in-flight
                // stream (3), and never respond: the client has to fail the request because of
                // the GOAWAY instead of waiting for the read timeout
                final Channel connection = ctx.channel().parent();
                final Http2ConnectionHandler codec = connection.pipeline().get(Http2ConnectionHandler.class);
                final ChannelHandlerContext codecCtx = connection.pipeline().context(codec);
                codec.encoder().writeGoAway(codecCtx, 1, 0,
                        Unpooled.EMPTY_BUFFER, connection.newPromise());
                codecCtx.flush();
                return;
            }

            if (isGoAway) {
                // announce the GOAWAY on the parent connection (not on the child stream): the
                // last stream id 3 lets the current stream finish, but no new stream may be opened,
                // while the TCP connection stays open (draining)
                final Channel connection = ctx.channel().parent();
                final Http2ConnectionHandler codec = connection.pipeline().get(Http2ConnectionHandler.class);
                final ChannelHandlerContext codecCtx = connection.pipeline().context(codec);
                codec.encoder().writeGoAway(codecCtx, 3, 0,
                        Unpooled.EMPTY_BUFFER, connection.newPromise());
                codecCtx.flush();
            }

            if (isRedirect) {
                // the final response is a redirect to the plain resource
                final Http2Headers redirect = new DefaultHttp2Headers()
                        .status("302")
                        .set(HttpHeaderNames.LOCATION,
                                "http://localhost:"
                                + ctx.channel().parent().attr(SERVER_PORT).get() + "/helloworld");
                ctx.writeAndFlush(new DefaultHttp2HeadersFrame(redirect, true));
                return;
            }

            final Http2Headers response = new DefaultHttp2Headers()
                    .status("200")
                    .set(HttpHeaderNames.CONTENT_TYPE, MediaType.TEXT_PLAIN)
                    .set("x-http2-echo-method", String.valueOf(headers.method()));

            ctx.write(new DefaultHttp2HeadersFrame(response, false));
            if (isSlow) {
                // deliver the response body byte-by-byte, each byte in its own DATA frame, with the gaps
                // shorter than the client's read-timeout interval, but the total delivery time spanning
                // several read-timeout intervals (which the old pipeline layout would wrongly trigger on)
                final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
                final AtomicInteger remaining = new AtomicInteger(SLOW_RESPONSE.length());
                for (int i = 0; i < SLOW_RESPONSE.length(); i++) {
                    final int index = i;
                    scheduler.schedule(() -> {
                        final ByteBuf oneByte = Unpooled.wrappedBuffer(
                                new byte[] {(byte) SLOW_RESPONSE.charAt(index)});
                        ctx.write(new DefaultHttp2DataFrame(oneByte,
                                remaining.decrementAndGet() == 0));
                        ctx.flush();
                    }, 500L * (i + 1), TimeUnit.MILLISECONDS);
                }
                scheduler.shutdown();
            } else if (isQueryEcho) {
                // the raw path (including the query) is echoed as the body (the response head is
                // already written above), so every request's response is uniquely attributable when
                // many streams interleave
                ctx.write(new DefaultHttp2DataFrame(Unpooled.wrappedBuffer(
                        String.valueOf(headers.path()).substring(1).getBytes(StandardCharsets.UTF_8)), true));
            } else if (isSse) {
                // a server-sent-event-like stream: the response head is already written above
                // (with the plain content type), the first chunk is delivered immediately,
                // and the stream stays open
                ctx.write(new DefaultHttp2DataFrame(Unpooled.wrappedBuffer(
                        "part1\n".getBytes(StandardCharsets.UTF_8)), false));

            } else if (isLarge) {
                // a multi-MB response, streamed in chunks: exercises the HTTP/2 flow control
                // (the initial window is much smaller than the body, so the server has to wait
                // for the WINDOW_UPDATE frames from the client while writing)
                final int total = 5 * 1024 * 1024;
                final byte[] chunk = new byte[16 * 1024];
                java.util.Arrays.fill(chunk, (byte) 'a');
                int written = 0;
                while (written < total) {
                    final int remaining = total - written;
                    final boolean end = remaining <= chunk.length;
                    final int length = Math.min(remaining, chunk.length);
                    final ByteBuf content = Unpooled.wrappedBuffer(chunk, 0, length);
                    ctx.write(new DefaultHttp2DataFrame(content, end));
                    written += length;
                }
                ctx.flush();
            } else {
                // echo the collected request payload (verifies the entity writing over the HTTP/2
                // pipeline), or answer with the fixed body otherwise
                final String body = isPost ? "echo:" + requestBody
                        : isSmall ? "ok" : GET_RESPONSE;
                final ByteBuf content = Unpooled.wrappedBuffer(body.getBytes(StandardCharsets.UTF_8));
                ctx.write(new DefaultHttp2DataFrame(content, true));
            }
            ctx.flush();
            if (isSse) {
                // the second chunk and the END_STREAM follow with a delay: the client must be able
                // to read the first chunk before END_STREAM (the incremental delivery)
                ctx.channel().eventLoop().schedule(() -> {
                    ctx.writeAndFlush(new DefaultHttp2DataFrame(Unpooled.wrappedBuffer(
                            "part2\n".getBytes(StandardCharsets.UTF_8)), true));
                }, 2_000, TimeUnit.MILLISECONDS);
            }
        }
    }

    private Client http2Client() {
        final ClientConfig config = new ClientConfig();
        config.connectorProvider(new NettyConnectorProvider());
        config.property(NettyClientProperties.ENABLE_HTTP2, Boolean.TRUE);
        return ClientBuilder.newClient(config);
    }

    @Test
    public void testGetHttp2() {
        try (Client client = http2Client()) {
            try (Response response = client.target("http://localhost:" + port + "/helloworld")
                    .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                assertEquals(200, response.getStatus());
                assertEquals(GET_RESPONSE, response.readEntity(String.class));
                assertEquals("GET", response.getHeaderString("x-http2-echo-method"));
                // the internal HTTP/2 stream routing header must not leak into the client response
                assertNull(response.getHeaderString("x-http2-stream-id"), "leaked headers: " + response.getHeaders());
            }
        }
    }

    @Test
    public void testPostHttp2() {
        try (Client client = http2Client()) {
            try (Response response = client.target("http://localhost:" + port + "/helloworld")
                    .request(MediaType.TEXT_PLAIN_TYPE).post(Entity.entity("payload", MediaType.TEXT_PLAIN_TYPE))) {
                assertEquals(200, response.getStatus());
                // the server collects the request payload until END_STREAM and echoes it back:
                // this verifies the entity writing over the HTTP/2 pipeline
                assertEquals("echo:payload", response.readEntity(String.class));
                assertEquals("POST", response.getHeaderString("x-http2-echo-method"));
            }
        }
    }

    /**
     * A large response (several MB, far above the HTTP/2 flow control window and above the frame
     * size) must be delivered completely: the DATA frames are subject to the HTTP/2 flow control,
     * so this exercises the WINDOW_UPDATE path and the aggregation up to END_STREAM.
     */
    @Test
    public void testLargeResponseFlowControl() {
        final int size = 5 * 1024 * 1024;
        final StringBuilder expected = new StringBuilder(size);
        for (int i = 0; i < size; i++) {
            expected.append('a');
        }
        try (Client client = http2Client()) {
            try (Response response = client.target("http://localhost:" + port + "/large")
                    .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                assertEquals(200, response.getStatus());
                assertEquals(expected.toString(), response.readEntity(String.class));
            }
        }
    }

    /**
     * A large request entity (several MB) must be written completely over the HTTP/2 pipeline and
     * echoed back by the server.
     */
    @Test
    public void testLargePostEntity() {
        final int size = 2 * 1024 * 1024;
        final StringBuilder payload = new StringBuilder(size);
        for (int i = 0; i < size; i++) {
            payload.append('b');
        }
        try (Client client = http2Client()) {
            try (Response response = client.target("http://localhost:" + port + "/helloworld")
                    .request(MediaType.TEXT_PLAIN_TYPE)
                    .post(Entity.entity(payload.toString(), MediaType.TEXT_PLAIN_TYPE))) {
                assertEquals(200, response.getStatus());
                final String echoed = response.readEntity(String.class);
                assertEquals("echo:" + payload, echoed);
            }
        }
    }

    /**
     * A redirect (302) over HTTP/2 must be followed to the plain resource, over the same connection.
     */
    @Test
    public void testRedirectHttp2() {
        try (Client client = http2Client()) {
            try (Response response = client.target("http://localhost:" + port + "/redirect")
                    .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                assertEquals(200, response.getStatus());
                assertEquals(GET_RESPONSE, response.readEntity(String.class));
            }
        }
    }

    /**
     * A GOAWAY received over an HTTP/2 connection that stays open (draining) must retire the pooled
     * connection: the next request has to open a new connection instead of reusing the draining one
     * (which would be rejected by the server and could hang the invocation).
     */
    @Test
    public void testServerGoAwayRetiresPooledConnection() {
        try (Client client = http2Client()) {
            // the first request succeeds; the server sends GOAWAY on the connection before the
            // response, so the GOAWAY is surely received before the request completes
            try (Response response = client.target("http://localhost:" + port + "/goaway")
                    .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                assertEquals(200, response.getStatus());
                assertEquals(GET_RESPONSE, response.readEntity(String.class));
            }
            // the TCP connection is still open, but draining: the connector must not reuse it
            try (Response response = client.target("http://localhost:" + port + "/helloworld")
                    .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                assertEquals(200, response.getStatus());
                assertEquals(GET_RESPONSE, response.readEntity(String.class));
            }
        }
        // the draining connection was retired, so a new connection was accepted for the next request
        assertEquals(2, acceptedConnections.get());
    }

    /**
     * A GOAWAY whose last stream id does not cover the in-flight stream means the server will
     * never respond to it: the request has to fail immediately because of the GOAWAY, instead of
     * waiting for the read timeout.
     */
    @Test
    public void testGoAwayDoomingInFlightStreamFailsRequest() {
        final ClientConfig config = new ClientConfig();
        config.connectorProvider(new NettyConnectorProvider());
        config.property(NettyClientProperties.ENABLE_HTTP2, Boolean.TRUE);
        // a bounded read timeout, so a regression (waiting for the response) fails fast instead of hanging
        config.property(org.glassfish.jersey.client.ClientProperties.READ_TIMEOUT, 5_000);
        try (Client client = ClientBuilder.newClient(config)) {
            final ProcessingException e = assertThrows(ProcessingException.class, () -> {
                client.target("http://localhost:" + port + "/goaway-dooms")
                        .request(MediaType.TEXT_PLAIN_TYPE).get(String.class);
            });
            assertTrue(e.getMessage() != null && e.getMessage().contains("GOAWAY"),
                    "the request must fail because of the GOAWAY, but failed with: " + e.getMessage());
        }
    }

    /**
     * A stream-scoped failure (e.g. the content limit exceeded) must fail exactly its own request:
     * the other concurrent streams of the multiplexed connection are not affected by it.
     */
    @Test
    public void testStreamFailureDoesNotFailOtherStreams() throws Exception {
        final ClientConfig config = new ClientConfig();
        config.connectorProvider(new NettyConnectorProvider());
        config.property(NettyClientProperties.ENABLE_HTTP2, Boolean.TRUE);
        config.property(NettyClientProperties.MAX_HTTP2_CONTENT_LENGTH, 8);
        try (Client client = ClientBuilder.newClient(config)) {
            // the warmup settles the server's settings, so the concurrent requests share the connection
            try (Response warmup = client.target("http://localhost:" + port + "/small")
                    .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                assertEquals(200, warmup.getStatus());
            }
            final java.util.concurrent.CompletableFuture<Void> oversized = java.util.concurrent.CompletableFuture
                    .runAsync(() -> {
                        // the response body is fully consumed here (the failure of the early surfaced
                        // delivery is reported while the entity is read, not by the invocation), so
                        // the exceeded content limit actually surfaces
                        try (Response response = client.target("http://localhost:" + port + "/helloworld")
                                .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                            response.readEntity(String.class);
                        }
                    });
            // the concurrently multiplexed small request must complete normally, despite the
            // other stream of the same connection failing
            try (Response ok = client.target("http://localhost:" + port + "/small")
                    .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                assertEquals(200, ok.getStatus());
                assertEquals("ok", ok.readEntity(String.class));
            }
            // the oversized request failed with its own stream's error
            try {
                oversized.get(30, TimeUnit.SECONDS);
                org.junit.jupiter.api.Assertions
                        .fail("The oversized request must fail with its stream's content limit error.");
            } catch (final java.util.concurrent.ExecutionException expected) {
                // the expected ProcessingException of the exceeded content limit, caused by the
                // stream error (not by any other failure of the delivery)
                final Throwable cause = expected.getCause();
                org.junit.jupiter.api.Assertions.assertTrue(
                        cause instanceof jakarta.ws.rs.ProcessingException
                                && cause.getCause() instanceof java.io.IOException
                                && String.valueOf(cause.getCause()).contains("Content length exceeded"),
                        "The oversized request must fail with the content limit, not with: " + cause);
            }
        }
        // all the requests were multiplexed over the one shared connection
        assertEquals(1, acceptedConnections.get());
    }

    /**
     * Closing a partially read HTTP/2 response must credit its unread bytes to the flow control:
     * the connection window of the shared multiplexed connection has to recover even when a
     * response is abandoned mid-body. Otherwise the abandoned stream holds the window until its
     * close, but its close requires the END_STREAM that the server can no longer send with the
     * exhausted window — so the other streams of the connection would stall behind it forever.
     */
    @Test
    public void testClosedResponseCreditsFlowControlWindow() throws Exception {
        final ClientConfig config = new ClientConfig();
        config.connectorProvider(new NettyConnectorProvider());
        config.property(NettyClientProperties.ENABLE_HTTP2, Boolean.TRUE);
        try (Client client = ClientBuilder.newClient(config)) {
            // the warmup settles the server's settings, so the requests share the connection
            try (Response warmup = client.target("http://localhost:" + port + "/small")
                    .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                assertEquals(200, warmup.getStatus());
            }
            // a large response (5 MB, far beyond the 64 KB connection window) is abandoned
            // mid-body: only a few bytes are read, then the response is closed — its unread
            // buffered bytes and every chunk that arrives after the close must be credited to
            // the flow control, or the server's window would never recover
            try (Response large = client.target("http://localhost:" + port + "/large")
                    .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                final java.io.InputStream entity = large.readEntity(java.io.InputStream.class);
                for (int i = 0; i < 3; i++) {
                    entity.read();
                }
            } // the response close abandons the 5 MB body: the credit has to happen here
            // the small request on the same shared connection must complete: with the credit it
            // is served right away, without it the abandoned stream would hold the exhausted
            // connection window and this request would stall behind it
            final java.util.concurrent.CompletableFuture<Response> small =
                    java.util.concurrent.CompletableFuture.supplyAsync(() -> client
                            .target("http://localhost:" + port + "/small")
                            .request(MediaType.TEXT_PLAIN_TYPE).get());
            try (Response ok = small.get(30, TimeUnit.SECONDS)) {
                assertEquals(200, ok.getStatus());
                assertEquals("ok", ok.readEntity(String.class));
            }
            // all the requests were multiplexed over the one shared connection
            assertEquals(1, acceptedConnections.get());
        }
    }

    /**
     * The race of the abandon with the end of the stream: a small response is opened and closed
     * without reading its body, so the stream's END_STREAM is on its way (or in the very
     * buffer) while the close cancels the stream. The reset of a closed stream would be a
     * protocol error that kills the whole connection - the cancel has to yield to the end
     * (or be safely swallowed), and the connection has to carry all the follow up requests.
     */
    @Test
    public void testAbandonedStreamRacingItsEndDoesNotKillTheConnection() throws Exception {
        try (Client client = http2Client()) {
            // the warmup settles the server's settings, so the requests share the connection
            try (Response warmup = client.target("http://localhost:" + port + "/small")
                    .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                assertEquals(200, warmup.getStatus());
            }
            // the abandon racing the end: twenty times a small body is opened and closed
            // right away, so the cancel of the stream meets the END_STREAM that is on its
            // way - both sides of the race are hit over the repetitions
            for (int i = 0; i < 20; i++) {
                try (Response small = client.target("http://localhost:" + port + "/small")
                        .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                    small.readEntity(java.io.InputStream.class).close();
                }
            }
            // the follow up request proves the connection survived every racing abandon: a
            // reset of a closed stream would have killed it, and the client would have opened
            // a second one
            try (Response ok = client.target("http://localhost:" + port + "/small")
                    .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                assertEquals(200, ok.getStatus());
                assertEquals("ok", ok.readEntity(String.class));
            }
            assertEquals(1, acceptedConnections.get());
        }
    }

    /**
     * The HTTP/2 multiplexing: many concurrent requests share one connection as concurrent streams
     * (instead of one connection per request), and every response is routed to its own request
     * (the unique query echo proves no response is delivered to the wrong request).
     */
    @Test
    public void testConcurrentRequestsMultiplexOneConnection() throws Exception {
        try (Client client = http2Client()) {
            // the warmup settles the server's settings (the stream capacity), so the concurrent
            // requests below all find the one shared connection
            try (Response warmup = client.target("http://localhost:" + port + "/echo-query?warmup=1")
                    .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                assertEquals(200, warmup.getStatus());
            }
            final int count = 50;
            final java.util.List<java.util.concurrent.CompletableFuture<Void>> futures = new java.util.ArrayList<>();
            for (int i = 0; i < count; i++) {
                final int index = i;
                futures.add(java.util.concurrent.CompletableFuture.runAsync(() -> {
                    try (Response response = client
                            .target("http://localhost:" + port + "/echo-query?i=" + index)
                            .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                        assertEquals(200, response.getStatus());
                        // the response of THIS request must carry THIS request's query
                        assertEquals("echo-query?i=" + index, response.readEntity(String.class));
                    }
                }));
            }
            for (final java.util.concurrent.CompletableFuture<Void> future : futures) {
                future.get(30, TimeUnit.SECONDS);
            }
        }
        // all the concurrent requests were multiplexed over the one shared connection
        assertEquals(1, acceptedConnections.get());
    }

    /**
     * The delivery of the HTTP/2 response body is paced by its consumption: the window updates are
     * granted only as the reader consumes the bytes, so even a slow reader (incremental download
     * with pauses) must receive the whole response, chunk by chunk, over the flow control window.
     */
    @Test
    public void testFlowControlPacesDeliveryToReaderSpeed() throws Exception {
        try (Client client = http2Client()) {
            try (Response response = client.target("http://localhost:" + port + "/large")
                    .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                assertEquals(200, response.getStatus());
                long read = 0;
                try (java.io.InputStream in = response.readEntity(java.io.InputStream.class)) {
                    final byte[] chunk = new byte[64 * 1024];
                    int n;
                    while ((n = in.read(chunk)) >= 0) {
                        read += n;
                        // read slower than the server could deliver: the delivery must follow
                        Thread.sleep(2);
                    }
                }
                assertEquals(5L * 1024 * 1024, read);
            }
        }
    }

    /**
     * With the early response surfacing opted out (HTTP2_EARLY_RESPONSE=false), the invocation
     * blocks until the response is fully received: the classic semantics, in which a failure of
     * the body delivery is reported by the invocation itself.
     */
    @Test
    public void testEarlyResponseOptOutWaitsForEndOfStream() {
        final ClientConfig config = new ClientConfig();
        config.connectorProvider(new NettyConnectorProvider());
        config.property(NettyClientProperties.ENABLE_HTTP2, Boolean.TRUE);
        config.property(NettyClientProperties.HTTP2_EARLY_RESPONSE, Boolean.FALSE);
        try (Client client = ClientBuilder.newClient(config)) {
            final long start = System.nanoTime();
            try (Response response = client.target("http://localhost:" + port + "/sse")
                    .request("text/event-stream").get()) {
                assertEquals(200, response.getStatus());
                // the invocation must have waited for the END_STREAM (the server delays it by 2 s)
                final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                assertTrue(elapsedMillis >= 1_900,
                        "the invocation returned before the stream ended (after " + elapsedMillis + " ms)");
                assertEquals("part1\npart2\n", response.readEntity(String.class));
            }
        }
    }

    /**
     * The HTTP/2 translation is incremental: the response head and the first data chunk must be
     * readable by the caller while the stream is still open, long before the END_STREAM arrives
     * (as with server-sent events). Buffering the whole response until END_STREAM would make the
     * first read block until the stream ends.
     */
    @Test
    public void testIncrementalResponseBeforeEndOfStream() throws Exception {
        try (Client client = http2Client()) {
            final long start = System.nanoTime();
            try (Response response = client.target("http://localhost:" + port + "/sse")
                    .request("text/event-stream").get()) {
                assertEquals(200, response.getStatus());
                try (java.io.InputStream in = response.readEntity(java.io.InputStream.class)) {
                    final byte[] firstChunk = new byte[16];
                    final int first = in.read(firstChunk);
                    final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                    // the server delays the END_STREAM by 2 seconds: the first chunk must be
                    // readable clearly before that, i.e. while the stream is still open
                    assertTrue(elapsedMillis < 1_500,
                            "the first chunk was readable only after " + elapsedMillis + " ms");
                    assertEquals("part1\n", new String(firstChunk, 0, first, StandardCharsets.UTF_8));
                    // the rest follows with the END_STREAM
                    assertEquals("part2\n", new String(in.readAllBytes(), StandardCharsets.UTF_8));
                }
            }
        }
    }

    @Test
    public void testConcurrentHttp2RequestsShareConnection() throws Exception {
        try (Client client = http2Client()) {
            final List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                final int index = i;
                futures.add(CompletableFuture.runAsync(() -> {
                    try (Response response = client.target("http://localhost:" + port + "/helloworld")
                            .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                        assertEquals(200, response.getStatus());
                        assertEquals(GET_RESPONSE, response.readEntity(String.class));
                    }
                }));
            }
            for (CompletableFuture<Void> future : futures) {
                future.get(30, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    public void testPostConnectionReuseHttp2() {
        try (Client client = http2Client()) {
            for (int i = 0; i < 3; i++) {
                try (Response response = client.target("http://localhost:" + port + "/helloworld")
                        .request(MediaType.TEXT_PLAIN_TYPE)
                        .post(Entity.entity("payload-" + i, MediaType.TEXT_PLAIN_TYPE))) {
                    assertEquals(200, response.getStatus());
                    assertEquals("echo:payload-" + i, response.readEntity(String.class));
                }
            }
        }
        // all three POSTs must be served over the same pooled connection
        assertEquals(1, acceptedConnections.get());
    }

    @Test
    public void testConnectionReuseHttp2() {
        try (Client client = http2Client()) {
            for (int i = 0; i < 3; i++) {
                try (Response response = client.target("http://localhost:" + port + "/helloworld")
                        .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                    assertEquals(200, response.getStatus());
                    assertEquals(GET_RESPONSE, response.readEntity(String.class));
                }
            }
        }
        // all three requests must be served over the same pooled connection
        assertEquals(1, acceptedConnections.get());
    }

    @Test
    public void testHttp1RequestFailsAgainstHttp2OnlyServer() {
        final ClientConfig config = new ClientConfig();
        config.connectorProvider(new NettyConnectorProvider());
        try (Client client = ClientBuilder.newClient(config)) {
            // the HTTP/2-only server rejects the plain HTTP/1.1 request; the invocation must not succeed
            assertThrows(Exception.class, () -> {
                client.target("http://localhost:" + port + "/helloworld").request().get(String.class);
            });
        }
    }

    /**
     * An informational response (e.g. 100 Continue or 103 Early Hints) preceding the final response
     * must not complete the request: the caller has to receive the final response only.
     */
    @Test
    public void testInformationalResponsePrecedesFinalResponse() {
        try (Client client = http2Client()) {
            try (Response response = client.target("http://localhost:" + port + "/informational")
                    .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                assertEquals(200, response.getStatus());
                assertEquals(GET_RESPONSE, response.readEntity(String.class));
            }
        }
    }

    /**
     * Exceeding MAX_HTTP2_CONTENT_LENGTH on a reused connection must fail the current request: the
     * connection-scoped error forwarding must reach the request handler installed for this request,
     * not the already completed completion of the first request.
     */
    @Test
    public void testContentLimitExceededOnReusedConnectionFailsRequest() {
        final ClientConfig config = new ClientConfig();
        config.connectorProvider(new NettyConnectorProvider());
        config.property(NettyClientProperties.ENABLE_HTTP2, Boolean.TRUE);
        config.property(NettyClientProperties.MAX_HTTP2_CONTENT_LENGTH, 8);
        try (Client client = ClientBuilder.newClient(config)) {
            // the first request (a body below the limit) succeeds and returns the connection to the pool
            try (Response response = client.target("http://localhost:" + port + "/small")
                    .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                assertEquals(200, response.getStatus());
                assertEquals("ok", response.readEntity(String.class));
            }
            // the second request over the reused connection exceeds the content limit and must fail
            assertThrows(ProcessingException.class, () -> {
                client.target("http://localhost:" + port + "/helloworld")
                        .request(MediaType.TEXT_PLAIN_TYPE).get(String.class);
            });
        }
    }

    /**
     * An informational response preceding the final response over the plain HTTP/1.1 must not complete
     * the request either: the content terminator of the 1xx response must be ignored too.
     */
    @Test
    public void testHttp1InformationalResponsePrecedesFinalResponse() throws InterruptedException {
        // a plain HTTP/1.1 server that sends a 103 Early Hints response before the final 200
        final NioEventLoopGroup http1Group = new NioEventLoopGroup(1);
        Channel http1Server = null;
        try {
            final ServerBootstrap http1 = new ServerBootstrap();
            http1.group(http1Group)
                 .channel(NioServerSocketChannel.class)
                 .childHandler(new ChannelInitializer<SocketChannel>() {
                     @Override
                     protected void initChannel(SocketChannel ch) {
                         ch.pipeline().addLast(new io.netty.handler.codec.http.HttpServerCodec(),
                                 new io.netty.handler.codec.http.HttpObjectAggregator(1 << 16),
                                 new SimpleChannelInboundHandler<io.netty.handler.codec.http.FullHttpRequest>() {
                                     @Override
                                     protected void channelRead0(final ChannelHandlerContext ctx,
                                             final io.netty.handler.codec.http.FullHttpRequest request) {
                                         // the informational response with its own empty terminator
                                         final io.netty.handler.codec.http.DefaultHttpResponse earlyHints =
                                                 new io.netty.handler.codec.http.DefaultHttpResponse(
                                                         io.netty.handler.codec.http.HttpVersion.HTTP_1_1,
                                                         new io.netty.handler.codec.http.HttpResponseStatus(103,
                                                                 "Early Hints"));
                                         ctx.write(earlyHints);
                                         ctx.writeAndFlush(
                                                 io.netty.handler.codec.http.LastHttpContent.EMPTY_LAST_CONTENT);
                                         // the final response
                                         final io.netty.handler.codec.http.DefaultFullHttpResponse finalResponse =
                                                 new io.netty.handler.codec.http.DefaultFullHttpResponse(
                                                         io.netty.handler.codec.http.HttpVersion.HTTP_1_1,
                                                         io.netty.handler.codec.http.HttpResponseStatus.OK,
                                                         io.netty.buffer.Unpooled.wrappedBuffer(
                                                                 GET_RESPONSE.getBytes(StandardCharsets.UTF_8)));
                                         finalResponse.headers().set(HttpHeaderNames.CONTENT_TYPE,
                                                 MediaType.TEXT_PLAIN);
                                         // a server-provided header that happens to start with the
                                         // x-http2- prefix: it must pass through on the HTTP/1.1
                                         // pipeline (the internal conversion headers only exist
                                         // on the HTTP/2 conversion pipeline)
                                         finalResponse.headers().set("x-http2-path", "/server-provided");
                                         ctx.writeAndFlush(finalResponse)
                                                 .addListener(io.netty.channel.ChannelFutureListener.CLOSE);
                                     }
                                 });
                     }
                 });
            http1Server = http1.bind(0).sync().channel();
            final int http1Port = ((InetSocketAddress) http1Server.localAddress()).getPort();

            final ClientConfig config = new ClientConfig();
            config.connectorProvider(new NettyConnectorProvider());
            try (Client client = ClientBuilder.newClient(config)) {
                try (Response response = client.target("http://localhost:" + http1Port + "/helloworld")
                        .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                    assertEquals(200, response.getStatus());
                    assertEquals(GET_RESPONSE, response.readEntity(String.class));
                    assertEquals("/server-provided", response.getHeaderString("x-http2-path"));
                }
            }
        } finally {
            if (http1Server != null) {
                http1Server.close();
            }
            http1Group.shutdownGracefully(0, 5, TimeUnit.SECONDS);
        }
    }

    /**
     * The 101 Switching Protocols response ends the HTTP exchange itself instead of preceding a final
     * response: it must be surfaced to the caller as it is, instead of being skipped as an
     * informational response (which would leave the invocation waiting until timeout).
     */
    @Test
    public void testHttp1SwitchingProtocolsSurfacesResponse() throws InterruptedException {
        // a plain HTTP/1.1 server that answers with a 101 Switching Protocols (ending the exchange)
        final NioEventLoopGroup http1Group = new NioEventLoopGroup(1);
        Channel http1Server = null;
        try {
            final ServerBootstrap http1 = new ServerBootstrap();
            http1.group(http1Group)
                 .channel(NioServerSocketChannel.class)
                 .childHandler(new ChannelInitializer<SocketChannel>() {
                     @Override
                     protected void initChannel(SocketChannel ch) {
                         ch.pipeline().addLast(new io.netty.handler.codec.http.HttpServerCodec(),
                                 new io.netty.handler.codec.http.HttpObjectAggregator(1 << 16),
                                 new SimpleChannelInboundHandler<io.netty.handler.codec.http.FullHttpRequest>() {
                                     @Override
                                     protected void channelRead0(final ChannelHandlerContext ctx,
                                             final io.netty.handler.codec.http.FullHttpRequest request) {
                                         final io.netty.handler.codec.http.DefaultHttpResponse switchingProtocols =
                                                 new io.netty.handler.codec.http.DefaultHttpResponse(
                                                         io.netty.handler.codec.http.HttpVersion.HTTP_1_1,
                                                         io.netty.handler.codec.http.HttpResponseStatus
                                                                 .SWITCHING_PROTOCOLS);
                                         switchingProtocols.headers().set("upgrade", "websocket");
                                         ctx.writeAndFlush(switchingProtocols);
                                         ctx.writeAndFlush(
                                                 io.netty.handler.codec.http.LastHttpContent.EMPTY_LAST_CONTENT);
                                     }
                                 });
                     }
                 });
            http1Server = http1.bind(0).sync().channel();
            final int http1Port = ((InetSocketAddress) http1Server.localAddress()).getPort();

            final ClientConfig config = new ClientConfig();
            config.connectorProvider(new NettyConnectorProvider());
            // a bounded read timeout, so a regression (the skipped 101) fails fast instead of hanging
            config.property(org.glassfish.jersey.client.ClientProperties.READ_TIMEOUT, 5_000);
            try (Client client = ClientBuilder.newClient(config)) {
                try (Response response = client.target("http://localhost:" + http1Port + "/helloworld")
                        .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                    assertEquals(101, response.getStatus());
                    assertEquals("websocket", response.getHeaderString("upgrade"));
                }
            }
        } finally {
            if (http1Server != null) {
                http1Server.close();
            }
            http1Group.shutdownGracefully(0, 5, TimeUnit.SECONDS);
        }
    }

    /**
     * Exceeding MAX_HTTP2_CONTENT_LENGTH must fail the request instead of leaving it waiting indefinitely.
     */
    @Test
    public void testContentLimitExceededFailsRequest() {
        final ClientConfig config = new ClientConfig();
        config.connectorProvider(new NettyConnectorProvider());
        config.property(NettyClientProperties.ENABLE_HTTP2, Boolean.TRUE);
        config.property(NettyClientProperties.MAX_HTTP2_CONTENT_LENGTH, 8);
        try (Client client = ClientBuilder.newClient(config)) {
            assertThrows(ProcessingException.class, () -> {
                client.target("http://localhost:" + port + "/helloworld")
                        .request(MediaType.TEXT_PLAIN_TYPE).get(String.class);
            });
        }
    }

    /**
     * A peer that accepts the TCP connection but never completes the TLS handshake must fail the request
     * once the read timeout elapses, instead of waiting for the connect timeout (which is unbounded when unset).
     */
    @Test
    public void testReadTimeoutDuringHttpsHandshake() throws InterruptedException {
        // a server that accepts connections but never speaks TLS
        final NioEventLoopGroup silentGroup = new NioEventLoopGroup(1);
        Channel silentServer = null;
        try {
            final ServerBootstrap silent = new ServerBootstrap();
            silent.group(silentGroup)
                  .channel(NioServerSocketChannel.class)
                  .childHandler(new ChannelInitializer<SocketChannel>() {
                      @Override
                      protected void initChannel(SocketChannel ch) {
                          // no handler: the server never replies to the TLS handshake
                      }
                  });
            silentServer = silent.bind(0).sync().channel();
            final int silentPort = ((InetSocketAddress) silentServer.localAddress()).getPort();

            final ClientConfig config = new ClientConfig();
            config.connectorProvider(new NettyConnectorProvider());
            config.property(NettyClientProperties.ENABLE_HTTP2, Boolean.TRUE);
            config.property(ClientProperties.READ_TIMEOUT, 1_500);
            try (Client client = ClientBuilder.newClient(config)) {
                final long start = System.nanoTime();
                assertThrows(ProcessingException.class, () -> {
                    client.target("https://localhost:" + silentPort + "/helloworld")
                            .request(MediaType.TEXT_PLAIN_TYPE).get(String.class);
                });
                final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                // the request must fail because of the read timeout (plus a scheduling margin), and not
                // because of the separate SSL handshake timeout, which would take much longer
                assertTrue(elapsedMillis < 5_000,
                        "The request should fail shortly after the read timeout, but took "
                                + elapsedMillis + " ms");
            }
        } finally {
            if (silentServer != null) {
                silentServer.close();
            }
            silentGroup.shutdownGracefully(0, 5, TimeUnit.SECONDS);
        }
    }

    /**
     * The read timeout is an inactivity timeout: an HTTP/2 response whose DATA frames keep arriving over
     * more than one read-timeout interval (but with no gap ever exceeding the timeout) must not time out.
     */
    @Test
    public void testReadTimeoutNotTriggeredByProgressingHttp2Response() {
        try (Client client = http2Client()) {
            client.property(ClientProperties.READ_TIMEOUT, 2_000);
            try (Response response = client.target("http://localhost:" + port + "/slow")
                    .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                assertEquals(200, response.getStatus());
                assertEquals(SLOW_RESPONSE, response.readEntity(String.class));
            }
        }
    }
}
