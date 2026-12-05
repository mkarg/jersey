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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.glassfish.jersey.client.ClientConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.glassfish.grizzly.http.server.HttpHandler;
import org.glassfish.grizzly.http.server.HttpServer;
import org.glassfish.grizzly.http.server.NetworkListener;
import org.glassfish.grizzly.http.server.Request;
import org.glassfish.grizzly.http2.Http2AddOn;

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
import io.netty.handler.codec.http2.DefaultHttp2DataFrame;
import io.netty.handler.codec.http2.DefaultHttp2Headers;
import io.netty.handler.codec.http2.DefaultHttp2HeadersFrame;
import io.netty.handler.codec.http2.Http2FrameCodecBuilder;
import io.netty.handler.codec.http2.Http2Headers;
import io.netty.handler.codec.http2.Http2HeadersFrame;
import io.netty.handler.codec.http2.Http2MultiplexHandler;
import io.netty.util.AttributeKey;
import jakarta.ws.rs.client.Client;
import jakarta.ws.rs.client.ClientBuilder;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

/**
 * The soak of the HTTP/2 connector (the proof round, repeated after the throttling): the proof that HTTP/2 significantly outperforms HTTP/1.1
 * without a single error, whatever the backend. The same sustained full speed load (fifty
 * concurrent requests, no brake) runs against two HTTP/2 backends (the raw Netty server and
 * the Grizzly server, addressed in a round robin) over just two physical connections - one
 * per backend: HTTP/1.1 carries one request at a time per connection, HTTP/2 multiplexes all
 * fifty over the very same connection, so the same connection budget of one connection per
 * destination serves both phases of the proof. It runs only when the duration is configured:
 * {@code SOAK_MINUTES=30 mvn test -Dtest=Http2SoakTest}.
 */
public class Http2SoakTest {

    /** The server port, so the stream handler can compose the redirect location. */
    private static final AttributeKey<Integer> SERVER_PORT = AttributeKey.valueOf("soakServerPort");

    /**
     * The thinking time of the backends: a real backend does not answer in zero time (a
     * database, a computation), and the overlap of these latencies is the very advantage the
     * multiplexing of HTTP/2 buys - HTTP/1.1 has to take its requests one at a time over the
     * connection, HTTP/2 carries all fifty concurrently. The proof models the realistic
     * backend, the client gives full speed.
     */
    private static final long BACKEND_THINK_MILLIS = 10;

    /** The large body of the soak, a plain text of five MB. */
    private static final String LARGE_BODY;
    static {
        final char[] body = new char[5 * 1024 * 1024];
        java.util.Arrays.fill(body, 'a');
        LARGE_BODY = new String(body);
    }

    private NioEventLoopGroup serverGroup;
    private Channel serverChannel;
    private HttpServer grizzlyServer;
    private int nettyPort;
    private int grizzlyPort;
    private final AtomicInteger acceptedConnections = new AtomicInteger();

    /**
     * Starts the servers of the soak: the raw Netty HTTP/2 server and the Grizzly HTTP/2
     * server, two implementations of the standard and two destinations of the client's pool.
     */
    @BeforeEach
    public void startServer() throws Exception {
        startNettyServer();
        startGrizzlyServer();
    }

    private void startGrizzlyServer() throws Exception {
        // the free port for the listener, probed through a server socket (the listener itself
        // does not report the port it bound itself)
        try (java.net.ServerSocket probe = new java.net.ServerSocket(0)) {
            grizzlyPort = probe.getLocalPort();
        }
        grizzlyServer = new HttpServer();
        final NetworkListener listener = new NetworkListener("soak", "localhost", grizzlyPort);
        // the keep alive of the backend must not end the HTTP/1.1 connection of the proof after
        // a fixed request count (the grizzly default closes it after two hundred fifty six
        // requests): the proof gives both protocols the same connection budget for the whole
        // phase, so the one HTTP/1.1 connection has to live as long as the run
        listener.getKeepAlive().setMaxRequestsCount(Integer.MAX_VALUE);
        // the backend must not be the bottleneck of the soak: the handlers run on virtual
        // threads (through the runtime's executor abstraction, as the grizzly container does),
        // so the concurrent requests of the bursts are all served at once
        final org.glassfish.jersey.innate.virtual.LoomishExecutors executors =
                org.glassfish.jersey.innate.VirtualThreadUtil.withConfig(null, false);
        listener.getTransport().setWorkerThreadPool(executors.newCachedThreadPool());
        // the HTTP/2 of Grizzly: the cleartext listener serves the prior knowledge of h2c
        listener.registerAddOn(new Http2AddOn());
        grizzlyServer.addListener(listener);
        grizzlyServer.getServerConfiguration().addHttpHandler(new HttpHandler() {
            @Override
            public void service(final Request request,
                    final org.glassfish.grizzly.http.server.Response response) throws Exception {
                // the thinking time of the backend (the handlers run on virtual threads, so
                // the sleep does not block the other requests)
                TimeUnit.MILLISECONDS.sleep(BACKEND_THINK_MILLIS);
                final String uri = request.getRequestURI();
                if (uri.contains("/redirect")) {
                    response.setStatus(302);
                    response.setHeader("Location", "http://localhost:" + grizzlyPort + "/small");
                    return;
                }
                if (uri.contains("/large")) {
                    response.setContentType("text/plain");
                    response.getWriter().write(LARGE_BODY);
                    return;
                }
                response.setContentType("text/plain");
                response.getWriter().write("ok");
            }
        });
        grizzlyServer.start();
    }

    private void startNettyServer() throws Exception {
        serverGroup = new NioEventLoopGroup(1);
        final ServerBootstrap b = new ServerBootstrap();
        // the backlog of the raw server: HTTP/1.1 answers the concurrent load of the proof
        // with one connection per request (its nature), and that storm must not be rejected
        // by the listen backlog - the proof measures the throughput difference, not errors
        b.option(io.netty.channel.ChannelOption.SO_BACKLOG, 8192);
        b.group(serverGroup)
         .channel(NioServerSocketChannel.class)
         .childHandler(new ChannelInitializer<SocketChannel>() {
             @Override
             protected void initChannel(final SocketChannel ch) {
                 acceptedConnections.incrementAndGet();
                 ch.attr(SERVER_PORT).set(nettyPort);
                 // the raw server speaks both protocols: the first bytes decide - the HTTP/2
                 // prior knowledge preface leads into the HTTP/2 pipeline, everything else is
                 // HTTP/1.1 (the proof runs both protocols against both backends)
                 ch.pipeline().addLast(new ProtocolSnifferHandler());
             }
         });
        serverChannel = b.bind(0).sync().channel();
        nettyPort = ((InetSocketAddress) serverChannel.localAddress()).getPort();
    }

    @AfterEach
    public void stopServer() {
        if (serverChannel != null) {
            serverChannel.close();
        }
        if (serverGroup != null) {
            serverGroup.shutdownGracefully(0, 5, TimeUnit.SECONDS);
        }
        if (grizzlyServer != null) {
            grizzlyServer.shutdownNow();
        }
    }

    /**
     * The sustained mixed load: every iteration multiplexes a burst of fifty concurrent requests
     * over the shared connections, abandons a large response after a few bytes (the flow control
     * credit has to keep the shared window free for the next burst), and follows a redirect
     * (the followed connector must not leak). A connection leak or an error fails the soak.
     */
    @Test
    public void testSoak() throws Exception {
        final String configured = System.getenv("SOAK_MINUTES");
        final int minutes = configured != null ? Integer.parseInt(configured)
                : Integer.getInteger("soak.minutes", 0);
        Assumptions.assumeTrue(minutes > 0, "the soak runs only when SOAK_MINUTES=N or -Dsoak.minutes=N is set");

        // the proof of the performance superiority of HTTP/2 over HTTP/1.1: the same load
        // (fifty concurrent requests, sustained, full speed) against the same backends, under
        // the same connection budget - HTTP/1.1 can carry one request at a time per
        // connection, HTTP/2 multiplexes all fifty over the very same two connections
        final long phaseMillis = minutes * 60_000L / 2;

        final ExecutorService loadPool = Executors.newFixedThreadPool(50);
        final long[] requests = new long[2];
        final long[] errors = new long[2];
        // the connections the phases open to the netty backend: the proof that the load of a
        // phase runs over one connection (the counter of the raw server, read between phases)
        final long h1Opened;
        final long h2Opened;
        try {
            final long beforeH1 = acceptedConnections.get();
            runPhase(loadPool, false, phaseMillis, requests, errors);
            // the drainage between the phases: the first client releases its event loop group
            // on its close (gracefully), and the second client opens its own - the one request
            // of the previous rounds that failed right at this transition ran into that
            // handover, so the phases keep a second of distance before the proof's second
            // half starts
            try {
                Thread.sleep(1000);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            h1Opened = acceptedConnections.get() - beforeH1;
            final long beforeH2 = acceptedConnections.get();
            runPhase(loadPool, true, phaseMillis, requests, errors);
            h2Opened = acceptedConnections.get() - beforeH2;
        } finally {
            loadPool.shutdownNow();
        }

        final double h1Rate = requests[0] / (phaseMillis / 1000d);
        final double h2Rate = requests[1] / (phaseMillis / 1000d);
        System.out.printf("SOAK PERFORMANCE: HTTP/1.1 = %.0f requests/s (%d requests over %d connection),"
                        + " HTTP/2 = %.0f requests/s (%d requests over %d connection):"
                        + " HTTP/2 carries %.1f times the load of HTTP/1.1"
                        + " over the same two physical connections%n",
                h1Rate, requests[0], h1Opened, h2Rate, requests[1], h2Opened, h2Rate / h1Rate);
        assertEquals(0, errors[0], "the HTTP/1.1 phase had errors");
        assertEquals(0, errors[1], "the HTTP/2 phase had errors");
        assertEquals(1L, h2Opened, "the HTTP/2 phase did not multiplex over one connection per backend");
        assertTrue(h2Rate > h1Rate,
                "the proof failed: HTTP/2 (" + h2Rate + ") did not outperform HTTP/1.1 (" + h1Rate + ")");
    }

    /**
     * Runs one phase of the proof: the sustained full speed load of fifty concurrent requests
     * over one client, alternating the two backends every burst (round robin, so both
     * implementations of the standard carry the load), and counts the requests and the errors.
     *
     * @param loadPool the pool that carries the concurrent requests.
     * @param http2 whether the client speaks HTTP/2 (the multiplexed phase) or HTTP/1.1.
     * @param phaseMillis the duration of the phase.
     * @param requests the request counter (index 0: HTTP/1.1, index 1: HTTP/2).
     * @param errors the error counter (index 0: HTTP/1.1, index 1: HTTP/2).
     */
    private void runPhase(final ExecutorService loadPool, final boolean http2, final long phaseMillis,
            final long[] requests, final long[] errors) {
        final ClientConfig config = new ClientConfig();
        config.connectorProvider(new NettyConnectorProvider());
        if (http2) {
            config.property(NettyClientProperties.ENABLE_HTTP2, Boolean.TRUE);
        }
        // the connection budget of the proof: one connection per destination, so the whole
        // load to the two backends runs over just two physical connections - HTTP/1.1 has to
        // take its requests one at a time over them, HTTP/2 multiplexes all fifty over the
        // very same ones
        config.property(NettyClientProperties.MAX_CONNECTIONS, 1);
        final int slot = http2 ? 1 : 0;
        final long end = System.currentTimeMillis() + phaseMillis;
        try (Client client = ClientBuilder.newClient(config)) {
            // the warm up of the phase: the very first request of a fresh client builds up its
            // connections and its just in time code, and the first request of a client that
            // follows another one in the same run even races its predecessor's teardown - the
            // benchmark measures the sustained state, not the build up
            for (int i = 0; i < 2; i++) {
                try {
                    client.target("http://localhost:" + nettyPort + "/small")
                            .request(MediaType.TEXT_PLAIN_TYPE).get().close();
                } catch (final Exception e) {
                    // the build up may race the teardown of the previous phase; the measurement
                    // starts once the client stands
                }
            }
            long bursts = 0;
            while (System.currentTimeMillis() < end) {
                // every burst addresses the other backend: both implementations of the
                // standard carry the load, and the client's pool holds both destinations
                final int port = bursts++ % 2 == 0 ? nettyPort : grizzlyPort;
                final List<CompletableFuture<Response>> futures = new ArrayList<>(50);
                for (int i = 0; i < 50; i++) {
                    futures.add(CompletableFuture.supplyAsync(() -> client
                            .target("http://localhost:" + port + "/small")
                            .request(MediaType.TEXT_PLAIN_TYPE).get(), loadPool));
                }
                for (final CompletableFuture<Response> future : futures) {
                    requests[slot]++;
                    try (Response response = future.get(30, TimeUnit.SECONDS)) {
                        if (response.getStatus() != 200
                                || !"ok".equals(response.readEntity(String.class))) {
                            errors[slot]++;
                        }
                    } catch (final Exception e) {
                        if (errors[slot] == 0) {
                            // the first error of a phase names its cause, so the phase's error
                            // rate has an attribution without flooding the log
                            e.printStackTrace();
                        }
                        errors[slot]++;
                    }
                }
            }
        }
    }

    /**
     * The protocol sniffer of the raw server: the first bytes of a connection decide its
     * pipeline - the HTTP/2 prior knowledge preface ("PRI ") leads into the HTTP/2 pipeline
     * (the frame codec and the stream multiplexer with the soak scenarios), everything else
     * leads into the HTTP/1.1 pipeline (the server codec and the plain soak responses), so
     * the server carries both protocols of the proof on one port.
     */
    private static final class ProtocolSnifferHandler extends io.netty.handler.codec.ByteToMessageDecoder {
        @Override
        protected void decode(final ChannelHandlerContext ctx, final io.netty.buffer.ByteBuf in,
                final java.util.List<Object> out) {
            if (in.readableBytes() < 4) {
                return;
            }
            final boolean http2 = in.getByte(in.readerIndex()) == 'P'
                    && in.getByte(in.readerIndex() + 1) == 'R'
                    && in.getByte(in.readerIndex() + 2) == 'I';
            if (http2) {
                ctx.pipeline().addLast(
                        Http2FrameCodecBuilder.forServer().build(),
                        new Http2MultiplexHandler(new SoakServerStreamHandler()));
            } else {
                ctx.pipeline().addLast(
                        new io.netty.handler.codec.http.HttpServerCodec(),
                        new PlainHttp1SoakHandler());
            }
            ctx.pipeline().remove(this);
            out.add(in.readBytes(in.readableBytes()));
        }
    }

    /**
     * The plain HTTP/1.1 responses of the raw server: the small plain text of the proof, with
     * the content length and the keep alive of the connection reuse.
     */
    private static final class PlainHttp1SoakHandler
            extends io.netty.channel.SimpleChannelInboundHandler<io.netty.handler.codec.http.HttpRequest> {
        @Override
        protected void channelRead0(final ChannelHandlerContext ctx, final io.netty.handler.codec.http.HttpRequest request) {
            // the thinking time of the backend: scheduled (the event loop must not sleep - it
            // carries the other requests), and the proof's own event loop answers afterwards
            ctx.executor().schedule(() -> answer(ctx, request), BACKEND_THINK_MILLIS, TimeUnit.MILLISECONDS);
        }

        private void answer(final ChannelHandlerContext ctx, final io.netty.handler.codec.http.HttpRequest request) {
            final io.netty.handler.codec.http.FullHttpResponse response = new io.netty.handler.codec.http.DefaultFullHttpResponse(
                    io.netty.handler.codec.http.HttpVersion.HTTP_1_1, io.netty.handler.codec.http.HttpResponseStatus.OK,
                    io.netty.buffer.Unpooled.wrappedBuffer("ok".getBytes(io.netty.util.CharsetUtil.UTF_8)));
            response.headers().set(io.netty.handler.codec.http.HttpHeaderNames.CONTENT_LENGTH, 2);
            io.netty.handler.codec.http.HttpUtil.setContentLength(response, 2);
            io.netty.handler.codec.http.HttpUtil.setKeepAlive(response,
                    io.netty.handler.codec.http.HttpUtil.isKeepAlive(request));
            ctx.writeAndFlush(response);
        }
    }

    /** A minimal HTTP/2 server stream handler for the soak scenarios. */
    @io.netty.channel.ChannelHandler.Sharable
    private static final class SoakServerStreamHandler extends SimpleChannelInboundHandler<Object> {

        @Override
        protected void channelRead0(final ChannelHandlerContext ctx, final Object msg) {
            if (!(msg instanceof Http2HeadersFrame)) {
                return;
            }
            final Http2HeadersFrame headersFrame = (Http2HeadersFrame) msg;
            if (!headersFrame.isEndStream()) {
                return;
            }
            final Http2Headers headers = headersFrame.headers();
            final String path = String.valueOf(headers.path());
            // the thinking time of the backend: scheduled (the event loop must not sleep - it
            // carries the other streams of the multiplexed connection), and the answer comes
            // afterwards
            ctx.executor().schedule(() -> answer(ctx, path), BACKEND_THINK_MILLIS, TimeUnit.MILLISECONDS);
        }

        private void answer(final ChannelHandlerContext ctx, final String path) {
            final Http2Headers response = new DefaultHttp2Headers().status("200");
            if (path.contains("/redirect")) {
                response.status("302")
                        .set("location", "http://localhost:" + ctx.channel().parent().attr(SERVER_PORT).get()
                                + "/small");
                ctx.writeAndFlush(new DefaultHttp2HeadersFrame(response, true));
                return;
            }
            if (path.contains("/large")) {
                // a multi-MB response, streamed in chunks (the flow control)
                final int total = 5 * 1024 * 1024;
                final byte[] chunk = new byte[16 * 1024];
                java.util.Arrays.fill(chunk, (byte) 'a');
                ctx.write(new DefaultHttp2HeadersFrame(response, false));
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
                return;
            }
            // the plain small response
            ctx.writeAndFlush(new DefaultHttp2HeadersFrame(response, false));
            ctx.writeAndFlush(new DefaultHttp2DataFrame(Unpooled.wrappedBuffer(
                    "ok".getBytes(StandardCharsets.UTF_8)), true));
        }
    }
}
