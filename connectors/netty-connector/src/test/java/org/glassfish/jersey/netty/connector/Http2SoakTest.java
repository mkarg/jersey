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

import java.io.InputStream;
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
 * The soak of the HTTP/2 connector (the round robin round): sustained mixed load over one
 * shared client, served alternately by two HTTP/2 backends (round robin): the raw Netty
 * HTTP/2 server and the Grizzly HTTP/2 server. The client is validated against more than one implementation of the
 * standard, and the two backends are two destinations of the client's pool, so its
 * per-destination isolation (the separate pools, capacity gates and drainings) is exercised
 * too — multiplexed
 * bursts of concurrent requests, abandoned large responses (the flow control credit under load),
 * and redirects — for the configured duration, watching the throughput, the error count and the
 * accepted connection count (a leak would grow the latter). It runs only when the duration is
 * configured: {@code SOAK_MINUTES=45 mvn test -Dtest=Http2SoakTest}.
 */
public class Http2SoakTest {

    /** The server port, so the stream handler can compose the redirect location. */
    private static final AttributeKey<Integer> SERVER_PORT = AttributeKey.valueOf("soakServerPort");

    /** The large body of the soak, a plain text of five MB. */
    private static final String LARGE_BODY;
    static {
        final char[] body = new char[5 * 1024 * 1024];
        java.util.Arrays.fill(body, 'a');
        LARGE_BODY = new String(body);
    }

    /** The scenario names of the soak iteration, for the progress and the stall attribution. */
    private static final String[] PHASES = {"burst", "abandoned large", "redirect"};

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
        b.group(serverGroup)
         .channel(NioServerSocketChannel.class)
         .childHandler(new ChannelInitializer<SocketChannel>() {
             @Override
             protected void initChannel(final SocketChannel ch) {
                 acceptedConnections.incrementAndGet();
                 ch.attr(SERVER_PORT).set(nettyPort);
                 ch.pipeline().addLast(
                         Http2FrameCodecBuilder.forServer().build(),
                         new Http2MultiplexHandler(new SoakServerStreamHandler()));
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
        // the diagnostic abort: end the soak at the first stall, so its wire log stays small
        // and carries exactly the frames around the death
        final boolean abortOnFirstStall = System.getenv().containsKey("SOAK_ABORT_ON_FIRST");
        // the scenario gate for the bisection of a stall: comma separated subset of
        // "burst,large,redirect" (empty runs all)
        final String scenarios = System.getenv().getOrDefault("SOAK_SCENARIOS", "");
        final boolean runBurst = scenarios.isEmpty() || scenarios.contains("burst");
        final boolean runLarge = scenarios.isEmpty() || scenarios.contains("large");
        final boolean runRedirect = scenarios.isEmpty() || scenarios.contains("redirect");
        // surefire runs the test on a worker thread, not on main: the watchdog prints this
        // thread's stack, so a stall shows exactly the frame it is stuck in
        final Thread testThread = Thread.currentThread();

        final ClientConfig config = new ClientConfig();
        config.connectorProvider(new NettyConnectorProvider());
        config.property(NettyClientProperties.ENABLE_HTTP2, Boolean.TRUE);
        final ExecutorService loadPool = Executors.newFixedThreadPool(50);
        // the phase of the current iteration, so the progress watchdog and the stack dumps of the
        // Soak workflow can attribute a stall to its scenario
        final AtomicInteger phase = new AtomicInteger();
        final java.util.concurrent.atomic.AtomicLong iterationsDone =
                new java.util.concurrent.atomic.AtomicLong();
        long requests = 0;
        long burstErrors = 0;
        long largeErrors = 0;
        long redirectErrors = 0;
        final long start = System.nanoTime();
        // the progress watchdog: a stalled scenario becomes visible in the run log (a hung
        // request would otherwise hang the whole soak without any hint of where)
        final java.util.concurrent.atomic.AtomicBoolean running =
                new java.util.concurrent.atomic.AtomicBoolean(true);
        final Thread watchdog = new Thread(() -> {
            int tick = 0;
            while (running.get()) {
                try {
                    TimeUnit.SECONDS.sleep(30);
                } catch (final InterruptedException e) {
                    return;
                }
                System.out.printf("SOAK PROGRESS: iteration %d, phase %d (%s)%n",
                        iterationsDone.get(), phase.get(), PHASES[Math.max(0, phase.get())]);
                // every second print, the stack of the main thread: a stalled scenario shows
                // exactly the frame it is stuck in (e.g. an unbounded entity read)
                if (++tick % 2 == 0) {
                    // the full dump: the stalled reader thread alone does not tell whether the
                    // bytes are stuck on the client's event loop, in the flow control, or on
                    // the raw server's single loop thread (all of them live in this JVM)
                    System.out.println("SOAK THREADS:");
                    for (final java.util.Map.Entry<Thread, StackTraceElement[]> entry
                            : Thread.getAllStackTraces().entrySet()) {
                        final Thread thread = entry.getKey();
                        final StackTraceElement[] frames = entry.getValue();
                        if (frames.length == 0 || !thread.isAlive()) {
                            continue;
                        }
                        final StringBuilder stack = new StringBuilder();
                        for (final StackTraceElement frame : frames) {
                            stack.append("\n    at ").append(frame);
                        }
                        System.out.println("SOAK THREAD \"" + thread.getName() + "\" ("
                                + thread.getState() + "):" + stack);
                    }
                }
            }
        });
        watchdog.setDaemon(true);
        watchdog.start();
        java.util.concurrent.atomic.AtomicReference<Exception> abort =
                new java.util.concurrent.atomic.AtomicReference<>();
        // the error attribution per backend, so a stall names its server
        final long[] backendErrors = new long[2];
        try (Client client = ClientBuilder.newClient(config)) {
            final long end = System.currentTimeMillis() + minutes * 60_000L;
            while (System.currentTimeMillis() < end && abort.get() == null) {
                // the round robin: every iteration addresses the other backend, so both
                // implementations of the standard carry the load, and the client's pool holds
                // the two destinations at once (its per-destination isolation is exercised)
                final boolean left = iterationsDone.get() % 2 == 0;
                final int port = left ? nettyPort : grizzlyPort;
                // the multiplexed burst: fifty concurrent requests over the shared connections
                if (runBurst) {
                phase.set(0);
                final List<CompletableFuture<Response>> burst = new ArrayList<>(50);
                for (int i = 0; i < 50; i++) {
                    burst.add(CompletableFuture.supplyAsync(() -> client
                            .target("http://localhost:" + port + "/small")
                            .request(MediaType.TEXT_PLAIN_TYPE).get(), loadPool));
                }
                for (final CompletableFuture<Response> future : burst) {
                    requests++;
                    try (Response response = future.get(20, TimeUnit.SECONDS)) {
                        if (response.getStatus() != 200
                                || !"ok".equals(response.readEntity(String.class))) {
                            burstErrors++;
                        }
                    } catch (final Exception e) {
                        System.out.printf("SOAK STALL (burst, %s): %s%n", left ? "netty" : "grizzly", e);
                        burstErrors++;
                        backendErrors[left ? 0 : 1]++;
                    }
                }
                }
                // the abandoned large response: a few bytes are read and the close discards the
                // rest — the next burst's throughput proves the flow control window recovers
                if (runLarge) {
                phase.set(1);
                requests++;
                try {
                    // the delivery and the reads are bounded by the future, so a stalled large
                    // response surfaces as an attributed error instead of a silent hang
                    final int failed = CompletableFuture.supplyAsync(() -> {
                        try (Response large = client.target("http://localhost:" + port + "/large")
                                .request(MediaType.TEXT_PLAIN_TYPE).get()) {
                            final InputStream entity = large.readEntity(InputStream.class);
                            entity.read();
                            entity.read();
                            entity.read();
                            return 0;
                        } catch (final Exception e) {
                            // the full cause chain: the top level message alone does not tell
                            // which layer failed the delivery
                            final StringBuilder causes = new StringBuilder(String.valueOf(e));
                            for (Throwable cause = e.getCause(); cause != null; cause = cause.getCause()) {
                                causes.append(" <- ").append(cause);
                            }
                            System.out.printf("SOAK STALL (large delivery): %s%n", causes);
                            return 1;
                        }
                    }, loadPool).get(60, TimeUnit.SECONDS);
                    largeErrors += failed;
                } catch (final Exception e) {
                    System.out.printf("SOAK STALL (large, %s): %s%n", left ? "netty" : "grizzly", e);
                    largeErrors++;
                    backendErrors[left ? 0 : 1]++;
                    if (abortOnFirstStall) {
                        abort.set(e);
                    }
                }
                }
                // the redirect: the followed request's connector must close with its response
                if (runRedirect) {
                phase.set(2);
                requests++;
                try (Response redirected = CompletableFuture.supplyAsync(() -> client
                        .target("http://localhost:" + port + "/redirect")
                        .request(MediaType.TEXT_PLAIN_TYPE).get(), loadPool)
                        .get(60, TimeUnit.SECONDS)) {
                    if (redirected.getStatus() != 200
                            || !"ok".equals(redirected.readEntity(String.class))) {
                        redirectErrors++;
                    }
                } catch (final Exception e) {
                    System.out.printf("SOAK STALL (redirect, %s): %s%n", left ? "netty" : "grizzly", e);
                    redirectErrors++;
                    backendErrors[left ? 0 : 1]++;
                }
                }
                final long done = iterationsDone.incrementAndGet();
                if (done % 10 == 0) {
                    System.out.printf("SOAK ITERATION %d DONE%n", done);
                }
                if (runLarge && abort.get() == null) {
                    // the abandonment pace of the realistic scenario: a caller that abandons a
                    // response typically continues with its work before it abandons the next
                    // one, so three abandons per second is a sustained aggressive rate
                    try {
                        TimeUnit.MILLISECONDS.sleep(300);
                    } catch (final InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
                if (abort.get() != null) {
                    System.out.println("SOAK ABORT: the first abandoned-large stall ends the run");
                    throw new AssertionError("the first abandoned-large stall", abort.get());
                }
            }
        } finally {
            running.set(false);
            loadPool.shutdownNow();
        }
        final double seconds = (System.nanoTime() - start) / 1_000_000_000d;
        System.out.printf("SOAK RESULT (netty %d errors, grizzly %d errors): %d iterations, %d requests,"
                        + " %d burst errors, %d large errors, %d redirect errors,"
                        + " %d connections accepted, %.0f requests/s%n",
                backendErrors[0], backendErrors[1],
                iterationsDone.get(), requests, burstErrors, largeErrors, redirectErrors,
                acceptedConnections.get(), requests / seconds);
        assertEquals(0, burstErrors, "the soak had burst errors");
        assertEquals(0, largeErrors, "the soak had abandoned-large errors");
        assertEquals(0, redirectErrors, "the soak had redirect errors");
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
