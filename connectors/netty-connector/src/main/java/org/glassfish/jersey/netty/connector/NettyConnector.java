/*
 * Copyright (c) 2026 Contributors to the Eclipse Foundation.
 * Copyright (c) 2016, 2025 Oracle and/or its affiliates. All rights reserved.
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

import java.io.IOException;
import java.io.OutputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import javax.net.ssl.SSLContext;

import jakarta.ws.rs.ProcessingException;
import jakarta.ws.rs.client.Client;
import jakarta.ws.rs.core.Configuration;

import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.DefaultHttpRequest;
import io.netty.handler.codec.http.HttpChunkedInput;
import io.netty.handler.codec.http.HttpClientCodec;
import io.netty.handler.codec.http.HttpContentDecompressor;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaders;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpScheme;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.handler.codec.http2.DefaultHttp2Connection;
import io.netty.handler.codec.http2.DelegatingDecompressorFrameListener;
import io.netty.handler.codec.http2.Http2Connection;
import io.netty.handler.codec.http2.Http2Exception;
import io.netty.handler.codec.http2.Http2FrameListener;
import io.netty.handler.codec.http2.Http2FrameListenerDecorator;
import io.netty.handler.codec.http2.Http2Headers;
import io.netty.handler.codec.http2.Http2Settings;
import io.netty.handler.codec.http2.HttpToHttp2ConnectionHandler;
import io.netty.handler.codec.http2.HttpToHttp2ConnectionHandlerBuilder;
import io.netty.handler.ssl.ApplicationProtocolNames;
import io.netty.handler.logging.LogLevel;
import io.netty.handler.logging.LoggingHandler;
import io.netty.handler.ssl.ApplicationProtocolConfig;
import io.netty.handler.ssl.ApplicationProtocolNegotiationHandler;
import io.netty.handler.ssl.ClientAuth;
import io.netty.handler.ssl.IdentityCipherSuiteFilter;
import io.netty.handler.ssl.JdkSslContext;
import io.netty.handler.ssl.SslHandler;
import io.netty.handler.stream.ChunkedWriteHandler;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.handler.timeout.IdleStateHandler;
import io.netty.handler.timeout.ReadTimeoutException;
import io.netty.resolver.NoopAddressResolverGroup;
import io.netty.util.concurrent.GenericFutureListener;
import org.glassfish.jersey.client.ClientRequest;
import org.glassfish.jersey.client.ClientResponse;
import org.glassfish.jersey.client.innate.ClientProxy;
import org.glassfish.jersey.client.innate.http.SSLParamConfigurator;
import org.glassfish.jersey.client.spi.AsyncConnectorCallback;
import org.glassfish.jersey.client.spi.Connector;
import org.glassfish.jersey.innate.VirtualThreadUtil;
import org.glassfish.jersey.internal.util.collection.LazyValue;
import org.glassfish.jersey.internal.util.collection.Value;
import org.glassfish.jersey.internal.util.collection.Values;
import org.glassfish.jersey.message.internal.OutboundMessageContext;
import org.glassfish.jersey.netty.connector.internal.NettyEntityWriter;

/**
 * Netty connector implementation.
 *
 * @author Pavel Bucek
 */
class NettyConnector implements Connector {

    final ExecutorService executorService;
    final EventLoopGroup group;
    final Client client;
    final HashMap<String, ArrayList<Channel>> connections = new HashMap<>();

    /**
     * The multiplexed connections that a request is opening right now, per pool partition:
     * the concurrent requests of a cold pool wait for the one connection the first request
     * opens (they multiplex their streams onto it once it joins the pool) instead of opening
     * one connection each - a burst of concurrent requests must not tear a connection storm
     * into a destination that multiplexes everything over one connection anyway.
     */
    final HashMap<String, java.util.concurrent.CompletableFuture<Channel>> connectingPools = new HashMap<>();

    /**
     * The borrowing limits per pool partition: the maximal number of connections of a
     * destination counts the borrowed ones, not only the idle ones - a concurrent load that
     * exceeds the limit waits for a connection to be returned, as the system property
     * {@code http.maxConnections} of the runtime queues it, instead of tearing a connection
     * storm into the destination. The multiplexed HTTP/2 connections are not limited by this
     * gate (they multiplex the streams of all concurrent requests over one connection).
     */
    final HashMap<String, java.util.concurrent.Semaphore> borrowLimits = new HashMap<>();
    final NettyConnectorProvider.Config.RW clientConfiguration;

    private static final LazyValue<String> NETTY_VERSION = Values.lazy(
        (Value<String>) () -> {
            String nettyVersion = null;
            try {
                nettyVersion = io.netty.util.Version.identify().values().iterator().next().artifactVersion();
            } catch (Throwable t) {
                nettyVersion = "4.1.x";
            }
            return "Netty " + nettyVersion;
        });

    static final String INACTIVE_POOLED_CONNECTION_HANDLER = "inactive_pooled_connection_handler";
    private static final String PRUNE_INACTIVE_POOL = "prune_inactive_pool";
    private static final String HTTP2_ROUTER = "jersey_http2_stream_router";

    /**
     * Set on an HTTP/2 channel when the server sent GOAWAY: the connection is draining and must not
     * be reused by the connection pool for new requests.
     */
    static final io.netty.util.AttributeKey<Boolean> HTTP2_GOAWAY = io.netty.util.AttributeKey.valueOf("jerseyHttp2GoAway");

    /**
     * Set on an HTTP/2 channel by the request handler while the response head is processed, carrying
     * the decision whether the caller reads the entity stream while it is delivered (the response is
     * surfaced early): the incremental frame listener then defers the HTTP/2 flow control window
     * updates until the reader consumed the bytes, so the delivery of the response body is paced by
     * its consumption (backpressure) and cannot accumulate in the client memory beyond the flow
     * control window.
     */
    static final io.netty.util.AttributeKey<Boolean> HTTP2_DEFER_FLOW_CONTROL =
            io.netty.util.AttributeKey.valueOf("jerseyHttp2DeferFlowControl");
    private static final String READ_TIMEOUT_HANDLER = "read_timeout_handler";
    private static final String ALPN_IDLE_HANDLER = "alpn_idle_handler";
    private static final String REQUEST_HANDLER = "request_handler";
    private static final String EXPECT_100_CONTINUE_HANDLER = "expect_100_continue_handler";

    NettyConnector(Client client, NettyConnectorProvider.Config.RW connectorConfiguration) {
        this.client = client;
        this.clientConfiguration = connectorConfiguration.fromClient(client);

        final Configuration configuration = client.getConfiguration();
        final Integer threadPoolSize = this.clientConfiguration.asyncThreadPoolSize();
        if (threadPoolSize != null && threadPoolSize > 0) {
            executorService = VirtualThreadUtil
                                .withConfig(clientConfiguration.prefixedConfiguration(configuration))
                                .newFixedThreadPool(threadPoolSize);
            this.group = new NioEventLoopGroup(threadPoolSize);
        } else {
            executorService = VirtualThreadUtil
                                .withConfig(clientConfiguration.prefixedConfiguration(configuration))
                                .newCachedThreadPool();
            this.group = new NioEventLoopGroup();
        }
    }

    @Override
    public ClientResponse apply(ClientRequest jerseyRequest) {
        try {
            CompletableFuture<ClientResponse> response = new CompletableFuture<>();
            execute(jerseyRequest, new HashSet<>(), response);
            return response.join();
        } catch (CompletionException cex) {
            final Throwable t = cex.getCause() == null ? cex : cex.getCause();
            throw new ProcessingException(t.getMessage(), t);
        } catch (Exception ex) {
            throw new ProcessingException(ex.getMessage(), ex);
        }
    }

    @Override
    public Future<?> apply(final ClientRequest jerseyRequest, final AsyncConnectorCallback jerseyCallback) {
        CompletableFuture<ClientResponse> response = new CompletableFuture<>();
        response.whenCompleteAsync((r, th) -> {
            if (th == null) {
                jerseyCallback.response(r);
            } else {
                jerseyCallback.failure(th);
            }
        }, executorService);
        execute(jerseyRequest, new HashSet<>(), response);
        return response;
    }

    protected void execute(final ClientRequest jerseyRequest, final Set<URI> redirectUriHistory,
            final CompletableFuture<ClientResponse> responseAvailable) {
        execute(jerseyRequest, redirectUriHistory, responseAvailable, new CompletableFuture<>());
    }

    /**
     * Executes the request, with the completion future of the whole response delivery: it completes
     * when the response is fully received (its body included), or exceptionally. The redirect
     * handling passes its own future, so the connector of the followed request stays alive until
     * the followed response is fully received.
     *
     * @param jerseyRequest the request.
     * @param redirectUriHistory the redirect history of the invocation.
     * @param responseAvailable completes as soon as the response head is available.
     * @param responseDone completes when the response is fully received, or exceptionally.
     */
    protected void execute(final ClientRequest jerseyRequest, final Set<URI> redirectUriHistory,
            final CompletableFuture<ClientResponse> responseAvailable, final CompletableFuture<?> responseDone) {
        final NettyConnectorProvider.Config.RW requestConfiguration =
                clientConfiguration
                        .fromRequest(jerseyRequest)
                        .enableHttp2(jerseyRequest)
                        .maxHttp2ContentLength(jerseyRequest)
                        .http2EarlyResponse(jerseyRequest)
                        .readTimeout(jerseyRequest)
                        .expect100ContinueTimeout(jerseyRequest);
        final int readTimeout = requestConfiguration.readTimeout();
        if (readTimeout < 0) {
            throw new ProcessingException(LocalizationMessages.WRONG_READ_TIMEOUT(readTimeout));
        }


        final URI requestUri = jerseyRequest.getUri();
        final String host = requestUri.getHost();
        final int port = requestUri.getPort() != -1
                ? requestUri.getPort()
                : "https".equalsIgnoreCase(requestUri.getScheme()) ? 443 : 80;

        try {
            final SSLParamConfigurator sslConfig = SSLParamConfigurator.builder(requestConfiguration)
                    .request(jerseyRequest).setSNIAlways(true).setSNIHostName(jerseyRequest).build();

            final boolean isHttps = "https".equals(requestUri.getScheme());
            final boolean enableHttp2 = Boolean.TRUE.equals(requestConfiguration.enableHttp2.get())
                    // the HTTP/2 is not supported through the HTTP proxy
                    && !requestConfiguration.proxy(jerseyRequest, requestUri).isPresent();

            final String key = requestConfiguration
                                .connectionController()
                                .getConnectionGroup(jerseyRequest, requestUri, sslConfig.getSNIHostName(), port);
            // the HTTP/2 multiplexing shares one connection between many concurrent requests, but
            // only for the requests that are written as a single head (everything else would
            // interleave the entity chunks of several streams in the HTTP/1.x-style translation of
            // the connection handler): the requests with an entity take a connection exclusively
            final boolean multiplexed = enableHttp2 && !jerseyRequest.hasEntity();
            final String poolKey = buildPoolKey(key, enableHttp2, requestConfiguration)
                    + (enableHttp2 && !multiplexed ? ":exclusive" : "");
            final ArrayList<Channel> conns;
            synchronized (connections) {
               final ArrayList<Channel> existing = connections.get(poolKey);
               if (existing == null) {
                  conns = new ArrayList<>(0);
                  connections.put(poolKey, conns);
               } else {
                  conns = existing;
               }
            }

            // the multiplexed HTTP/2 fast path: the entity-less requests share the pooled HTTP/2
            // connections, so a channel that still accepts a stream is used as it is (it stays in
            // the pool for the other concurrent requests), and the request head is written right
            // within the stream binding
            java.util.concurrent.CompletableFuture<Channel> pendingConnect = null;
            boolean connectOpener = false;
            if (multiplexed) {
                while (true) {
                final java.util.List<Channel> candidates;
                synchronized (conns) {
                    candidates = new java.util.ArrayList<>(conns);
                }
                for (final Channel candidate : candidates) {
                    final Http2MultiplexHandler router = candidate.pipeline().get(Http2MultiplexHandler.class);
                    if (router == null) {
                        continue;
                    }
                    if (!candidate.isOpen() || Boolean.TRUE.equals(candidate.attr(HTTP2_GOAWAY).get())) {
                        synchronized (conns) {
                            conns.remove(candidate);
                        }
                        // the channel is retired from the admission, but it is not closed while it
                        // still carries active streams the GOAWAY covers: they may finish normally.
                        // The close is attempted on the event loop (so the begins that are still
                        // queued are accounted for); the router closes the channel on its last
                        // stream's end if this attempt is deferred
                        retireDrainingConnection(candidate, router);
                        continue;
                    }
                    final JerseyClientHandler clientHandler = new JerseyClientHandler(jerseyRequest,
                            responseAvailable, responseDone, redirectUriHistory, this, requestConfiguration, true);
                    final HttpRequest multiplexedRequest = buildRequestHead(jerseyRequest, requestUri);
                    final boolean accepted = router.begin(clientHandler, () ->
                            candidate.writeAndFlush(multiplexedRequest).addListener((io.netty.channel.ChannelFutureListener)
                                    future -> {
                                        if (!future.isSuccess()) {
                                            responseDone.completeExceptionally(future.cause());
                                        }
                                    }), requestConfiguration.readTimeout());
                    if (accepted) {
                        multiplexedResponse(clientHandler, responseAvailable, responseDone, router);
                        return;
                    }
                }
                // no shared channel accepts a stream anymore: the connection coalescing - the
                // first request registers the connection it is about to open, and the concurrent
                // requests wait for it (they multiplex onto it once it joined the pool) instead
                // of tearing one connection each into the destination
                synchronized (connectingPools) {
                    pendingConnect = connectingPools.get(poolKey);
                    if (pendingConnect == null) {
                        pendingConnect = new java.util.concurrent.CompletableFuture<>();
                        connectingPools.put(poolKey, pendingConnect);
                        connectOpener = true;
                    }
                }
                if (connectOpener) {
                    break;
                }
                try {
                    // bounded by the connect timeout: the opening request completes or fails
                    // the pending connection with its own connect, so the wait cannot hang
                    pendingConnect.get(requestConfiguration.connectTimeout() > 0
                            ? requestConfiguration.connectTimeout() : Integer.MAX_VALUE,
                            java.util.concurrent.TimeUnit.MILLISECONDS);
                } catch (final java.util.concurrent.ExecutionException
                        | java.util.concurrent.TimeoutException | InterruptedException e) {
                    // the opening request failed: the next round makes us the opener
                }
                }
            }

            // the borrowing limit of the destination: the not multiplexed requests borrow
            // their connection exclusively, so the maximal number of connections bounds them -
            // the requests beyond the limit wait for a connection to be returned, they must not
            // open a connection of their own (the runtime's http.maxConnections queues the
            // very same way)
            java.util.concurrent.Semaphore borrowLimit = null;
            if (!multiplexed && requestConfiguration.maxPoolSize.get() > 0) {
                synchronized (borrowLimits) {
                    borrowLimit = borrowLimits.get(poolKey);
                    if (borrowLimit == null) {
                        borrowLimit = new java.util.concurrent.Semaphore(requestConfiguration.maxPoolSize.get());
                        borrowLimits.put(poolKey, borrowLimit);
                    }
                }
                try {
                    borrowLimit.acquire();
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    responseAvailable.completeExceptionally(e);
                    return;
                }
            }

            // the release side of the gate reads the limit from the completion lambdas, so it
            // needs the effectively final view of it
            final java.util.concurrent.Semaphore borrowed = borrowLimit;

            Channel chan = null;
            synchronized (conns) {
               final java.util.List<Channel> skippedShared = new java.util.ArrayList<>();
               while (chan == null && !conns.isEmpty()) {
                  final Channel popped = conns.remove(conns.size() - 1);
                  if (multiplexed && popped.pipeline().get(Http2MultiplexHandler.class) != null) {
                      // the multiplexed fast path asked every pooled shared channel already: they
                      // are all saturated, so a shared channel must not be popped here (it would
                      // abort this request on its capacity instead of opening a fresh connection),
                      // and it must stay pooled for the other concurrent requests
                      skippedShared.add(popped);
                      continue;
                  }
                  chan = popped;
                  try {
                      chan.pipeline().remove(INACTIVE_POOLED_CONNECTION_HANDLER);
                      chan.pipeline().remove(PRUNE_INACTIVE_POOL);
                  } catch (NoSuchElementException e) {
                      /*
                       *  Eat it.
                       *  It could happen that the channel was closed, pipeline cleared,
                       *  and then it will fail to remove the names with this exception.
                       */
                  }
                  if (!chan.isOpen() || Boolean.TRUE.equals(chan.attr(HTTP2_GOAWAY).get())) {
                      // the channel is closed, or the server announced GOAWAY and is draining the
                      // connection: it must not be reused, retire it from the pool. A draining
                      // channel whose GOAWAY still covers its active streams may finish them: it is
                      // closed once its last stream is done instead of right here
                      final Http2MultiplexHandler router = chan.pipeline().get(Http2MultiplexHandler.class);
                      if (router != null) {
                          retireDrainingConnection(chan, router);
                      } else {
                          chan.close();
                      }
                      chan = null;
                  }
               }
               conns.addAll(skippedShared);
            }

            // On a channel taken from the pool the handler of the pipeline has to be used, because only
            // that handler receives the 100 Continue response.
            final JerseyExpectContinueHandler pooledExpect100ContinueHandler =
                    chan == null ? null : chan.pipeline().get(JerseyExpectContinueHandler.class);
            final JerseyExpectContinueHandler expect100ContinueHandler =
                    pooledExpect100ContinueHandler == null
                            ? new JerseyExpectContinueHandler()
                            : pooledExpect100ContinueHandler;

            final boolean isNewChannel = chan == null;

            // completes when the negotiated protocol of the new HTTPS connection is known
            final CompletableFuture<Boolean> http2Negotiated = new CompletableFuture<>();

            if (chan == null) {
               requestConfiguration.connectTimeout(jerseyRequest);
               Bootstrap b = new Bootstrap();

               // http proxy
               final Optional<ClientProxy> handlerProxy = requestConfiguration.proxy(jerseyRequest, requestUri);
               handlerProxy.ifPresent(clientProxy -> {
                   b.resolver(NoopAddressResolverGroup.INSTANCE); // request hostname resolved by the HTTP proxy
               });

               b.group(group)
                .channel(NioSocketChannel.class)
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) throws Exception {
                     ChannelPipeline p = ch.pipeline();

                     Configuration config = jerseyRequest.getConfiguration();

                     // http proxy
                     handlerProxy.ifPresent(clientProxy -> {
                         p.addLast(requestConfiguration.createProxyHandler(clientProxy, jerseyRequest));
                     });

                     // Enable HTTPS if necessary.
                     if (isHttps) {
                         ApplicationProtocolConfig alpnConfig = enableHttp2
                                 ? new ApplicationProtocolConfig(ApplicationProtocolConfig.Protocol.ALPN,
                                         ApplicationProtocolConfig.SelectorFailureBehavior.NO_ADVERTISE,
                                         ApplicationProtocolConfig.SelectedListenerFailureBehavior.ACCEPT,
                                         ApplicationProtocolNames.HTTP_2,
                                         ApplicationProtocolNames.HTTP_1_1)
                                 : null;

                         // making client authentication optional for now; it could be extracted to configurable property
                         JdkSslContext jdkSslContext = new JdkSslContext(
                                 requestConfiguration.sslContext(client, jerseyRequest),
                                 true,
                                 (Iterable) null,
                                 IdentityCipherSuiteFilter.INSTANCE,
                                 alpnConfig,
                                 ClientAuth.NONE,
                                 (String[]) null, /* enable default protocols */
                                 false /* true if the first write request shouldn't be encrypted */
                         );

                         final int port = requestUri.getPort();

                         final SslHandler sslHandler = jdkSslContext.newHandler(
                                 ch.alloc(), sslConfig.getSNIHostName(), port <= 0 ? 443 : port, executorService
                         );
                         if (requestConfiguration.isSslHostnameVerificationEnabled(config.getProperties())) {
                             sslConfig.setEndpointIdentificationAlgorithm(sslHandler.engine());
                         }

                         sslConfig.setSNIServerName(sslHandler.engine());

                         p.addLast(sslHandler);

                         if (enableHttp2) {
                             // the read-timeout protection has to cover the ALPN negotiation too:
                             // a peer that accepts the TCP connection but never completes the TLS/ALPN
                             // handshake would otherwise only hit the connect-timeout (if set at all)
                             if (requestConfiguration.readTimeout() > 0) {
                                 p.addLast(READ_TIMEOUT_HANDLER,
                                         new IdleStateHandler(0, 0, requestConfiguration.readTimeout(), TimeUnit.MILLISECONDS));
                                 p.addLast(ALPN_IDLE_HANDLER, new ChannelInboundHandlerAdapter() {
                                     @Override
                                     public void userEventTriggered(final ChannelHandlerContext ctx, final Object evt) {
                                         if (evt instanceof IdleStateEvent) {
                                             http2Negotiated.completeExceptionally(new ReadTimeoutException());
                                             ctx.close();
                                         } else {
                                             ctx.fireUserEventTriggered(evt);
                                         }
                                     }
                                 });
                             }
                             // the connection handlers are installed once the negotiated protocol is known
                             p.addLast(new ApplicationProtocolNegotiationHandler(ApplicationProtocolNames.HTTP_1_1) {
                                 @Override
                                 protected void configurePipeline(ChannelHandlerContext ctx, String protocol) {
                                     try {
                                         // the negotiation is done: the ordinary read-timeout protection
                                         // takes over once the request is sent
                                         removePipelineHandlers(p, READ_TIMEOUT_HANDLER, ALPN_IDLE_HANDLER);
                                         if (requestConfiguration.loggingEnabled.get()) {
                                             // the early return above skips the common LoggingHandler installation
                                             p.addLast(new LoggingHandler(LogLevel.INFO));
                                         }
                                         if (ApplicationProtocolNames.HTTP_2.equals(protocol)) {
                                             final Http2Pipeline h2pipeline =
                                                     createHttp2ConnectionHandler(requestConfiguration, requestUri);
                                             p.addLast(h2pipeline.connectionHandler);
                                             p.addLast(new ChunkedWriteHandler());
                                             p.addLast(HTTP2_ROUTER, h2pipeline.router);
                                             http2Negotiated.complete(Boolean.TRUE);
                                         } else {
                                             addHttp1Handlers(p, config, requestConfiguration, expect100ContinueHandler);
                                             http2Negotiated.complete(Boolean.FALSE);
                                         }
                                     } catch (RuntimeException | Error e) {
                                         // the pipeline construction failed: do not leave the caller waiting
                                         // for the connect timeout, but fail the negotiation immediately
                                         http2Negotiated.completeExceptionally(e);
                                         ctx.close();
                                     }
                                 }

                                 @Override
                                 protected void handshakeFailure(ChannelHandlerContext ctx, Throwable cause) {
                                     removePipelineHandlers(p, READ_TIMEOUT_HANDLER, ALPN_IDLE_HANDLER);
                                     http2Negotiated.completeExceptionally(cause);
                                 }
                             });
                             return;
                         }
                     }

                     if (requestConfiguration.loggingEnabled.get()) {
                         p.addLast(new LoggingHandler(LogLevel.INFO));
                     }

                     if (enableHttp2) {
                         // the cleartext HTTP/2 (h2c) prior knowledge: the HTTP/2 preface is sent directly
                         final Http2Pipeline h2pipeline =
                                 createHttp2ConnectionHandler(requestConfiguration, requestUri);
                         p.addLast(h2pipeline.connectionHandler);
                         p.addLast(new ChunkedWriteHandler());
                         p.addLast(HTTP2_ROUTER, h2pipeline.router);
                         http2Negotiated.complete(Boolean.TRUE);
                     } else {
                         addHttp1Handlers(p, config, requestConfiguration, expect100ContinueHandler);
                         http2Negotiated.complete(Boolean.FALSE);
                     }
                    }
                });

               // connect timeout
               if (requestConfiguration.connectTimeout() > 0) {
                   b.option(ChannelOption.CONNECT_TIMEOUT_MILLIS, requestConfiguration.connectTimeout());
               }

               // Make the connection attempt.
                try {
                    chan = b.connect(host, port).sync().channel();
                } catch (Exception e) {
                    if (borrowed != null) {
                        borrowed.release();
                    }
                    if (pendingConnect != null) {
                        synchronized (connectingPools) {
                            if (connectingPools.get(poolKey) == pendingConnect) {
                                connectingPools.remove(poolKey);
                            }
                        }
                        pendingConnect.completeExceptionally(e);
                    }
                    responseAvailable.completeExceptionally(e);
                    return;
                }
            }

            // assert: clientHandler will always notify responseDone: either normally, or exceptionally
            // assert: clientHandler may notify responseAvailable, if sufficient parts of response are detected to construct
            //         a valid ClientResponse
            // assert: responseAvailable completion may be racing against responseDone completion
            // assert: it is ok to abort the entire response, if responseDone is completed exceptionally - in particular, nothing
            //         will leak
            final Channel ch = chan;

            // on a new HTTPS connection with the HTTP/2 enabled, wait for the ALPN result before the request
            // is written (the connection handlers must be installed first)
            final boolean isHttp2;
            if (isNewChannel && isHttps && enableHttp2) {
                try {
                    isHttp2 = http2Negotiated.get(requestConfiguration.connectTimeout() > 0
                            ? requestConfiguration.connectTimeout() : Integer.MAX_VALUE, TimeUnit.MILLISECONDS);
                } catch (ExecutionException | TimeoutException | InterruptedException e) {
                    ch.close();
                    if (borrowed != null) {
                        borrowed.release();
                    }
                    if (pendingConnect != null) {
                        synchronized (connectingPools) {
                            if (connectingPools.get(poolKey) == pendingConnect) {
                                connectingPools.remove(poolKey);
                            }
                        }
                        pendingConnect.completeExceptionally(e);
                    }
                    responseAvailable.completeExceptionally(
                            new ProcessingException(LocalizationMessages.HTTP_2_NEGOTIATION_FAILED(e.getCause()), e));
                    return;
                }
            } else {
                // pooled channel, cleartext, or a channel with the protocol already known
                isHttp2 = ch.pipeline().get(HttpToHttp2ConnectionHandler.class) != null;
            }

            // read timeout makes sense really as an inactivity timeout
            JerseyClientHandler clientHandler = new JerseyClientHandler(
                    jerseyRequest, responseAvailable, responseDone, redirectUriHistory, this, requestConfiguration, isHttp2);
            final Http2MultiplexHandler http2Router = isHttp2
                    ? (Http2MultiplexHandler) ch.pipeline().get(HTTP2_ROUTER) : null;
            if (isHttp2) {
                if (multiplexed) {
                    // the fresh multiplexed connection joins the shared pool right away, so the
                    // concurrent requests find it and multiplex their streams onto it; the pool
                    // admission limits and the idle pruning apply (the pruning defers the close of
                    // a connection that still carries active streams)
                    addPooledHttp2(ch, connections, poolKey, requestConfiguration, responseDone);
                    // the coalesced requests may multiplex onto the fresh connection now: the
                    // pending is dropped from the registry first, so a later cold burst opens a
                    // fresh connection instead of waiting on this completed one
                    if (pendingConnect != null) {
                        synchronized (connectingPools) {
                            if (connectingPools.get(poolKey) == pendingConnect) {
                                connectingPools.remove(poolKey);
                            }
                        }
                        pendingConnect.complete(ch);
                        pendingConnect = null;
                    }
                }
                // the request handler is not installed into the pipeline: the stream router of the
                // multiplexed connection dispatches the response parts to it (the shared connection
                // carries many request handlers at once)
                multiplexedResponse(clientHandler, responseAvailable, responseDone, http2Router);
                if (!multiplexed) {
                    // the entity-bearing HTTP/2 request owns its connection exclusively: the connection
                    // is returned to the exclusive pool once the request completes
                    responseDone.whenComplete((_r, th) -> {
                        // the release of the borrow happens in the finally of this block: the
                        // returning of the connection (its pooling or its close) must be visible
                        // to the waiter that wakes up, otherwise it finds an empty pool and
                        // opens a connection of its own (a connection creep under the limit)
                        try {
                        if (th == null) {
                            addPooledHttp2(ch, connections, poolKey, requestConfiguration, responseDone);
                        } else {
                            // the channel may still carry the streams of the other concurrent
                            // requests, so it is closed once they are done, not right here
                            final Http2MultiplexHandler router =
                                    (Http2MultiplexHandler) ch.pipeline().get(HTTP2_ROUTER);
                            if (router != null) {
                                retireDrainingConnection(ch, router);
                            } else {
                                ch.close();
                            }
                        }
                        } finally {
                            if (borrowed != null) {
                                borrowed.release();
                            }
                        }
                    });
                }
            } else {
                ch.pipeline().addLast(READ_TIMEOUT_HANDLER,
                        new IdleStateHandler(0, 0, requestConfiguration.readTimeout(), TimeUnit.MILLISECONDS));
                ch.pipeline().addLast(REQUEST_HANDLER, clientHandler);
            }

            if (!isHttp2) {
            responseDone.whenComplete((_r, th) -> {
               // the release of the borrow happens in the finally of this block: the returning
               // of the connection (its pooling or its close) must be visible to the waiter
               // that wakes up, otherwise it finds an empty pool and opens a connection of its
               // own (a connection creep under a sustained concurrent load)
               try {
               ch.pipeline().remove(READ_TIMEOUT_HANDLER);
               ch.pipeline().remove(clientHandler);

               if (th == null) {
                  ch.pipeline().addLast(INACTIVE_POOLED_CONNECTION_HANDLER,
                          new IdleStateHandler(0, 0, requestConfiguration.maxPoolIdle.get()));
                  ch.pipeline().addLast(PRUNE_INACTIVE_POOL,
                          new PruneIdlePool(connections, poolKey));
                  boolean added = true;
                  synchronized (connections) {
                     ArrayList<Channel> conns1 = connections.get(poolKey);
                     if (conns1 == null) {
                        conns1 = new ArrayList<>(1);
                        conns1.add(ch);
                        connections.put(poolKey, conns1);
                     } else {
                        synchronized (conns1) {
                           if ((requestConfiguration.maxPoolSizeTotal.get() == 0
                                   || connections.size() < requestConfiguration.maxPoolSizeTotal.get())
                                   && conns1.size() < requestConfiguration.maxPoolSize.get()) {
                              conns1.add(ch);
                           } else { // else do not add the Channel to the idle pool
                              added = false;
                           }
                        }
                     }
                  }

                  if (!added) {
                      ch.close();
                  }
               } else {
                  ch.close();
                  // if responseAvailable has been completed, no-op: jersey will encounter IOException while reading response body
                  // if responseAvailable has not been completed, abort
                  responseAvailable.completeExceptionally(th);
               }
               } finally {
                  // the borrow of the connection ends here: the connection has returned (it
                  // is pooled or closed now), so the waiter that wakes up sees the pool in
                  // its final state and finds the returned connection instead of opening one
                  if (borrowed != null) {
                     borrowed.release();
                  }
               }
            });
            }

            HttpRequest nettyRequest;
            String pathWithQuery = buildPathWithQueryParameters(requestUri);

            if (jerseyRequest.hasEntity()) {
                nettyRequest = new DefaultHttpRequest(HttpVersion.HTTP_1_1,
                                                      HttpMethod.valueOf(jerseyRequest.getMethod()),
                                                      pathWithQuery);
            } else {
                nettyRequest = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1,
                                                          HttpMethod.valueOf(jerseyRequest.getMethod()),
                                                          pathWithQuery);
            }

            // headers
            if (!jerseyRequest.hasEntity()) {
                setHeaders(jerseyRequest, nettyRequest.headers(), false);
                setHostHeader(jerseyRequest, nettyRequest);
            }

            if (jerseyRequest.hasEntity()) {
                // guard against prematurely closed channel
                final GenericFutureListener<io.netty.util.concurrent.Future<? super Void>> closeListener =
                    new GenericFutureListener<io.netty.util.concurrent.Future<? super Void>>() {
                        @Override
                        public void operationComplete(io.netty.util.concurrent.Future<? super Void> future) throws Exception {
                            if (!responseDone.isDone()) {
                                responseDone.completeExceptionally(new IOException("Channel closed."));
                            }
                        }
                    };
                ch.closeFuture().addListener(closeListener);

                final NettyEntityWriter entityWriter = nettyEntityWriter(jerseyRequest, ch, requestConfiguration);
                switch (entityWriter.getType()) {
                    case CHUNKED:
                        HttpUtil.setTransferEncodingChunked(nettyRequest, true);
                        break;
                    case PRESET:
                        nettyRequest.headers().set(HttpHeaderNames.CONTENT_LENGTH, jerseyRequest.getLengthLong());
                        break;
//                  case DELAYED:
//                      // Set later after the entity is "written"
//                      break;
                }

                final CountDownLatch headersSet = new CountDownLatch(1);
                final CountDownLatch contentLengthSet = new CountDownLatch(1);


                jerseyRequest.setStreamProvider(new OutboundMessageContext.StreamProvider() {
                    @Override
                    public OutputStream getOutputStream(int contentLength) throws IOException {
                        try {
                            replaceHeaders(jerseyRequest, nettyRequest.headers()); // WriterInterceptor changes
                            setHostHeader(jerseyRequest, nettyRequest);
                        } catch (Exception e) {
                            responseDone.completeExceptionally(e);
                            throw new IOException(e);
                        } finally {
                            headersSet.countDown();
                        }
                        return entityWriter.getOutputStream();
                    }
                });

                executorService.execute(new Runnable() {
                    @Override
                    public void run() {
                        // close listener is not needed any more.
                        ch.closeFuture().removeListener(closeListener);

                        try {
                            jerseyRequest.writeEntity();
                            if (entityWriter.getType() == NettyEntityWriter.Type.DELAYED) {
                                nettyRequest.headers().set(HttpHeaderNames.CONTENT_LENGTH, entityWriter.getLength());
                                contentLengthSet.countDown();
                            }

                        } catch (Exception e) {
                            if (entityWriter.getChunkedInput() != null) {
                                try {
                                    entityWriter.getChunkedInput().close();
                                } catch (Exception ex) {
                                    // Ignore ex in favor of e
                                }
                            }
                            responseDone.completeExceptionally(e);
                        }
                    }
                });

                headersSet.await();
                if (!isHttp2) {
                    new Expect100ContinueConnectorExtension(requestConfiguration).invoke(jerseyRequest, nettyRequest);
                }

                boolean continueExpected = !isHttp2 && HttpUtil.is100ContinueExpected(nettyRequest);
                boolean expectationsFailed  = false;

                if (continueExpected) {
                    final CountDownLatch expect100ContinueLatch = new CountDownLatch(1);
                    expect100ContinueHandler.resetHandler();
                    expect100ContinueHandler.attachCountDownLatch(expect100ContinueLatch);
                    //send expect request, sync and wait till either response or timeout received
                    entityWriter.writeAndFlush(nettyRequest);
                    expect100ContinueLatch.await(requestConfiguration.expect100ContTimeout.get(), TimeUnit.MILLISECONDS);
                    try {
                        expect100ContinueHandler.processExpectationStatus();
                    } catch (TimeoutException e) {
                        //Expect:100-continue allows timeouts by the spec
                        //so, send request directly without Expect header.
                        expectationsFailed = true;
                    } finally {
                        //restore request and handler to the original state.
                        HttpUtil.set100ContinueExpected(nettyRequest, false);
                        expect100ContinueHandler.resetHandler();
                    }
                }

                if (!continueExpected || expectationsFailed) {
                    if (expectationsFailed) {
                        ch.pipeline().writeAndFlush(LastHttpContent.EMPTY_LAST_CONTENT).sync();
                    }
                    if (isHttp2) {
                        // the request head of the entity-bearing HTTP/2 request: the stream is bound
                        // to this request within the head write (the connection is exclusive, so the
                        // entity chunks of this stream cannot interleave with another stream's)
                        if (!http2Router.begin(clientHandler, () ->
                                entityWriter.writeAndFlush(nettyRequest), requestConfiguration.readTimeout())) {
                            responseDone.completeExceptionally(
                                    new ProcessingException(LocalizationMessages.HTTP_2_NEGOTIATION_FAILED(null)));
                            return;
                        }
                    } else {
                        entityWriter.writeAndFlush(nettyRequest);
                    }
                }
                // The wrapper appends the LastHttpContent that terminates the message, so the encoder is
                // reset and the channel can be reused for the next request.
                entityWriter.write(new HttpChunkedInput(entityWriter.getChunkedInput()));

                if (entityWriter.getType() == NettyEntityWriter.Type.DELAYED) {
                    contentLengthSet.await();
                }
                entityWriter.flush();
            } else if (isHttp2) {
                // the multiplexed request head: the stream is bound to this request within the write
                if (!http2Router.begin(clientHandler, () ->
                        ch.writeAndFlush(nettyRequest).addListener((io.netty.channel.ChannelFutureListener) future -> {
                            if (!future.isSuccess()) {
                                responseDone.completeExceptionally(future.cause());
                            }
                        }), requestConfiguration.readTimeout())) {
                    // a fresh connection always accepts the first stream, so this only happens on a
                    // capacity race: the request aborts instead of hanging
                    responseDone.completeExceptionally(
                            new ProcessingException(LocalizationMessages.HTTP_2_NEGOTIATION_FAILED(null)));
                }
            } else {
                // Send the HTTP request.
                ch.writeAndFlush(nettyRequest);
            }

        } catch (IOException | InterruptedException e) {
            responseDone.completeExceptionally(e);
        }
    }

    /* package */ NettyEntityWriter nettyEntityWriter(
            ClientRequest clientRequest, Channel channel, NettyConnectorProvider.Config.RW requestConfiguration) {
        return NettyEntityWriter
                .getInstance(clientRequest, channel, () -> requestConfiguration.requestEntityProcessing(clientRequest));
    }

    private static void addHttp1Handlers(ChannelPipeline p, Configuration config,
            NettyConnectorProvider.Config.RW requestConfiguration, JerseyExpectContinueHandler expect100ContinueHandler) {
        p.addLast(requestConfiguration.createHttpClientCodec(config.getProperties()));
        p.addLast(EXPECT_100_CONTINUE_HANDLER, expect100ContinueHandler);
        p.addLast(new ChunkedWriteHandler());
        p.addLast(new HttpContentDecompressor());
    }

    /**
     * Best-effort removal of the temporary negotiation handlers; the handlers may already
     * have been removed or the pipeline may already be torn down.
     */
    private static void removePipelineHandlers(ChannelPipeline p, String... handlerNames) {
        for (String handlerName : handlerNames) {
            try {
                p.remove(handlerName);
            } catch (NoSuchElementException e) {
                // already removed
            }
        }
    }

    /** The HTTP/2 connection handler together with its stream router. */
    private static final class Http2Pipeline {
        private final HttpToHttp2ConnectionHandler connectionHandler;
        private final Http2MultiplexHandler router;

        Http2Pipeline(final HttpToHttp2ConnectionHandler connectionHandler, final Http2MultiplexHandler router) {
            this.connectionHandler = connectionHandler;
            this.router = router;
        }
    }

    private static Http2Pipeline createHttp2ConnectionHandler(
            NettyConnectorProvider.Config.RW requestConfiguration, URI requestUri) {
        Http2Connection connection = new DefaultHttp2Connection(false);
        final Http2MultiplexHandler router = new Http2MultiplexHandler(connection);
        // the HTTP/2 connection handler turns a stream error (e.g. the content limit exceeded in the
        // listener) into RST_STREAM without failing the channel: the Jersey request completion has to be
        // failed explicitly, or the invocation would wait indefinitely (the default READ_TIMEOUT is unbounded)
        // the incremental listener translates the inbound frames into the HTTP objects while they arrive,
        // so the response is not buffered until END_STREAM (server-sent events, incremental downloads)
        Http2FrameListener delegatingListener = new DelegatingDecompressorFrameListener(
                connection,
                new IncrementalHttp2FrameListener(connection, requestConfiguration.maxHttp2ContentLength.get()));
        Http2FrameListener listener = new Http2FrameListenerDecorator(delegatingListener) {
            @Override
            public int onDataRead(final ChannelHandlerContext ctx, final int streamId, final ByteBuf data,
                    final int padding, final boolean endOfStream) throws Http2Exception {
                try {
                    return super.onDataRead(ctx, streamId, data, padding, endOfStream);
                } catch (Http2Exception e) {
                    forwardStreamError(ctx, e);
                    throw e;
                }
            }

            @Override
            public void onHeadersRead(final ChannelHandlerContext ctx, final int streamId, final Http2Headers headers,
                    final int padding, final boolean endStream) throws Http2Exception {
                try {
                    super.onHeadersRead(ctx, streamId, headers, padding, endStream);
                } catch (Http2Exception e) {
                    forwardStreamError(ctx, e);
                    throw e;
                }
            }
        };
        final HttpToHttp2ConnectionHandler connectionHandler = new HttpToHttp2ConnectionHandlerBuilder()
                .connection(connection)
                .frameListener(listener)
                // the server push is not supported: the response routing is per-connection, not per-stream,
                // so a pushed response could be delivered to the caller instead of the requested response
                .initialSettings(new Http2Settings().pushEnabled(false))
                .httpScheme("https".equals(requestUri.getScheme()) ? HttpScheme.HTTPS : HttpScheme.HTTP)
                .build();
        return new Http2Pipeline(connectionHandler, router);
    }

    /**
     * Forwards a local HTTP/2 error to the request completion: a stream-scoped error (e.g. the
     * content limit exceeded in the inbound listener) is routed to the request of exactly that
     * stream (the multiplexed connection carries many requests at once, and one stream's fate must
     * not fail the others); a connection-scoped error is fired through the pipeline, so it fails
     * every in-flight request of the connection.
     */
    private static void forwardStreamError(final ChannelHandlerContext ctx, Http2Exception e) {
        if (Http2Exception.isStreamError(e)) {
            ctx.fireChannelRead(new Http2MultiplexHandler.Http2StreamFailure(Http2Exception.streamId(e), e));
        } else {
            ctx.fireExceptionCaught(e);
        }
    }

    /**
     * Builds the HTTP/1.x-style request head (the HTTP/2 connection handler translates it into the
     * HEADERS frame): used by the multiplexed fast path, where the head is built before a channel
     * is chosen, as it is written within the stream binding.
     */
    private static HttpRequest buildRequestHead(final ClientRequest jerseyRequest, final URI requestUri) {
        final HttpRequest nettyRequest = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1,
                HttpMethod.valueOf(jerseyRequest.getMethod()), buildPathWithQueryParameters(requestUri));
        setHeaders(jerseyRequest, nettyRequest.headers(), false);
        setHostHeader(jerseyRequest, nettyRequest);
        return nettyRequest;
    }

    /**
     * Installs the channel level read-timeout handler of a multiplexed HTTP/2 connection: it is a
     * property of the whole connection (any stream's traffic resets the inactivity timer), so it
     * is installed once, with the first request's configuration.
     */
    /**
     * Wires the completion of a multiplexed request: the stream binding is dropped, and a failure
     * aborts the invocation (the shared connection itself is not torn down: the other streams of
     * the connection are not affected by one stream's fate).
     */
    private static void multiplexedResponse(final JerseyClientHandler clientHandler,
            final CompletableFuture<ClientResponse> responseAvailable,
            final CompletableFuture<?> responseDone, final Http2MultiplexHandler router) {
        responseDone.whenComplete((_r, th) -> {
            router.end(clientHandler);
            if (th != null) {
                // if responseAvailable has been completed, no-op: jersey will encounter IOException
                // while reading response body; if responseAvailable has not been completed, abort
                responseAvailable.completeExceptionally(th);
            }
        });
    }

    /**
     * Retires a pooled HTTP/2 connection that is closed or draining (the server sent GOAWAY): the
     * channel is closed only if it carries no active stream anymore; while the GOAWAY still covers
     * its active streams they may finish normally, so the close is attempted on the event loop (the
     * begins that are still queued there are accounted for) and, if it is deferred, the stream
     * router closes the channel on its last stream's end.
     *
     * @param channel the channel to retire.
     * @param router the stream router of the channel.
     */
    private static void retireDrainingConnection(final Channel channel, final Http2MultiplexHandler router) {
        if (!channel.isOpen()) {
            channel.close();
            return;
        }
        channel.eventLoop().execute(() -> {
            if (!router.hasActiveStreams()) {
                channel.close();
            }
        });
    }

    /**
     * The connection pool has to be partitioned by the effective HTTP/2 settings of the request, because the
     * protocol and the content aggregation limit are fixed when the connection is established, so a request
     * with different settings must not reuse a connection negotiated for the previous settings.
     */
    private static String buildPoolKey(String connectionGroup, boolean enableHttp2,
            NettyConnectorProvider.Config.RW requestConfiguration) {
        return (enableHttp2 ? "|http2:" + requestConfiguration.maxHttp2ContentLength.get() : "") + connectionGroup;
    }

    private static String buildPathWithQueryParameters(URI requestUri) {
        if (requestUri.getRawQuery() != null) {
            return String.format("%s?%s", requestUri.getRawPath(), requestUri.getRawQuery());
        } else {
            return requestUri.getRawPath();
        }
    }

    @Override
    public String getName() {
        return NETTY_VERSION.get();
    }

    @Override
    public void close() {
        group.shutdownGracefully();
        executorService.shutdown();
    }

    /**
     * Adds a shared HTTP/2 connection to the pool under the configured admission limits, and installs
     * its idle pruning: the shared pool has no per-request return point (the connection is pooled
     * while its streams are active), so the pruning is installed with the admission and covers the
     * whole pooled lifetime of the connection. A connection that the admission rejects is retired:
     * no new stream is opened on it anymore, and it is closed once its active streams are done.
     *
     * @param channel the connection to pool.
     * @param connections the connection pool.
     * @param poolKey the pool partition of the connection.
     * @param requestConfiguration the configuration of the request that provides the pool limits.
     * @param responseDone the completion of the request that initiated this connection.
     */
    private static void addPooledHttp2(final Channel channel,
            final HashMap<String, ArrayList<Channel>> connections, final String poolKey,
            final NettyConnectorProvider.Config.RW requestConfiguration,
            final CompletableFuture<?> responseDone) {
        boolean added = false;
        synchronized (connections) {
            final ArrayList<Channel> conns = connections.get(poolKey);
            if (conns == null) {
                final ArrayList<Channel> fresh = new ArrayList<>(1);
                fresh.add(channel);
                connections.put(poolKey, fresh);
                added = true;
            } else {
                synchronized (conns) {
                    if (conns.contains(channel)) {
                        // the connection is pooled already (with its pruning installed)
                        return;
                    }
                    if ((requestConfiguration.maxPoolSizeTotal.get() == 0
                            || connections.size() < requestConfiguration.maxPoolSizeTotal.get())
                            && conns.size() < requestConfiguration.maxPoolSize.get()) {
                        conns.add(channel);
                        added = true;
                    }
                }
            }
        }
        if (added) {
            channel.pipeline().addLast(INACTIVE_POOLED_CONNECTION_HANDLER,
                    new IdleStateHandler(0, 0, requestConfiguration.maxPoolIdle.get()));
            channel.pipeline().addLast(PRUNE_INACTIVE_POOL, new Http2PruneIdlePool(connections, poolKey));
        } else {
            // the pool admission is full: the connection is retired (no new stream is opened on it
            // anymore), but its drain is deferred to the completion of the request that initiated
            // it, so that request is never failed merely because its connection could not be
            // retained in the pool. The retirement is marked only at the initiating request's
            // completion, not earlier: the begin of that very request refuses retired channels,
            // and marking it here (before the begin) would make the request refuse its own
            // connection
            responseDone.whenComplete((_r, th) -> {
                channel.attr(HTTP2_GOAWAY).set(Boolean.TRUE);
                final Http2MultiplexHandler router = (Http2MultiplexHandler) channel.pipeline().get(HTTP2_ROUTER);
                if (router != null) {
                    retireDrainingConnection(channel, router);
                } else {
                    channel.close();
                }
            });
        }
    }

    /**
     * The idle pruning of a pooled shared HTTP/2 connection: unlike the HTTP/1.1 counterpart, the
     * connection may still carry active streams (the other concurrent requests of the shared
     * pool), so the connection is retired from the pool when the inactivity timeout fires, but it
     * is closed only once its last active stream is done: the retirement marks the channel, and
     * the stream router closes it on the last stream's end (the check runs on the event loop, so
     * the begins that are still queued are accounted for).
     */
    protected static final class Http2PruneIdlePool extends ChannelDuplexHandler {
       private final HashMap<String, ArrayList<Channel>> connections;
       private final String key;

       protected Http2PruneIdlePool(final HashMap<String, ArrayList<Channel>> connections, final String key) {
          this.connections = connections;
          this.key = key;
       }

       @Override
       public void userEventTriggered(final ChannelHandlerContext ctx, final Object evt) throws Exception {
          if (evt instanceof IdleStateEvent && ((IdleStateEvent) evt).state() == IdleState.ALL_IDLE) {
              final Http2MultiplexHandler router =
                      (Http2MultiplexHandler) ctx.pipeline().get(HTTP2_ROUTER);
              // the connection is retired: no new stream is opened on it anymore, and the router
              // closes it on its last stream's end if this close is deferred
              ctx.channel().attr(HTTP2_GOAWAY).set(Boolean.TRUE);
              synchronized (connections) {
                 ArrayList<Channel> chans = connections.get(key);
                 if (chans != null) {
                    synchronized (chans) {
                       chans.remove(ctx.channel());
                       if (chans.isEmpty()) {
                          connections.remove(key);
                       }
                    }
                 }
              }
              if (router == null || !router.hasActiveStreams()) {
                  ctx.close();
              }
          } else {
              super.userEventTriggered(ctx, evt);
          }
       }
    }

    protected static class PruneIdlePool extends ChannelDuplexHandler {
       HashMap<String, ArrayList<Channel>> connections;
       String key;

       public PruneIdlePool(HashMap<String, ArrayList<Channel>> connections, String key) {
          this.connections = connections;
          this.key = key;
       }

       @Override
       public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
          if (evt instanceof IdleStateEvent) {
             IdleStateEvent e = (IdleStateEvent) evt;
             if (e.state() == IdleState.ALL_IDLE) {
                ctx.close();
                synchronized (connections) {
                   ArrayList<Channel> chans = connections.get(key);
                   synchronized (chans) {
                      chans.remove(ctx.channel());
                      if (chans.isEmpty()) {
                         connections.remove(key);
                      }
                   }
                }
             }
          } else {
              super.userEventTriggered(ctx, evt);
          }
       }
    }

    /* package */ static HttpHeaders setHeaders(ClientRequest jerseyRequest, HttpHeaders headers, boolean proxyOnly) {
        for (final Map.Entry<String, List<String>> e : jerseyRequest.getStringHeaders().entrySet()) {
            final String key = e.getKey();
            if (!proxyOnly || JerseyClientHandler.ProxyHeaders.INSTANCE.test(key) || additionalProxyHeadersToKeep(key)) {
                headers.add(key, e.getValue());
            }
        }
        return headers;
    }

    private static HttpHeaders replaceHeaders(ClientRequest jerseyRequest, HttpHeaders headers) {
        for (final Map.Entry<String, List<String>> e : jerseyRequest.getStringHeaders().entrySet()) {
            headers.set(e.getKey(), e.getValue());
        }
        return headers;
    }

    /*
     * Keep all X- headers (X-Forwarded-For,...) for proxy
     */
    private static boolean additionalProxyHeadersToKeep(String key) {
        return key.length() > 2 && (key.charAt(0) == 'x' || key.charAt(0) == 'X') && (key.charAt(1) == '-');
    }

    private static void setHostHeader(ClientRequest jerseyRequest, HttpRequest nettyRequest) {
        // host header - http 1.1
        if (!nettyRequest.headers().contains(HttpHeaderNames.HOST)) {
            int requestPort = jerseyRequest.getUri().getPort();
            final String hostHeader;
            if (requestPort != -1 && requestPort != 80 && requestPort != 443) {
                hostHeader = jerseyRequest.getUri().getHost() + ":" + requestPort;
            } else {
                hostHeader = jerseyRequest.getUri().getHost();
            }
            nettyRequest.headers().add(HttpHeaderNames.HOST, hostHeader);
        }
    }
}
