/*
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
import java.net.URI;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;

import jakarta.ws.rs.HttpMethod;
import jakarta.ws.rs.core.MultivaluedMap;
import jakarta.ws.rs.core.Response;

import org.glassfish.jersey.client.ClientRequest;
import org.glassfish.jersey.client.ClientResponse;
import org.glassfish.jersey.http.HttpHeaders;
import org.glassfish.jersey.http.ResponseStatus;
import org.glassfish.jersey.netty.connector.internal.NettyInputStream;
import org.glassfish.jersey.netty.connector.internal.RedirectException;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpObject;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http2.Http2Exception;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.handler.timeout.IdleStateEvent;
import org.glassfish.jersey.uri.internal.JerseyUriBuilder;

/**
 * Jersey implementation of Netty channel handler.
 *
 * @author Pavel Bucek
 */
class JerseyClientHandler extends SimpleChannelInboundHandler<HttpObject> {

    // Modified only by the same thread. No need to synchronize it.
    private final Set<URI> redirectUriHistory;
    private final ClientRequest jerseyRequest;
    private final CompletableFuture<ClientResponse> responseAvailable;
    private final CompletableFuture<?> responseDone;
    private final NettyConnector connector;
    private final NettyHttpRedirectController redirectController;
    private final NettyConnectorProvider.Config.RW requestConfiguration;

    private NettyInputStream nis;
    private ClientResponse jerseyResponse;

    private boolean readTimedOut;
    /**
     * The x-http2-* extension headers the Netty HTTP/2 conversion adds to the converted response
     * for the internal stream routing: they are protocol-internal and must not leak into the client
     * response (see {@code HttpConversionUtil.ExtensionHeaderNames}).
     */
    private static final Set<String> HTTP2_INTERNAL_HEADERS = Set.of(
            "x-http2-stream-id",
            "x-http2-scheme",
            "x-http2-path",
            "x-http2-stream-promise-id",
            "x-http2-stream-dependency-id",
            "x-http2-stream-weight",
            "x-http2-protocol");

    /**
     * Set while an informational response (1xx) was received and the final response is still awaited:
     * the content terminator of the informational response must be ignored too.
     */
    private boolean awaitingFinalResponse;

    /**
     * Whether this request runs over the HTTP/2 conversion pipeline: only then the response head
     * is surfaced to the caller while the stream is still open, and only then the internal
     * x-http2-* conversion headers are filtered from the response.
     */
    private final boolean http2;

    JerseyClientHandler(ClientRequest request, CompletableFuture<ClientResponse> responseAvailable,
                        CompletableFuture<?> responseDone, Set<URI> redirectUriHistory, NettyConnector connector,
                        NettyConnectorProvider.Config.RW requestConfiguration) {
        this(request, responseAvailable, responseDone, redirectUriHistory, connector, requestConfiguration, false);
    }

    JerseyClientHandler(ClientRequest request, CompletableFuture<ClientResponse> responseAvailable,
                        CompletableFuture<?> responseDone, Set<URI> redirectUriHistory, NettyConnector connector,
                        NettyConnectorProvider.Config.RW requestConfiguration, boolean http2) {
        this.redirectUriHistory = redirectUriHistory;
        this.jerseyRequest = request;
        this.responseAvailable = responseAvailable;
        this.responseDone = responseDone;
        this.requestConfiguration = requestConfiguration;
        this.connector = connector;
        this.http2 = http2;
        // Follow redirects by default
        requestConfiguration.followRedirects(jerseyRequest);
        requestConfiguration.maxRedirects(jerseyRequest);

        this.redirectController = requestConfiguration.redirectController(jerseyRequest);
        this.redirectController.init(requestConfiguration);
    }

    @Override
    public void channelReadComplete(ChannelHandlerContext ctx) {
       notifyResponse(ctx);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
       // assert: no-op, if channel is closed after LastHttpContent has been consumed

       if (readTimedOut) {
          responseDone.completeExceptionally(new TimeoutException("Stream closed: read timeout"));
       } else if (jerseyRequest.isCancelled()) {
          responseDone.completeExceptionally(new CancellationException());
       } else {
          responseDone.completeExceptionally(new IOException("Stream closed"));
       }
    }

    /**
     * Attaches the consumed-bytes notification to the entity stream, so the HTTP/2 flow control
     * window updates are granted only as the reader consumes the response bytes: the delivery of
     * the response body is paced by its consumption (backpressure), so the response body cannot
     * accumulate in the client memory beyond the flow control window, no matter how large the
     * response is.
     *
     * @param ctx the channel context of the HTTP/2 conversion pipeline.
     * @param response the translated response head, carrying the internal stream id header.
     * @param nis the entity stream the response body is published into.
     */
    private static void attachFlowControlCallback(final ChannelHandlerContext ctx, final HttpResponse response,
            final NettyInputStream nis) {
        final Integer streamId = response.headers().getInt(
                io.netty.handler.codec.http2.HttpConversionUtil.ExtensionHeaderNames.STREAM_ID.text());
        final io.netty.handler.codec.http2.HttpToHttp2ConnectionHandler connectionHandler =
                ctx.pipeline().get(io.netty.handler.codec.http2.HttpToHttp2ConnectionHandler.class);
        if (streamId == null || connectionHandler == null) {
            return;
        }
        final io.netty.handler.codec.http2.Http2Stream stream = connectionHandler.connection().stream(streamId);
        if (stream == null) {
            return;
        }
        // the abandon of the response resets the stream while the budget allows it (the server
        // drops the remaining body at once), and drains it deprioritized beyond the budget (a
        // reset storm would kill the connection by the peer's frame rate limit)
        nis.setAbandonedCallback(() -> {
            final Http2MultiplexHandler router = ctx.pipeline().get(Http2MultiplexHandler.class);
            if (router != null) {
                router.abandonStream(streamId);
            }
        });
        nis.setConsumedCallback(consumed -> ctx.channel().eventLoop().execute(() -> {
            try {
                connectionHandler.connection().local().flowController().consumeBytes(stream, consumed);
                // the WINDOW_UPDATE frames the flow controller writes are not flushed by the read
                // cycle (this runs asynchronously to it), so the flush is done here explicitly
                ctx.channel().flush();
            } catch (final RuntimeException | Http2Exception e) {
                // the stream may be closed before its remaining buffered bytes were consumed: the
                // window of a closed stream is irrelevant, so the notification is dropped
            }
        }));
    }

    /**
     * Whether the status code is a redirect status that this handler follows (subject to the
     * follow-redirects setting).
     */
    private boolean isFollowedRedirectStatus(final int statusCode) {
        return Boolean.TRUE.equals(requestConfiguration.followRedirects())
                && (statusCode == ResponseStatus.Redirect3xx.MOVED_PERMANENTLY_301.getStatusCode()
                        || statusCode == ResponseStatus.Redirect3xx.FOUND_302.getStatusCode()
                        || statusCode == ResponseStatus.Redirect3xx.SEE_OTHER_303.getStatusCode()
                        || statusCode == ResponseStatus.Redirect3xx.TEMPORARY_REDIRECT_307.getStatusCode()
                        || statusCode == ResponseStatus.Redirect3xx.PERMANENT_REDIRECT_308.getStatusCode());
    }

    protected void notifyResponse(ChannelHandlerContext ctx) {
       if (jerseyResponse != null) {
          if (http2 && !Boolean.TRUE.equals(requestConfiguration.http2EarlyResponse.get())
                  && !responseDone.isDone()) {
              // the classic semantics is opted in (HTTP2_EARLY_RESPONSE=false): the response is
              // surfaced to the caller only when it is fully received, not already when the head
              // is known (this handler is notified on every channelReadComplete, i.e. potentially
              // while the response body is still being received)
              return;
          }
          ClientResponse cr = jerseyResponse;
          jerseyResponse = null;
          int responseStatus = cr.getStatus();
          if (isFollowedRedirectStatus(responseStatus)) {
              String location = cr.getHeaderString(HttpHeaders.LOCATION);
              if (location == null || location.isEmpty()) {
                  responseAvailable.completeExceptionally(new RedirectException(LocalizationMessages.REDIRECT_NO_LOCATION()));
              } else {
                  try {
                      URI newUri = URI.create(location);
                      if (!newUri.isAbsolute()) {
                          final URI originalUri = jerseyRequest.getUri();
                          newUri = new JerseyUriBuilder()
                                  .scheme(originalUri.getScheme())
                                  .userInfo(originalUri.getUserInfo())
                                  .host(originalUri.getHost())
                                  .port(originalUri.getPort())
                                  .uri(location)
                                  .build();
                      }
                      boolean alreadyRequested = !redirectUriHistory.add(newUri);
                      if (alreadyRequested) {
                          // infinite loop detection
                          responseAvailable.completeExceptionally(
                                  new RedirectException(LocalizationMessages.REDIRECT_INFINITE_LOOP()));
                      } else if (redirectUriHistory.size() > requestConfiguration.maxRedirects.get()) {
                          // maximal number of redirection
                          responseAvailable.completeExceptionally(new RedirectException(
                                  LocalizationMessages.REDIRECT_LIMIT_REACHED(requestConfiguration.maxRedirects.get())));
                      } else {
                          ClientRequest newReq = new ClientRequest(jerseyRequest);
                          newReq.setUri(newUri);
                          if (!http2) {
                              // over HTTP/1.1 the followed request gets its own connection, so the
                              // current one is not needed anymore; over HTTP/2 the connection is
                              // multiplexed and shared with the other in-flight requests, so it must
                              // not be closed (the redirect stream is fully received anyway)
                              ctx.close();
                          }
                          if (redirectController.prepareRedirect(newReq, cr)) {
                              final NettyConnector newConnector =
                                      new NettyConnector(newReq.getClient(), connector.clientConfiguration);
                              // the followed response's body streams on the new connector's event loop, so
                              // the connector is closed only when the followed response is fully received
                              // (the completion of its delivery), not already when its head is delivered
                              // (the responseAvailable completion): an early close would truncate a
                              // delayed or long-lived response body
                              final CompletableFuture<?> followedDone = new CompletableFuture<>();
                              followedDone.whenComplete((_r, th) -> newConnector.close());
                              newConnector.execute(newReq, redirectUriHistory,
                                      new CompletableFuture<ClientResponse>() {
                                          @Override
                                          public boolean complete(ClientResponse value) {
                                              return responseAvailable.complete(value);
                                          }

                                          @Override
                                          public boolean completeExceptionally(Throwable ex) {
                                              // the transport and negotiation failures of the
                                              // followed request complete only this future, never
                                              // the followed completion (there is no delivery that
                                              // would complete it), so it is completed here too:
                                              // otherwise the redirect connector's close would
                                              // never run, and its event loop group and executor
                                              // would leak
                                              followedDone.completeExceptionally(ex);
                                              return responseAvailable.completeExceptionally(ex);
                                          }
                                      }, followedDone);
                          } else {
                              responseAvailable.complete(cr);
                          }
                      }
                  } catch (IllegalArgumentException e) {
                      responseAvailable.completeExceptionally(
                              new RedirectException(LocalizationMessages.REDIRECT_ERROR_DETERMINING_LOCATION(location)));
                  }
              }
          } else {
              responseAvailable.complete(cr);
          }
       }
    }

    @Override
    public void channelRead0(ChannelHandlerContext ctx, HttpObject msg) {
        if (jerseyRequest.isCancelled()) {
            responseAvailable.completeExceptionally(new CancellationException());
            return;
        }
        if (msg instanceof HttpResponse) {
            onResponseHead(ctx, (HttpResponse) msg);
        }
        if (msg instanceof HttpContent) {
            onContent(ctx, (HttpContent) msg);
        }
    }

    /**
     * Whether this request's response is surfaced to the caller as soon as its head is known (the
     * HTTP/2 early response surfacing; over HTTP/1.1 this is always {@code false}, as the handler
     * itself is notified per channelReadComplete there). The multiplexing router asks for this to
     * decide the flow control of the stream's content chunks.
     *
     * @return whether the response is surfaced early.
     */
    /* package */ boolean isSurfacedEarly() {
        return http2 && jerseyResponse != null && responseAvailable.isDone() && !responseAvailable.isCompletedExceptionally();
    }

    /**
     * Fails the request, e.g. because its stream was reset or invalidated by a GOAWAY: the
     * invocation must not wait for the read timeout, as the server will never respond.
     *
     * @param cause the failure.
     */
    /* package */ void fail(final Throwable cause) {
        responseDone.completeExceptionally(cause);
    }

    /**
     * The response head of this request arrived. Over HTTP/1.1 this is called by
     * {@link #channelRead0}; over the multiplexed HTTP/2 it is called by the stream router.
     *
     * @param ctx the channel context (shared by all the streams of the connection).
     * @param response the translated response head.
     */
    /* package */ void onResponseHead(final ChannelHandlerContext ctx, final HttpResponse response) {
        {
            final int statusCode = response.status().code();
            if (statusCode >= 100 && statusCode < 200 && statusCode != 101) {
                // an informational response (e.g. 100 Continue or 103 Early Hints) only precedes the final
                // response: it must not complete the request, the final response is awaited instead.
                // The 101 Switching Protocols is excluded: it does not precede a final response, but ends
                // the HTTP exchange itself, so it has to be surfaced to the caller as it is.
                awaitingFinalResponse = true;
                return;
            }
            // the final response arrived: the informational response and its content terminator are done
            awaitingFinalResponse = false;
            jerseyResponse = new ClientResponse(new Response.StatusType() {
                @Override
                public int getStatusCode() {
                    return response.status().code();
                }

                @Override
                public Response.Status.Family getFamily() {
                    return Response.Status.Family.familyOf(response.status().code());
                }

                @Override
                public String getReasonPhrase() {
                    return response.status().reasonPhrase();
                }
            }, jerseyRequest);

            for (Map.Entry<String, String> entry : response.headers().entries()) {
                // over HTTP/2, the conversion adds the internal x-http2-* extension headers (stream id,
                // weight, ...) to the converted response: they are protocol-internal routing details and
                // must not leak into the client response. Only the known internal names are filtered,
                // and only on the HTTP/2 conversion pipeline, so a server-provided header that merely
                // starts with x-http2- is kept, and the HTTP/1.1 responses are not filtered at all.
                if (!http2 || !HTTP2_INTERNAL_HEADERS.contains(entry.getKey().toLowerCase())) {
                    jerseyResponse.getHeaders().add(entry.getKey(), entry.getValue());
                }
            }

            // request entity handling.
            nis = new NettyInputStream();
            responseDone.whenComplete((_r, th) -> nis.complete(th));

            jerseyResponse.setEntityStream(nis);

            if (http2) {
                final boolean surfacedEarly = !isFollowedRedirectStatus(statusCode)
                        && Boolean.TRUE.equals(requestConfiguration.http2EarlyResponse.get());
                if (surfacedEarly) {
                    // the surfacing decision doubles as the flow control decision: the caller reads
                    // the entity stream while it is delivered exactly when the response is surfaced
                    // early, so the HTTP/2 window updates may be deferred until the reader consumed
                    // the bytes (backpressure); otherwise the caller waits for the completed
                    // response, so the window updates must be granted immediately as the bytes
                    // arrive (the multiplexing router decides that per stream)
                    attachFlowControlCallback(ctx, response, nis);
                    // the HTTP/2 translation is incremental: the response body is published into the
                    // entity stream while it arrives, so the response is surfaced to the caller as
                    // soon as the head is known, instead of waiting for END_STREAM (server-sent
                    // events, incremental downloads). Responses that may be followed as a redirect
                    // stay buffered, because the redirect decision needs the completed response. The
                    // early surfacing is the HTTP/2 default, but it is opt-out-able
                    // (HTTP2_EARLY_RESPONSE), as it changes the failure semantics: a failure of the
                    // body delivery is then reported while reading the entity stream, not by the
                    // invocation itself.
                    responseAvailable.complete(jerseyResponse);
                }
            }
        }
    }

    /**
     * One content chunk of this request's response arrived. Over HTTP/1.1 this is called by
     * {@link #channelRead0}; over the multiplexed HTTP/2 it is called by the stream router (the
     * buffer is already retained for the entity stream).
     *
     * @param ctx the channel context (shared by all the streams of the connection).
     * @param content the content chunk buffer, its ownership is transferred.
     */
    /* package */ void onContent(final ChannelHandlerContext ctx, final ByteBuf content) {
        {
            if (awaitingFinalResponse) {
                // the content terminator of the informational response (a 1xx response carries an empty
                // LastHttpContent in the HTTP/1.1 decoding) must not complete the request either
                content.release();
                return;
            }

            if (content.isReadable()) {
                if (nis == null) {
                    nis = new NettyInputStream();
                }
                nis.publish(content);
            } else {
                content.release();
            }
        }
    }

    /**
     * The end of this request's response arrived (the END_STREAM over HTTP/2, or the
     * LastHttpContent over HTTP/1.1).
     *
     * @param ctx the channel context (shared by all the streams of the connection).
     */
    /* package */ void onLastContent(final ChannelHandlerContext ctx) {
        responseDone.complete(null);
        notifyResponse(ctx);
    }

    /**
     * One content chunk arrived through the HTTP/1.1 pipeline (the buffer ownership stays with the
     * pipeline, so it is retained here).
     */
    private void onContent(final ChannelHandlerContext ctx, final HttpContent httpContent) {
        {
            if (awaitingFinalResponse) {
                // the content terminator of the informational response (a 1xx response carries an empty
                // LastHttpContent in the HTTP/1.1 decoding) must not complete the request either
                return;
            }

            ByteBuf content = httpContent.content();

            if (content.isReadable()) {
                content.retain();
                if (nis == null) {
                    nis = new NettyInputStream();
                }
                nis.publish(content);
            }

            if (httpContent instanceof LastHttpContent) {
                responseDone.complete(null);
                notifyResponse(ctx);
            }
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, final Throwable cause) {
        responseDone.completeExceptionally(cause);
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
       if (evt instanceof IdleStateEvent) {
          readTimedOut = true;
          ctx.close();
       } else {
           super.userEventTriggered(ctx, evt);
       }
    }

    /* package */ static class ProxyHeaders implements Predicate<String> {
        static final ProxyHeaders INSTANCE = new ProxyHeaders();
        private static final String HOST = HttpHeaders.HOST.toLowerCase(Locale.ROOT);
        private static final String FORWARDED = HttpHeaders.FORWARDED.toLowerCase(Locale.ROOT);

        @Override
        public boolean test(String headerName) {
            String lowName = headerName.toLowerCase(Locale.ROOT);
            return lowName.startsWith("proxy-") || lowName.equals(HOST) || lowName.equals(FORWARDED);
        }
    }
}
