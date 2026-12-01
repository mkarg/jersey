package bench;

import java.net.URI;
import java.time.LocalTime;
import java.util.concurrent.Executors;

import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;

import org.glassfish.grizzly.http.server.HttpServer;
import org.glassfish.grizzly.http.server.NetworkListener;
import org.glassfish.grizzly.http2.Http2AddOn;
import org.glassfish.jersey.grizzly2.httpserver.GrizzlyHttpServerFactory;
import org.glassfish.jersey.server.ResourceConfig;

public class Server {

    @Path("time")
    public static class TimeResource {

        @GET
        @Produces(MediaType.TEXT_PLAIN)
        public String time() {
            return LocalTime.now().toString();
        }
    }

    public static void main(final String[] args) throws Exception {
        final ResourceConfig rc = new ResourceConfig(TimeResource.class);
        final HttpServer server = GrizzlyHttpServerFactory
                .createHttpServer(URI.create("http://0.0.0.0:" + args[0] + "/"), rc, false);
        final NetworkListener listener = server.getListener("grizzly");
        // HTTP/2 over cleartext (h2c): the prior knowledge and the HTTP/1.1 upgrade are both served
        listener.registerAddOn(new Http2AddOn(org.glassfish.grizzly.http2.Http2Configuration.builder()
                .maxConcurrentStreams(100_000).build()));
        // the fair session comparison: the HTTP/2 connection lives unlimited, so the HTTP/1.1
        // session must not be closed by a request count cap either (Grizzly's default closes it
        // after 256 requests), otherwise the HTTP/1.1 run measures the server's churn, not the
        // protocol
        listener.getKeepAlive().setMaxRequestsCount(Integer.MAX_VALUE);
        // the request processing runs on virtual threads
        listener.getTransport().setWorkerThreadPool(Executors.newVirtualThreadPerTaskExecutor());
        server.start();
        // the connection census: the proof of the multiplexing is the count of the accepted
        // connections under load (the probe counts every accept, cumulatively)
        final java.util.concurrent.atomic.AtomicLong accepted = new java.util.concurrent.atomic.AtomicLong();
        server.getListener("grizzly").getTransport().getConnectionMonitoringConfig().addProbes(
                new org.glassfish.grizzly.ConnectionProbe() {
                    @Override
                    public void onIOEventEnableEvent(final org.glassfish.grizzly.Connection connection,
                            final org.glassfish.grizzly.IOEvent ioEvent) {
                    }

                    @Override
                    public void onIOEventDisableEvent(final org.glassfish.grizzly.Connection connection,
                            final org.glassfish.grizzly.IOEvent ioEvent) {
                    }

                    @Override
                    public void onIOEventReadyEvent(final org.glassfish.grizzly.Connection connection,
                            final org.glassfish.grizzly.IOEvent ioEvent) {
                    }

                    @Override
                    public void onBindEvent(final org.glassfish.grizzly.Connection connection) {
                    }

                    @Override
                    public void onAcceptEvent(final org.glassfish.grizzly.Connection serverConnection,
                            final org.glassfish.grizzly.Connection clientConnection) {
                        accepted.incrementAndGet();
                    }

                    @Override
                    public void onConnectEvent(final org.glassfish.grizzly.Connection connection) {
                    }

                    @Override
                    public void onReadEvent(final org.glassfish.grizzly.Connection connection,
                            final org.glassfish.grizzly.Buffer buffer, final int size) {
                    }

                    @Override
                    public void onWriteEvent(final org.glassfish.grizzly.Connection connection,
                            final org.glassfish.grizzly.Buffer buffer, final long size) {
                    }

                    @Override
                    public void onErrorEvent(final org.glassfish.grizzly.Connection connection,
                            final Throwable error) {
                    }

                    @Override
                    public void onCloseEvent(final org.glassfish.grizzly.Connection connection) {
                    }
                });
        System.out.println("SERVER READY on port " + args[0]);
        final Thread census = new Thread(() -> {
            while (true) {
                try {
                    Thread.sleep(5_000);
                    System.out.println("SERVER ACCEPTED " + accepted.get());
                } catch (final Throwable t) {
                    return;
                }
            }
        });
        census.setDaemon(true);
        census.start();
        Thread.currentThread().join();
    }
}
