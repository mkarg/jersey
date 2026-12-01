package bench;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

import jakarta.ws.rs.client.Client;
import jakarta.ws.rs.client.ClientBuilder;
import jakarta.ws.rs.client.WebTarget;
import jakarta.ws.rs.core.Response;

import org.glassfish.jersey.client.ClientConfig;
import org.glassfish.jersey.client.ClientProperties;
import org.glassfish.jersey.netty.connector.NettyClientProperties;
import org.glassfish.jersey.netty.connector.NettyConnectorProvider;

public class Bench {

    private static final Pattern TIME = Pattern.compile("\\d{2}:\\d{2}:\\d{2}(\\.\\d+)?");

    public static void main(final String[] args) throws Exception {
        final boolean http2 = Boolean.parseBoolean(args[0]);
        final int parallelism = Integer.parseInt(args[1]);
        final long durationSec = Long.parseLong(args[2]);
        final String url = args[3];
        // the single-session HTTP/1.1 mode: the HTTP/1.1 session is inherently sequential (one
        // request at a time, no pipelining), so the load of parallel threads queues in front of the
        // one connection, which is exactly the sequential manner the HTTP/2 multiplexing lifts
        final boolean serial = args.length > 4 && "serial".equals(args[4]);
        final Object serialLock = new Object();

        final ClientConfig cc = new ClientConfig();
        cc.connectorProvider(new NettyConnectorProvider());
        if (http2) {
            cc.property(NettyClientProperties.ENABLE_HTTP2, Boolean.TRUE);
        }
        // bounded connect/read timeouts, so an infrastructure stall surfaces as an error
        // instead of hanging the benchmark silently
        cc.property(ClientProperties.CONNECT_TIMEOUT, 10_000);
        cc.property(ClientProperties.READ_TIMEOUT, 10_000);
        final Client client = ClientBuilder.newClient(cc);
        final WebTarget target = client.target(url);

        // the warmup: sequential requests until the server's settings are settled (the stream
        // capacity) and the JIT is warm, so the parallel phase measures the steady state
        for (int i = 0; i < 100; i++) {
            try (Response r = target.request().get()) {
                if (r.getStatus() != 200 || !TIME.matcher(r.readEntity(String.class)).matches()) {
                    System.out.printf("BENCH WARMUP FAILED status=%d%n", r.getStatus());
                    System.exit(2);
                }
            } catch (final Throwable t) {
                System.out.println("BENCH WARMUP FAILED " + t);
                System.exit(2);
            }
        }
        System.out.println("BENCH WARMUP DONE");

        final AtomicBoolean run = new AtomicBoolean(true);
        final AtomicLong requests = new AtomicLong();
        final AtomicLong errors = new AtomicLong();
        final AtomicReference<String> firstError = new AtomicReference<>();

        // the load: the given parallelism of virtual threads, each looping GET requests until the
        // benchmark duration is over; every response is validated (a real time string, not an
        // exception or an error response)
        final Thread[] threads = new Thread[parallelism];
        for (int i = 0; i < parallelism; i++) {
            threads[i] = Thread.ofVirtual().unstarted(() -> {
                while (run.get()) {
                    try {
                        if (serial) {
                            // the single-session HTTP/1.1: exactly one request at a time over the
                            // one connection (the connection pool keeps it alive between them)
                            synchronized (serialLock) {
                                try (Response r = target.request().get()) {
                                    final String body = r.readEntity(String.class);
                                    if (r.getStatus() != 200 || !TIME.matcher(body).matches()) {
                                        firstError.compareAndSet(null,
                                                "status=" + r.getStatus() + " body=" + body);
                                        errors.incrementAndGet();
                                    } else {
                                        requests.incrementAndGet();
                                    }
                                }
                            }
                            continue;
                        }
                        try (Response r = target.request().get()) {
                            final String body = r.readEntity(String.class);
                            if (r.getStatus() != 200 || !TIME.matcher(body).matches()) {
                                final String detail = "status=" + r.getStatus() + " body=" + body;
                                firstError.compareAndSet(null, detail);
                                errors.incrementAndGet();
                            } else {
                                requests.incrementAndGet();
                            }
                        }
                    } catch (final Throwable t) {
                        final boolean first = firstError.compareAndSet(null, String.valueOf(t));
                        if (first) {
                            t.printStackTrace(System.out);
                        }
                        errors.incrementAndGet();
                    }
                }
            });
        }
        for (final Thread t : threads) {
            t.start();
        }

        // the sampling: per-10-second request rate, plus the final aggregate
        final long start = System.nanoTime();
        long lastCount = 0;
        long lastTime = start;
        System.out.println("BENCH START http2=" + http2 + " parallelism=" + parallelism
                + " durationSec=" + durationSec + " serial=" + serial);
        while (Duration.ofNanos(System.nanoTime() - start).getSeconds() < durationSec) {
            Thread.sleep(10_000);
            final long now = System.nanoTime();
            final long count = requests.get();
            final double windowRate = (count - lastCount) * 1e9 / (now - lastTime);
            int established = 0;
            int timewait = 0;
            try {
                for (final String f : java.util.List.of("/proc/net/tcp", "/proc/net/tcp6")) {
                    try {
                        final java.util.List<String> lines =
                                java.nio.file.Files.readAllLines(java.nio.file.Path.of(f));
                        for (int i = 1; i < lines.size(); i++) {
                            final String[] parts = lines.get(i).trim().split("\\s+");
                            if (parts[1].endsWith(":1F59") || parts[2].endsWith(":1F59")) {
                                if ("01".equals(parts[3])) {
                                    established++;
                                } else if ("06".equals(parts[3])) {
                                    timewait++;
                                }
                            }
                        }
                    } catch (final Exception ignore) {
                        // the census is best effort
                    }
                }
            } catch (final Throwable ignore) {
                // the census is best effort
            }
            System.out.printf("BENCH WINDOW %.0f req/s (total=%d, errors=%d, established=%d, timewait=%d)%n",
                    windowRate, count, errors.get(), established, timewait);
            lastCount = count;
            lastTime = now;
        }
        run.set(false);
        for (final Thread t : threads) {
            t.join();
        }
        final long total = requests.get();
        final double rate = total * 1e9 / (System.nanoTime() - start);
        System.out.printf("BENCH RESULT http2=%b rate=%.0f req/s total=%d errors=%d firstError=%s%n",
                http2, rate, total, errors.get(), firstError.get());
        client.close();
        System.exit(errors.get() == 0 ? 0 : 2);
    }
}
