# HTTP/2 Multiplexing Benchmark

Measures whether the Jersey Netty connector's HTTP/2 multiplexing actually pays off:
10,000 concurrent requests over **one** HTTP/2 session versus a plain HTTP/1.1 session,
each protocol under load for a configurable duration (an hour in the reference run).

## What It Is For

PR #5 added HTTP/2 multiplexing to the Netty connector: many concurrent requests share
one connection as concurrent streams, instead of the connection pool handing every
connection to exactly one request at a time. This benchmark proves the claim on a real
JAX-RS stack (Grizzly server + Jersey client) and reports the achievable request rate
per protocol, along with a strict zero-error criterion: **every single response is
validated, and a single failure fails the test**.

## How It Works

- **Server** (`Server.java`): a standalone Grizzly HTTP/2 server serving a JAX-RS
  resource that answers `GET /time` with the current time as a string. Both the
  HTTP/2 (h2c prior knowledge + HTTP/1.1 upgrade) and the plain HTTP/1.1 are served on
  the same port. Request processing runs on virtual threads.
- **Client** (`Bench.java`): a Jersey client using the **Netty connector** from this
  repository. It fires 10,000 parallel request loops on virtual threads (one loop per
  thread, each thread sends requests back-to-back until the benchmark time is up),
  validates every response body against a time-format pattern, and samples the
  request rate, error count, and connection census every 10 seconds.

## Specialties (And Why)

- **Warmup phase**: 100 sequential requests before the load, so the server's HTTP/2
  settings (the stream capacity announcement) settle and the JIT warms up. Without
  this, the first burst of cold connections would measure the connection setup, not
  the steady-state multiplexing.
- **Unlimited keep-alive on the server** (`KeepAlive.setMaxRequestsCount(MAX_VALUE)`):
  Grizzly's default closes an HTTP/1.1 connection after 256 requests, which would
  fail the HTTP/1.1 run with `Stream closed` errors. The fair comparison lets both
  sessions live for the whole run, as HTTP/2 does natively.
- **High stream capacity** (`Http2Configuration.maxConcurrentStreams(100,000)`):
  the server must announce a capacity that admits the 10,000 concurrent streams,
  otherwise the client's capacity gate would open further connections and the test
  would measure the pool, not the multiplexing.
- **HTTP/1.1 sequential mode** (`serial` argument): HTTP/1.1 has no pipelining, so a
  single session processes exactly one request at a time. The benchmark models this
  with a lock in front of the connection - the 10,000 parallel threads queue up and
  the session serves them strictly one-by-one. This is the fair single-session
  comparison: HTTP/2's multiplexing is exactly the mechanism that lifts this limit.
- **Connection census**: every window prints the count of established and TIME_WAIT
  sockets, so the multiplexing claim is verifiable at a glance: HTTP/2 stays at 1-2
  connections for the full hour, while the same load on HTTP/1.1 (without the
  sequential mode) opens thousands.
- **Zero-error criterion**: every response is checked for status 200 and a valid
  time body. The process exits with code 2 on the first error, and prints the first
  error's stack trace - a single failure fails the whole run.

## How To Run

Prerequisite: the Netty connector is installed in the local repository:

```bash
mvn -f connectors/netty-connector install -DskipTests
```

Then start the server (keep it running in its own terminal):

```bash
mvn -f bench/http2-multiplex-benchmark exec:java -Dexec.mainClass=bench.Server -Dexec.args=8025
```

In another terminal, run the client - HTTP/2 first, then the HTTP/1.1 comparison:

```bash
# HTTP/2 multiplexing: 10,000 parallel requests over one session, for one hour
mvn -f bench/http2-multiplex-benchmark exec:java \
  -Dexec.mainClass=bench.Bench \
  -Dexec.args='true 10000 3600 http://localhost:8025/time'

# HTTP/1.1 sequential: the same load, one request at a time over one session
mvn -f bench/http2-multiplex-benchmark exec:java \
  -Dexec.mainClass=bench.Bench \
  -Dexec.args='false 10000 3600 http://localhost:8025/time serial'
```

The `exec.args` are: `<http2 true|false> <parallel threads> <duration in seconds> <url> [serial]`.

## How To Read The Results

Every 10 seconds the benchmark prints a window line:

```
BENCH WINDOW 14327 req/s (total=7302475, errors=0, established=2, timewait=0)
```

- `req/s`: the request rate of the last 10-second window.
- `total`: the accumulated valid responses since the load started.
- `errors`: the accumulated failures (wrong status, wrong body, or transport error).
  **Must stay 0 for the whole run**, otherwise the test has failed.
- `established` / `timewait`: the connection census - the proof of the multiplexing.
  HTTP/2 stays at 1-2 established with no TIME_WAIT churn; HTTP/1.1 without the
  serial mode opens thousands.

At the end the benchmark prints the summary line and exits:

```
BENCH RESULT http2=true rate=14312 req/s total=51583844 errors=0 firstError=null
```

- `rate`: the average request rate over the whole run.
- `total`: the total number of validated responses.
- `errors=0`: the zero-error criterion passed.
- `firstError`: the first failure, or `null` if none - any value here fails the test.

**Reference results** (single machine, loopback, one hour per protocol):

| Protocol  | avg rate | median | total responses | errors | connections |
|-----------|----------|---------|-----------------|--------|-------------|
| HTTP/2    | 14,312/s | 14,366/s | 51,583,844    | **0**  | 1-2         |
| HTTP/1.1  | 9,649/s  | 9,677/s  | 34,746,232    | **0**  | 2 (serial)  |

HTTP/2 multiplexing delivers **+48% throughput** over the sequential HTTP/1.1 session
while carrying the 10,000-way concurrency on a single connection.
