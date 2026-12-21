# logstash-hub

[![Java CI status on main](https://github.com/Logstash-Next/logstash-hub/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Logstash-Next/logstash-hub/actions/workflows/ci.yml)

Lightweight log receiver and SSE streaming hub built on Netty 4.2, Jackson 3, JCTools, and Log4j2 (async via LMAX Disruptor).

## Business Flow

```text
+----------------------------------------------------------------------------------+
|                             1. STARTUP (LogstashHub)                             |
+----------------------------------------------------------------------------------+
  ConfigurationLoader (./application.toml or classpath)
          |
          v
  Load HUB_PROFILE & set Log4j2 system properties
          |
          +----------------------------------------+
          |                                        |
          v                                        v
  LogReceiverEntry (:38787)                LogStashWebServer (:30081)
  (io_uring/epoll/kqueue/NIO)              (io_uring/epoll/kqueue/NIO)


+----------------------------------------------------------------------------------+
|                      2. LOG INGESTION (TCP Pipeline :38787)                      |
+----------------------------------------------------------------------------------+
  [Log Producers]
          |  TCP (optional TLS / mTLS)
          v
  +-------------------------------+
  | ReadTimeoutHandler (optional) |
  +-------------------------------+
          |
          v
  +-------------------------------+
  | SslHandler (OpenSSL / JDK)    |  (optional)
  +-------------------------------+
          |
          v
  +-------------------------------+  async release   +-----------------------------+
  | LogFrameHandler               | - - - - - - - -> | FreeMsgAsyncExecutor        |
  | (incremental JSON framing)    |                  +-----------------------------+
  +-------------------------------+
          |  complete JSON payload
          v
  +-------------------------------+ uncaught errors  +-----------------------------+
  | LogMsgDispatcherHandler       | - - - - - - - -> | LogReceiverExceptionHandler |
  +-------------------------------+                  +-----------------------------+
          |
          +----------------------------------------+
          | Path A: disk                           | Path B: real-time SSE
          v                                        v
+-----------------------------------+  +-------------------------------------------+
|   3A. ASYNC DISK PERSISTENCE      |  |   3B. REAL-TIME SSE STREAMING (:30081)    |
+-----------------------------------+  +-------------------------------------------+
| ConsolidationLogDispatcher        |  | SseStreamPublisher                        |
| (RANDOM / ROUND_ROBIN / HASH)     |  | (ChannelGroup: sse-channels)              |
|          |                        |  |        ^                 ^                |
|          v                        |  |        | add / remove    | : heartbeat    |
| JCTools MPSC Queue                |  |        | on close        | (15s idle)     |
| (one per DiskWriter)              |  |  LogStreamHandler   [SSE-Heartbeater]     |
|          |                        |  |        ^                                  |
|          v                        |  |        | GET /sse/logstream               |
| LogDiskTransmitter                |  |  NettyWebContainer --> AuthHandler (stub) |
| (Jackson 3 -> LogstashEvent)      |  |        ^               POST /sse/auth     |
|          |                        |  |        |                                  |
|          v                        |  |  SimpleAuthenticationInterceptor (WIP)    |
| Log4j2 Async Logger               |  |        ^                                  |
| (org.n2elg.log.logstash.writer)   |  |        | HttpServerCodec / Aggregator     |
|          |                        |  |        | / ChunkedWriteHandler            |
|          v                        |  |        v                                  |
| ServicesLogAppender               |  |  [SSE / HTTP Clients]                     |
| (Hub.log + gzip rollover)         |  |                                           |
+-----------------------------------+  +-------------------------------------------+
```

*Note: `AuthHandler` denotes `AuthenticationHandler` in `org.n2elg.log.web.handlers`.*

## Requirements

Java 25 or later is required to build and run the application.

## Build

```bash
./mvnw clean package
```

On Windows, use `mvnw.cmd` instead of `./mvnw`.

Run `./mvnw clean verify` to run the unit tests and enforce the same checks as CI:
- Dependency convergence check via `maven-enforcer-plugin` (including test dependencies, excluding `provided`).
- Minimum 80% project-wide line coverage via JaCoCo. Open `target/site/jacoco/index.html` for the coverage breakdown.

## Run

```bash
java -jar --enable-native-access=io.netty.common target/logstash-hub-1.0-SNAPSHOT.jar
```

The JAR manifest main class is `org.n2elg.log.LogstashHub`.

### Environment Variables & System Properties

| Name | Description | Default |
|---|---|---|
| `HUB_PROFILE` | Logged runtime profile (env var or `-DHUB_PROFILE=...`) | `default` |
| `LOG_FOLDER` | Directory for application self-logs (`LogstashHubFileAppender`) | `logs` |
| `LOG_NAME` | Base file name for application self-logs | `logstash-hub` |

## HTTP / SSE Endpoints

Served on `[sseServer].port` (default `30081`):

| Method | Path | Handler | Status |
|---|---|---|---|
| `GET` | `/sse/logstream` | `LogStreamHandler` / `SseStreamPublisher` | Streams `text/event-stream;charset=UTF-8` log events (`event: logevent`) with `retry: 15000`, `event: connected`, and idle `: heartbeat` comments |
| `POST` | `/sse/auth` | `AuthenticationHandler` | In progress (stub) |

## Configuration

Configuration format is TOML.

The application loads config in this order:

1. `application.toml` in the current working directory (outside config)
2. bundled classpath resource `application.toml` (default)

### Example `application.toml`

Matches the bundled [`src/main/resources/application.toml`](src/main/resources/application.toml):

```toml
[receiver]
port = 38787
socketBacklog = 1024
socketSendBuffSize = 262144 # 256 KB
socketReceiveBuffSize = 262144 # 256 KB
# 1.RANDOM 2.ROUND_ROBIN 3.HASH
dispatcherStrategy = "RANDOM"
freeMsgAsyncQueueSize = 2097152 # 2^21
logDispatcherQueueSize = 65536
readTimeoutSeconds = 300
tlsEnabled = false
# tlsCertChainPath = ""
# tlsPrivateKeyPath = ""
# tlsPrivateKeyPassword = ""
# tlsTrustCertChainPath = ""
# tlsRequireClientAuth = false

[sseServer]
port = 30081
maxConcurrentLogStreams = 65536

[log]
logPath = "logs/logstash-hub/"
maxSingleLogSize = "2 GB"
maxAccumulatedLogSize = "20 GB"
# ISO-8601 Durations
maxLastModified = "P60D"
maxCountOfCompressedPerHour = 16
```

### Field Mapping

- `[receiver]` -> `LogRecieverConfiguration`
  - `port`, `socketBacklog`, `socketSendBuffSize`, `socketReceiveBuffSize`: TCP server socket options.
  - `dispatcherStrategy`: `RANDOM`, `ROUND_ROBIN`, or `HASH` (`DispatcherStrategy`).
  - `freeMsgAsyncQueueSize`, `logDispatcherQueueSize`: queue capacities for async buffer release and per-writer MPSC queues.
  - `readTimeoutSeconds`: idle read timeout on receiver connections (`<= 0` disables `ReadTimeoutHandler`).
  - `tlsEnabled`, `tlsCertChainPath`, `tlsPrivateKeyPath`, `tlsPrivateKeyPassword`: server TLS configuration (cert chain and private key are required when `tlsEnabled = true`).
  - `tlsTrustCertChainPath`, `tlsRequireClientAuth`: optional mTLS trust store and client authentication mode (`REQUIRE` when `true`, `OPTIONAL` when `false`).
- `[sseServer]` -> `SSEConfiguration`
  - `port`, `maxConcurrentLogStreams`.
- `[log]` -> `Log4j2Configuration`
  - Mapped to Log4j2 system properties (`CON_LOG_PATH`, `SRV_LOG_SIZE`, `ACC_FILE_SIZE`, `LAST_MODIFY`, `COM_COUNT_PER_H`) for `ServicesLogAppender`.

## License

logstash-hub is licensed under the GNU General Public License, version 3 only
(`GPL-3.0-only`). See [LICENSE](LICENSE) for the full terms.

Commercial use is allowed. Distributing the software, including modified versions,
requires compliance with GPLv3, including its corresponding-source and copyleft
requirements. Merely running the software as a network service does not trigger
a source-disclosure requirement under GPLv3.

Third-party components remain subject to their respective licenses.
