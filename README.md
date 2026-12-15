# logstash-hub

[![Java CI status on main](https://github.com/Logstash-Next/logstash-hub/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Logstash-Next/logstash-hub/actions/workflows/ci.yml)

Lightweight log receiver and SSE streaming hub.

## Requirements

Java 25 or later is required to build and run the application.

## Build

```bash
./mvnw clean package
```

Run `./mvnw clean verify` to run the unit tests and enforce the same coverage check as CI.
Project-wide line coverage must be at least 80%. Open `target/site/jacoco/index.html` for the coverage breakdown.

## Run

```bash
java -jar --enable-native-access=io.netty.common target/logstash-hub-1.0-SNAPSHOT.jar
```

The JAR manifest main class is `org.n2elg.log.LogstashHub`.

## Configuration

Configuration format is TOML.

The application loads config in this order:

1. `application.toml` in the current working directory (outside config)
2. bundled classpath resource `application.toml` (default)

### Example `application.toml`

```toml
[receiver]
port = 38787
socketBacklog = 1024
socketSendBuffSize = 2097152
socketReceiveBuffSize = 2097152
dispatcherStrategy = "RANDOM"
freeMsgAsyncQueueSize = 2097152
logDispatcherQueueSize = 65536

[sseServer]
port = 30081
maxConcurrentLogStreams = 65536

[log]
logPath = "/var/logs/logstash-hub/"
maxSingleLogSize = "2 GB"
maxAccumulatedLogSize = "20 GB"
maxLastModified = "P60D"
maxCountOfCompressedPerHour = 16
```

### Field Mapping

- `[receiver]` -> `LogRecieverConfiguration`
- `[sseServer]` -> `SSEConfiguration`
- `[log]` -> `Log4j2Configuration`

## License

logstash-hub is licensed under the GNU General Public License, version 3 only
(`GPL-3.0-only`). See [LICENSE](LICENSE) for the full terms.

Commercial use is allowed. Distributing the software, including modified versions,
requires compliance with GPLv3, including its corresponding-source and copyleft
requirements. Merely running the software as a network service does not trigger
a source-disclosure requirement under GPLv3.

Third-party components remain subject to their respective licenses.
