# Testing

## Prerequisites

- Java 17+
- Maven 3.8+
- Docker (for integration tests only)

## Unit Tests

Unit tests live in `core` and the six `*-tests` modules that run the shared test suite against each Spark/Scala combination. They use mocks and do not require Docker. The `spark35_2.12` artifact module compiles the connector sources against Spark 3.5 with Scala 2.12; `spark35_2.12-tests` runs the shared unit suite for that combination. Likewise the `spark42` and `spark43` modules compile the `spark41` sources against Spark 4.2 and 4.3, and `spark42-tests` / `spark43-tests` run the shared suite there. The shared unit suite (more than 2,500 tests across core and the six Spark combinations) covers option parsing and validation, source schema and row mapping, AMQP property coercions, offset JSON round-trip, tail and timestamp offset resolution, admission control and read limits, split-offset merge, push-to-pull queue bridge, sink confirm tracking and routing, and Spark 4.1+ real-time mode.

```bash
mvn verify -pl core,spark35-tests,spark35_2.12-tests,spark40-tests,spark41-tests,spark42-tests,spark43-tests -am
```

## Mutation Testing (PIT)

Mutation testing is configured in the `spark35-tests`, `spark35_2.12-tests`, `spark40-tests`, `spark41-tests`, `spark42-tests`, and `spark43-tests` modules
to exercise the shared unit test suite against each Spark version.

```bash
mvn -pl spark35-tests -am org.pitest:pitest-maven:mutationCoverage
```

```bash
mvn -pl spark35_2.12-tests -am org.pitest:pitest-maven:mutationCoverage
```

```bash
mvn -pl spark40-tests -am org.pitest:pitest-maven:mutationCoverage
```

```bash
mvn -pl spark41-tests -am org.pitest:pitest-maven:mutationCoverage
```

```bash
mvn -pl spark42-tests -am org.pitest:pitest-maven:mutationCoverage
```

```bash
mvn -pl spark43-tests -am org.pitest:pitest-maven:mutationCoverage
```

## Integration Tests

Integration tests live in the `it-tests` module. They use [Testcontainers](https://java.testcontainers.org/) to run RabbitMQ in Docker with the stream plugin enabled.

### Running

By default, integration tests run against Spark 4.3:

```bash
mvn verify -pl it-tests -am
```

Use a profile to run against a specific Spark version:

```bash
# Spark 3.5 (Scala 2.13)
mvn verify -pl it-tests -am -Pspark35

# Spark 3.5 (Scala 2.12)
mvn verify -pl it-tests -am -Pspark35-scala212

# Spark 4.0
mvn verify -pl it-tests -am -Pspark40

# Spark 4.1
mvn verify -pl it-tests -am -Pspark41

# Spark 4.2
mvn verify -pl it-tests -am -Pspark42

# Spark 4.3 (default, profile optional)
mvn verify -pl it-tests -am -Pspark43
```

Run a subset of integration tests:

```bash
mvn verify -pl it-tests -am -Dit.test=BatchReadIT,SuperStreamIT
```

### Docker configuration

Testcontainers discovers Docker automatically. If Docker is not available, tests are **skipped** (not failed) via `@Testcontainers(disabledWithoutDocker = true)`.

On macOS with Docker Desktop, if the default socket at `/var/run/docker.sock` does not exist, set `DOCKER_HOST` to point to the actual socket:

```bash
export DOCKER_HOST=unix://$HOME/.docker/run/docker.sock
```

Alternatively, enable "Allow the default Docker socket to be used" in Docker Desktop settings.

### What the integration tests cover

| Class | Tests |
|-------|-------|
| `BatchReadIT` | Batch reads: all messages, empty stream, offset ranges, content, metadata fields, monotonic offsets, minPartitions, failOnDataLoss, non-existent stream, environment pool reuse |
| `BatchWriteIT` | Batch writes: write and read back, application properties, round-trip via connector |
| `StreamingIT` | Structured Streaming: Trigger.AvailableNow, maxRecordsPerTrigger, streaming write, checkpoint resume, server-side offset tracking, broker offset recovery |
| `SuperStreamIT` | Superstreams: batch read across partitions, batch write with routing, routing_key column, streaming write, partition stream names, failOnDataLoss with deleted partitions |
| `RealTimeModeIT` | Spark 4.1 real-time reads: lifecycle, offsets, lag metrics, timeout and close behavior |
| `BugsReproIT` | Regression scenarios for checkpointing, retention, SAC, compression, offset tracking, and delayed admission control |

## Running All Tests

```bash
mvn verify
```
