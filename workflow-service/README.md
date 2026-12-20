# EventFlow workflow service

EventFlow extends the upstream team's C++ event log with a Java 21 expense workflow. It uses the upstream gRPC and on-disk record contracts. See the [architecture decision](docs/architecture.md) and [verification results](docs/test-results.md).

## Build and test

Install JDK 21 and Maven 3.9.12. Run from the repository root.

```sh
mvn -B -f workflow-service/pom.xml verify
```

Maven generates `elog.pb.Elog` and gRPC stubs from [the upstream schema](../proto/elog.proto). Build versions follow the [Spring Boot 3.5 requirements](https://docs.spring.io/spring-boot/3.5/system-requirements.html) and [gRPC Java code generation setup](https://github.com/grpc/grpc-java/tree/v1.81.0#generated-code).

### Native round trip

On a POSIX development host, build the original binaries using the [upstream build instructions](../README.md). Run the integration test with ports 7001–7003 and 9001–9003 free. It launches a disposable six-process cluster, publishes and reads at exact Java-acknowledged offsets, checks native producer partition vectors, kills the active partition leader, restarts it after recovery, and checks both Java records with native `elog-admin dump`. The test shuts down its cluster and retains the temporary logs on failure.

```sh
EVENTFLOW_NATIVE_BUILD="$PWD/build" mvn -B -f workflow-service/pom.xml -Dtest=NativeBrokerTest test
```

Regenerate the decoder fixture from the original C++ record encoder and compare it with the committed hex file.

```sh
c++ -std=c++17 -Isrc workflow-service/src/test/native/record_fixture.cc \
  src/storage/record.cc src/common/crc32.cc -o /tmp/eventflow-record-fixture
/tmp/eventflow-record-fixture > /tmp/eventflow-native-records.hex
diff -u workflow-service/src/test/resources/fixtures/native-records.hex /tmp/eventflow-native-records.hex
```

## Broker contract

Configure controller seeds as comma-separated `host:port` or `[IPv6]:port` endpoints. The dedicated topic is `eventflow-expenses-v1`, with three partitions, replication factor three, and minimum ISR two. Canonical UUID keys map through the native FNV-1a partition function. Plaintext gRPC is for a private local cluster. The inbound message cap is 4 MiB, the fetch target is 256 KiB, and command values are limited to 64 KiB of UTF-8.

A publish has a 10-second total budget, including time waiting for the producer lock. Reads use a 3-second budget per partition. Individual gRPC calls take at most 2 seconds. The producer uses `acks=-1` and requires an acknowledged offset below the high watermark. An uncertain append can be retried with the same business identity. The adapter keeps the producer ID, sequence, record timestamp, key, and payload stable across retries of one append attempt.

The reader returns contiguous records below the committed high watermark. Its errors identify the partition and offset when available. The caller owns the next offset and can schedule different partitions independently.

## Run the workflow service

Build the original C++ binaries first. Prepare an empty PostgreSQL 17 database with a role that can run Flyway migrations and write the projection tables. The following commands use the upstream local process harness and its default ports. Keep the cluster and database local.

```sh
./build/elog-cluster start
export EVENTFLOW_CONTROLLERS=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
./build/elog-admin --controllers="$EVENTFLOW_CONTROLLERS" \
  create-topic eventflow-expenses-v1 --partitions=3 --rf=3 --min-isr=2 --if-not-exists
./build/elog-admin --controllers="$EVENTFLOW_CONTROLLERS" \
  wait-ready --brokers=3 --topic=eventflow-expenses-v1 --full-isr --timeout-ms=30000
export EVENTFLOW_DB_URL=jdbc:postgresql://127.0.0.1:5432/eventflow
export EVENTFLOW_DB_USER=eventflow
read -rs EVENTFLOW_DB_PASSWORD
export EVENTFLOW_DB_PASSWORD
java -jar workflow-service/target/workflow-service-0.1.0.jar
```

The service listens on `127.0.0.1:8080`. Submit an expense of INR 2,000, in integer paise, from a second terminal.

```sh
base=http://127.0.0.1:8080/api/v1/cases
curl -isS -X POST "$base" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: b0f14413-c10a-455c-a1be-117536a43381' \
  -d '{"caseId":"74adb184-2e88-44d6-a993-1954e980c8ba","actorId":"employee-17","amountMinor":200000,"currency":"INR","description":"Travel expense"}'
```

The API returns HTTP 202 and a `Location` header pointing to the receipt path.

```json
{
  "caseId": "74adb184-2e88-44d6-a993-1954e980c8ba",
  "eventId": "b0f14413-c10a-455c-a1be-117536a43381",
  "receiptUrl": "/api/v1/cases/74adb184-2e88-44d6-a993-1954e980c8ba/commands/b0f14413-c10a-455c-a1be-117536a43381"
}
```

Submit INR 12,000 under a different identity, then request approval for workflow version 2. Both requests return HTTP 202 with their own event IDs and receipt URLs.

```sh
manual=83adb184-2e88-44d6-a993-1954e980c8ba
curl -isS -X POST "$base" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: b1f14413-c10a-455c-a1be-117536a43381' \
  -d "{\"caseId\":\"$manual\",\"actorId\":\"employee-17\",\"amountMinor\":1200000,\"currency\":\"INR\",\"description\":\"Conference travel\"}"
curl -isS -X POST "$base/$manual/decisions" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: d0f14413-c10a-455c-a1be-117536a43382' \
  -d '{"decision":"APPROVE","actorId":"manager-2","expectedVersion":2,"reason":"Travel approved"}'
```

For the small expense the reducer yields `SUBMITTED` at version 1 and `APPROVED` at version 2. For the large expense version 2 is `PENDING_APPROVAL`, and the manager approval yields version 3 `APPROVED`. Rejection yields version 3 `REJECTED`. The inclusive automatic approval threshold is 500,000 paise. Accepted amounts range from 1 to 100,000,000 paise. Actor IDs are demo identifiers.

The API limits request bodies to 16 KiB and validates IDs, fields, and money before calling the broker. It returns 400 for malformed commands, 413 for oversized bodies, and 503 when a dependency is unavailable or delivery is uncertain. After `DELIVERY_UNCERTAIN`, reuse the case ID, idempotency key, and semantic inputs. HTTP 202 confirms a committed command append. Poll the receipt for the reducer's outcome. A 404 receipt means the projector has yet to observe the event ID.

### Read and receipt APIs

| Endpoint | Response after projection |
| --- | --- |
| `GET /api/v1/cases/{caseId}` | Current state or 404 if absent |
| `GET /api/v1/cases/{caseId}/commands/{eventId}` | Applied or rejected receipt with source location and resulting version, or 404 if unobserved |
| `GET /api/v1/cases/{caseId}/history` | Accepted transitions in version order |
| `GET /api/v1/cases/{caseId}/state?version=N` | Exact state snapshot for an accepted version or 404 |

Reusing a projected key with the same semantic input returns its existing receipt with HTTP 200. Known conflicting reuse returns 409. During projection, the first committed occurrence wins. A later conflicting record advances the checkpoint and creates a SQL conflict audit row.

`/actuator/health/liveness` reports the application lifecycle. Readiness includes the database, checkpoint initialization, and structurally blocked partitions. The worker retries transient broker and database failures with bounded backoff. A structurally corrupt record blocks its partition at the last valid checkpoint. Other partitions can keep projecting while the API returns 503.

Run the end-to-end smoke test against a ready service with Bash, Python 3 and curl.

```sh
bash workflow-service/scripts/smoke-test.sh http://127.0.0.1:8080
```

### PostgreSQL tests and rebuild

Use a disposable PostgreSQL service or service container for the integration tests. Supply an empty test database with a role authorized to create schemas. The tests create disposable schemas and remove them when they finish.

```sh
export EVENTFLOW_TEST_JDBC_URL=jdbc:postgresql://127.0.0.1:5432/eventflow_test
export EVENTFLOW_TEST_DB_USER="$EVENTFLOW_DB_USER"
export EVENTFLOW_TEST_DB_PASSWORD="$EVENTFLOW_DB_PASSWORD"
mvn -B -f workflow-service/pom.xml -Dtest=ProjectionPostgresTest test
```

To rebuild, freeze writes and wait for the source projection to reach all committed high watermarks. Stop the source application and keep the C++ cluster running. The replay script uses a separate database and application instance. The PostgreSQL role needs permission to create the replay database. Provide Bash, `createdb`, `psql`, and curl.

```sh
export PGHOST=127.0.0.1 PGPORT=5432 PGUSER="$EVENTFLOW_DB_USER" PGPASSWORD="$EVENTFLOW_DB_PASSWORD"
bash workflow-service/scripts/rebuild-demo.sh ./build/elog-admin \
  workflow-service/target/workflow-service-0.1.0.jar eventflow
```

The script captures committed high watermarks, waits for the new database to reach those offsets, and compares cases, history, receipts, and conflicts at that cut. It leaves the rebuilt database available for inspection. Resume writes on the source after the comparison. Keep each SQL volume paired with its original log volume. The native topic has no incarnation ID, so startup offset checks cannot detect every log recreation. Recovery requires all retained commands from offset zero, and the upstream log currently grows without a retention limit.

Stop the application with Ctrl+C, then run `./build/elog-cluster stop` when you are done.

## Run with Docker Compose

Run these commands from the repository root with Docker and the Compose v2 plugin. The overlay adds PostgreSQL, topic initialization, and the workflow service to the upstream six-node cluster.

```sh
read -rs EVENTFLOW_DB_PASSWORD
export EVENTFLOW_DB_PASSWORD
compose() { docker compose -p eventflow -f docker/docker-compose.yml -f docker/docker-compose.eventflow.yml "$@"; }
docker build -f docker/Dockerfile -t elog:latest .
compose build workflow
compose up -d --no-build
compose ps -a
```

Once `curl -f http://127.0.0.1:8080/actuator/health/readiness` succeeds, run `bash workflow-service/scripts/smoke-test.sh`. The published port is loopback HTTP 8080. The broker, controller, and PostgreSQL services are on the Compose network. The named volumes persist event logs and SQL data across container restarts. Topic-init waits for the brokers, creates the dedicated topic, and verifies full ISR.

Use `compose logs topic-init workflow postgres` to trace startup failures. `compose down` stops the local services and keeps their volumes. Adding `-v` destroys both the event log and the database.

For Kubernetes, use the [Kind setup and recovery demo](../k8s/eventflow/README.md).

## Inspect local metrics

Use the standard Actuator endpoint on the local HTTP listener or the Kind port-forward.

```sh
curl -fsS http://127.0.0.1:8080/actuator/metrics
curl -fsS http://127.0.0.1:8080/actuator/metrics/eventflow.commands.published
curl -fsS 'http://127.0.0.1:8080/actuator/metrics/eventflow.projection.lag?tag=partition:0'
curl -fsS 'http://127.0.0.1:8080/actuator/metrics/eventflow.projection.observation.available?tag=partition:0'
curl -fsS 'http://127.0.0.1:8080/actuator/metrics/eventflow.projection.last.observation.timestamp?tag=partition:0'
```

`eventflow.commands.published` counts confirmed broker appends. `eventflow.commands.applied`, `eventflow.commands.rejected`, `eventflow.commands.duplicates`, and `eventflow.commands.conflicts` count confirmed SQL outcomes. An applied manager rejection is an accepted workflow transition. A rejected command failed a workflow rule. An uncertain SQL completion can leave the counter short even when the durable receipt exists. `eventflow.elog.rpc.retries` counts retry attempts within the existing request budgets, including controller and routing retries. Counters restart with the process.

Select a partition when querying lag. Lag is the last observed committed high watermark minus the durable next offset. A successful observation survives as a Unix timestamp. The availability gauge becomes 0 after a failed poll, after 15 seconds without a successful observation, or while a checkpoint is ahead of the observed high watermark. Lag is non-numeric in those cases. A fresh lag of zero means the worker has caught up to that observation.

Use the readiness probe to check database access and projector state. Liveness reports the application process independently of downstream availability. The application emits structured JSON logs. Set `LOGGING_LEVEL_DEV_EVENTFLOW=DEBUG` during local debugging to include per-command projection outcomes and retry details. Logs use partition and offset for correlation.

The [Java CI workflow](../.github/workflows/eventflow-ci.yml) runs Maven with PostgreSQL, checks that the SQL tests ran, and regenerates the native decoder fixture. The [verification report](docs/test-results.md) records the native and deployment runs.
