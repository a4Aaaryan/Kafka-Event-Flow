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

## Run the append API

Build the original C++ binaries first. The following commands use the upstream local process harness and its default ports. Keep the cluster local.

```sh
./build/elog-cluster start
export EVENTFLOW_CONTROLLERS=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
./build/elog-admin --controllers="$EVENTFLOW_CONTROLLERS" \
  create-topic eventflow-expenses-v1 --partitions=3 --rf=3 --min-isr=2 --if-not-exists
./build/elog-admin --controllers="$EVENTFLOW_CONTROLLERS" \
  wait-ready --brokers=3 --topic=eventflow-expenses-v1 --full-isr --timeout-ms=30000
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

The API limits request bodies to 16 KiB and validates IDs, fields, and money before calling the broker. It returns 400 for malformed commands, 413 for oversized bodies, and 503 when the broker is unavailable or delivery is uncertain. After `DELIVERY_UNCERTAIN`, reuse the case ID, idempotency key, and semantic inputs. Each HTTP 202 represents a committed command append. This stage records commands in the broker and exercises the reducer in tests. Use `elog-admin dump eventflow-expenses-v1` with the configured controllers to inspect the appended JSON.

### Read and receipt contract for the SQL projection stage

| Endpoint | Response after projection |
| --- | --- |
| `GET /api/v1/cases/{caseId}` | Current state or 404 if absent |
| `GET /api/v1/cases/{caseId}/commands/{eventId}` | Applied or rejected receipt with source location and resulting version, or 404 if unobserved |
| `GET /api/v1/cases/{caseId}/history` | Accepted transitions in version order |
| `GET /api/v1/cases/{caseId}/state?version=N` | Exact state snapshot for an accepted version or 404 |

The SQL stage will implement these reads and look up previously projected idempotency keys on POST. Reusing a projected key with the same semantic input will return its existing receipt with HTTP 200. A known conflicting reuse will return 409. The reducer will resolve concurrent conflicts in committed log order during projection.

`/actuator/health/liveness` and `/actuator/health/readiness` report the Spring application lifecycle in this stage. Projection initialization and partition health will join readiness when the worker is added. Stop the application with Ctrl+C, then run `./build/elog-cluster stop` when you are done.
