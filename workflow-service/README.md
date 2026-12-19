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

A publish has a 10-second total budget, including time waiting for the producer lock. Reads use a 3-second budget per partition. Individual gRPC calls take at most 2 seconds. The producer uses `acks=-1`; a successful ack identifies an offset below the high watermark. An uncertain append can be retried with the same business identity. The adapter keeps the producer ID, sequence, record timestamp, key, and payload stable across retries of one append attempt.

The reader returns contiguous records below the committed high watermark. Its errors identify the partition and offset when available. The caller owns the next offset and can schedule different partitions independently.
