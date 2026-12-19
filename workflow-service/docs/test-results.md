# EventFlow verification

## Stage 0 — baseline

Upstream `main` was clean at `875502c9841ed0af203489b1d1e1aff13f58e883`, exactly matching the plan's reviewed baseline. The native source, protobuf schema, CMake configuration, and CI workflow are preserved.

| Check | Environment | Outcome |
| --- | --- | --- |
| `cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release` | Windows, CMake 4.0.0-rc2 | FAIL. Ninja was absent from PATH. |
| `cmake -S . -B build/vs -G "Visual Studio 17 2022" -A x64` | Windows, MSVC 19.34 | FAIL. Native gRPC configuration was unavailable and the CMake fallback could not find pkg-config. The broker and harness also use POSIX APIs. |
| `cmake --build build` and `ctest --test-dir build --output-on-failure` | Windows | Build failed after configure. CTest found zero tests. |
| `elog-demo leader-failure --mode=kill` and `elog-demo cluster-restart` | Windows | NOT RUN. No native binaries. |
| CMake, CTest, leader failure and cluster restart | Ubuntu 24.04, upstream CI at the exact baseline SHA | PASS. [Upstream CI run and steps](https://github.com/ShubhamKumarSunny/Kafka-Inspired-Distributed-Event-Log/actions/runs/47266683221). |

At baseline, Java, Maven, Docker Compose, kubectl, and Kind were absent from PATH. Windows reported that WSL was not installed. Maven 3.9.12 and JDK 21 were selected for workspace-local Java verification.

## Stage 1 — Java protocol adapter

On Windows with Microsoft OpenJDK 21.0.13.1 and Maven 3.9.12, `mvn -B -f workflow-service/pom.xml verify` passed 12 adapter and decoder tests. The native-cluster test is opt-in and was skipped in this Windows run. The decoder fixture was generated from upstream `src/storage/record.cc` and `src/common/crc32.cc` with MSVC.

## Stage 2 — workflow reducer and REST writes

On the same Windows toolchain, `mvn -B -f workflow-service/pom.xml verify` built the executable Spring Boot JAR and passed 32 tests. The opt-in native-cluster test was skipped in this Windows run. The new tests cover threshold and money boundaries, exact history snapshots, approval and rejection, stale decisions, strict command envelopes, HTTP validation, oversized chunked bodies, committed-append responses, and retry identity.
