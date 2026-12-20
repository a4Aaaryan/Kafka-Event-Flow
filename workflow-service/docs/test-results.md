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

A temporary Debian 13 VM also built the original native sources with GCC 14.2, CMake 3.31.6, and Ninja. Debian's RE2 pkg-config discovery stalled, so the verification build used a VM-local CMake import of the installed shared RE2 library and Debian's installed GoogleTest source. It used Release with `-O1 -DNDEBUG` for the local build. The original CMake project and its CI build settings are preserved.

| Debian VM command | Result |
| --- | --- |
| `cmake --build build-local -j 4` and `ctest --test-dir build-local --output-on-failure` | PASS. 28 of 28 tests passed. |
| `./build-local/elog-demo leader-failure --mode=kill` | PASS. Native checker reported all 74,991 acknowledged records at their expected offsets with zero duplicates. |
| `./build-local/elog-demo cluster-restart` | PASS. The demo read all 50,000 pre-restart records at their original offsets and reported unchanged consumer checkpoints. The final native checker passed. |

## Stage 1 — Java protocol adapter

On Windows with Microsoft OpenJDK 21.0.13.1 and Maven 3.9.12, `mvn -B -f workflow-service/pom.xml verify` passed 12 adapter and decoder tests. The native-cluster test is opt-in and was skipped in this Windows run. The decoder fixture was generated from upstream `src/storage/record.cc` and `src/common/crc32.cc` with MSVC.

On the Debian VM with OpenJDK 21.0.13.1 and Maven 3.9.12, `EVENTFLOW_NATIVE_BUILD="$PWD/build-local" mvn -B -f workflow-service/pom.xml -Dtest=NativeBrokerTest test` passed. Twelve native producer keys agreed with the Java partition function. Java published and fetched offsets 0 and 1 on partition 2, and native `elog-admin dump` independently found both records. The test killed broker 3, the active leader. Broker 1 took over, and the Java append and fetch completed 2,300 ms after the kill command returned in this run. The restarted broker rejoined the full ISR.

## Stage 2 — workflow reducer and REST writes

On the same Windows toolchain, `mvn -B -f workflow-service/pom.xml verify` built the executable Spring Boot JAR and passed 32 tests. The opt-in native-cluster test was skipped in this Windows run. The new tests cover threshold and money boundaries, exact history snapshots, approval and rejection, stale decisions, strict command envelopes, HTTP validation, oversized chunked bodies, committed-append responses, and retry identity.

The [HTTP smoke flow](../README.md#run-the-workflow-service) passed against the six-process C++ cluster on Debian. The JAR reported both health probes as UP. Both expense submits and the manager approval returned HTTP 202 with their own receipt URLs. Native `elog-admin dump` found exactly three matching command envelopes. The small expense was at partition 1 offset 0. The large expense and its approval were at partition 2 offsets 0 and 1. A separate chunked request over 16 KiB returned 413.

The reducer outcomes are covered by Java tests. Durable case state, receipt lookups, history reads, and replay are the Stage 3 acceptance gate.

## Stage 3 — PostgreSQL projection and replay

The Windows `mvn -B -f workflow-service/pom.xml verify` run passed 34 tests and produced the Spring Boot JAR. The five opt-in native and database test cases were skipped on Windows.

| Debian 13 verification | Result |
| --- | --- |
| `mvn -B -f workflow-service/pom.xml -Dtest=ProjectionPostgresTest test` with PostgreSQL 17.12 | PASS. Four tests covered transaction rollback after state writes, lost confirmation and reprocessing, physical duplicates and conflicts, rejected decisions, blocked records, invalid checkpoints, and reconstruction in a separate schema. |
| `bash workflow-service/scripts/smoke-test.sh` against the packaged Java service, six C++ processes and PostgreSQL | PASS. Automatic approval, manual approval, stale rejection, idempotency responses, receipt polling, and historical states matched the expected values. |
| Application restart against the same database and log | PASS. The history JSON and next offsets were identical before and after restart. |
| `bash workflow-service/scripts/rebuild-demo.sh` with frozen writes and a separate PostgreSQL database | PASS. The replay reached offsets 1, 0 and 3 on partitions 0, 1 and 2. Cases, history, receipts, conflicts, and checkpoints matched the source at that cut. |

## Stage 4 — Compose and Kind deployment

Both images built on Docker Engine 26.1.5 in the Debian VM. Docker Compose 2.26.1 validated the combined configuration. The combined stack started with three controllers, three brokers, PostgreSQL 17.12, and one workflow container. Topic-init exited with code 0, PostgreSQL reported healthy, and the REST smoke test passed. The only published service port was `127.0.0.1:8080` for the workflow.

Kind 0.31.0 with Kubernetes 1.35.0 passed the deployment and recovery demo. All eight service pods became ready, the topic Job completed, and all seven PVCs were bound. The REST smoke test passed through a loopback port-forward. Replacing the workflow pod preserved the case's complete history. Deleting `broker-2` moved partition 2 from broker 3 to broker 1. The approval command projected as version 3 and the replacement pod reused `data-broker-2`. The upstream controller later returned preferred leadership to broker 3. A follow-up `elog-admin wait-ready --full-isr` and a broker log check confirmed all replicas had caught up on every partition.

## Stage 5 — final regression

The regression environment was a Debian 13 VM with GCC 14.2, CMake 3.31.6, OpenJDK 21.0.13.1, Maven 3.9.12, and PostgreSQL 17.12. Container checks used Docker Engine 26.1.5, Compose 2.26.1, Kind 0.31.0, and Kubernetes 1.35.0. The native build used the same VM-local RE2 and GoogleTest setup described in Stage 0. All native source, protocol, and CI files in this comparison are unchanged.

| Check | Command and observed result |
| --- | --- |
| Native tests and recovery | **PASS**. `ctest --test-dir build --output-on-failure` passed all 28 tests. Both original `elog-demo leader-failure --mode=kill` and `elog-demo cluster-restart` passed their checkers. The restart demo recovered all 50,000 pre-crash records at their original offsets. |
| Native decoder fixture | **PASS**. The fixture compiled from the original C++ encoder and matched the tracked bytes with `diff -u`. The fixture now has an explicit LF checkout rule. |
| Java and PostgreSQL suite | **PASS**. With `EVENTFLOW_NATIVE_BUILD` and `EVENTFLOW_TEST_JDBC_URL` set, `mvn -B -f workflow-service/pom.xml verify` passed all 43 tests with zero skips. The five PostgreSQL cases covered rollback, conflicting identities, duplicates, reconstruction, checkpoint corruption, and a simulated transient begin failure followed by a lost commit acknowledgement. |
| Java-to-C++ failover | **PASS**. After the native leader was killed, partition 2 moved from broker 3 to broker 1. The Java client fetched both committed records at offsets 0 and 1, and the native admin dump confirmed both. |
| Workflow REST smoke | **PASS**. `bash workflow-service/scripts/smoke-test.sh` confirmed automatic approval, manual approval, manual rejection, stale decision rejection, receipt reuse, conflict HTTP 409, and exact historical versions. |
| PostgreSQL outage and recovery | **PASS**. With the Java service and six native processes running, `sudo pg_ctlcluster 17 main stop --mode fast` disconnected PostgreSQL. A separate Java producer appended the same command twice and a third record with the same event ID and a different amount. After `sudo pg_ctlcluster 17 main start`, the same application PID moved partition 1's checkpoint from 0 to 3. SQL retained the original amount and receipt, exactly two state transitions, and one conflict audit record. |
| Actuator counters and lag | **PASS**. Live Actuator readings showed six confirmed HTTP appends, five applied commands, and one rejected command after the smoke test. Recovery added one applied command, one duplicate, and one conflict. The unavailable observation retained its last timestamp and reported availability 0 and `NaN` lag. After recovery the same partition reported availability 1 and lag 0. Liveness returned 200 during the outage while readiness returned 503. The gRPC suite separately asserted that an RPC retry increments the retry count and an uncertain append leaves the published count unchanged. |
| Restart and database rebuild | **PASS**. Restarting the app preserved history JSON and durable offsets exactly. `bash workflow-service/scripts/rebuild-demo.sh` froze the comparison at checkpoints 1, 3, and 5 across partitions 0, 1, and 2. A separate database replayed the live log and matched all cases, history entries, receipts, conflicts, and checkpoints. |
| Docker Compose | **PASS**. The documented combined configuration built and started both images. The PostgreSQL health check and topic initialization succeeded. The expanded REST smoke passed against the stack, and Actuator reported six confirmed appends. |
| Kind deployment and broker replacement | **PASS**. `kubectl apply -k k8s/eventflow` brought up all eight service pods, four internal services, and seven bound PVCs. `bash k8s/eventflow/recovery-demo.sh` passed the REST smoke and preserved case history across a workflow restart. Removing the active broker pod moved partition 1 from broker 2 to broker 3. The approval appeared once as version 3, all replicas returned to the ISR, and the replacement broker became ready on the original PVC. |
| Java GitHub Actions | **PASS**. The [EventFlow Java CI run](https://github.com/a4Aaaryan/Kafka-Event-Flow/actions/runs/50596194702) passed fixture generation, Maven verification with PostgreSQL, the executed-test guard, and test-report upload. |
| Native GitHub Actions | **PASS**. The [original CI workflow run](https://github.com/a4Aaaryan/Kafka-Event-Flow/actions/runs/50596194707) passed the native build, tests, leader failure and cluster restart. |

The Windows OneDrive workspace hit a protobuf plugin directory cleanup error during the clean build attempt. The Debian build generated the protocol bindings in a fresh build directory.
