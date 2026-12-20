# EventFlow architecture

## ADR 001 — Java workflow service over the existing event log

Accepted for the workflow extension.

The original team owns the C++17 broker, storage, replication, and Raft controller implementation. EventFlow is a separate Java 21 service. Spring Boot provides HTTP validation and lifecycle management, and JDBC transactions maintain the read model. Maven generates the Java bindings from the shared `proto/elog.proto` file.

```mermaid
flowchart LR
    Client --> API["Java REST API"]
    subgraph Log["C++ distributed event log"]
        Raft["Three Raft controllers"] -->|partition leadership and ISR| Brokers["Three brokers"]
    end
    API -->|append with acks=all| Brokers
    Brokers -->|committed records| Worker["Java projection worker"]
    Worker -->|state, history, receipts and checkpoints| PG[("PostgreSQL")]
    API -->|read cases and receipts| PG
```

The command log is the source of truth. A case ID always hashes to the same partition, so the worker applies that case's commands in broker offset order. HTTP 202 confirms that `acks=-1` committed the command. Workflow execution completes asynchronously, and the command receipt reports its outcome after projection. The reducer uses the policy version and timestamp in each command to derive the same history on replay.

One worker reads all three partitions with explicit offsets. Each SQL transaction locks the partition checkpoint, persists the command outcome and accepted transitions, and advances the offset. SQL checkpoints avoid coordinating consumer-group offsets with a second durable state store. The worker can rebuild the projection from the retained log. Published inputs are normalized before semantic fingerprinting. The fingerprint excludes the server timestamp, and committed event timestamps are stored as canonical ISO text to retain their original precision.

## Guarantees and limits

- The deployment uses one Java replica and one projection worker. With retained history and the original log paired with its SQL database, replay is idempotent. Partition offsets and event identities prevent duplicate transitions, including after an uncertain SQL commit. Distributed delivery can repeat.
- PostgreSQL stores derived data. Rebuilding requires the authoritative broker history from offset zero. The native protocol has no topic incarnation ID, so startup checks cannot detect every case of a replaced log.
- Actor IDs are demonstration identifiers supplied by the client. The service and plaintext gRPC are intended for a private local environment. Kubernetes packaging targets local Kind. A production AWS/EKS deployment is outside this design.
- The three-partition topic uses replication factor three and minimum ISR two. The broker uses interval fsync. The recovery demonstrations exercise process and pod replacement. Power-loss durability remains unverified.
