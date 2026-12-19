# EventFlow architecture

## ADR 001 — Java workflow service over the existing event log

Accepted for the workflow extension.

The original team owns the C++17 broker, storage, replication, and Raft controller implementation. EventFlow is a separate Java 21 service. Spring Boot provides HTTP validation and lifecycle management and will provide JDBC transactions for the read model. The C++ code continues to own durability and consensus. Maven generates the Java bindings from the shared `proto/elog.proto` file.

The command log is the source of truth. An HTTP write appends one immutable command to the case's partition with `acks=-1`. A 202 response confirms a committed append. The command receipt will report the workflow outcome after projection. The reducer uses the policy version and timestamps in the command to derive the same state and history on replay.

One worker reads all three partitions with explicit offsets. Each SQL transaction locks the partition checkpoint, persists the command outcome and accepted transitions, and advances the offset. SQL checkpoints avoid coordinating consumer-group offsets with a second durable state store. The worker can rebuild the projection from the retained log. Published inputs are normalized before semantic fingerprinting. The fingerprint excludes the server timestamp, and committed event timestamps are stored as canonical ISO text to retain their original precision.

The broker protocol, topology, CLI, and native CI remain owned by the upstream project. The application uses a dedicated topic with three partitions, replication factor three, and minimum ISR two. Plaintext gRPC is intended for a private local development cluster.
