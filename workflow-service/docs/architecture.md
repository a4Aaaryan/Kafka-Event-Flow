# EventFlow architecture

## ADR 001 — Java workflow service over the existing event log

Accepted for the workflow extension.

The original team owns the C++17 broker, storage, replication, and Raft controller implementation. EventFlow is a separate Java 21 service. Spring Boot provides HTTP validation and lifecycle management and will provide JDBC transactions for the read model. The C++ code continues to own durability and consensus. Both sides use the existing `proto/elog.proto`; Maven generates the Java bindings from that file.

The command log is the source of truth. An HTTP write appends one immutable command to the case's partition with `acks=-1`. A 202 response confirms a committed append. The command receipt will report the workflow outcome after projection. The reducer uses the policy version and timestamps in the command to derive the same state and history on replay.

The projection will use one worker reading all three partitions with explicit offsets. Each SQL transaction will persist the command outcome, any accepted transitions, and the next offset together. SQL checkpoints avoid coordinating consumer-group offsets with a second durable state store. The worker can rebuild the projection from the retained log.

The broker protocol, topology, CLI, and native CI remain owned by the upstream project. The application uses a dedicated topic with three partitions, replication factor three, and minimum ISR two. Plaintext gRPC is intended for a private local development cluster.
