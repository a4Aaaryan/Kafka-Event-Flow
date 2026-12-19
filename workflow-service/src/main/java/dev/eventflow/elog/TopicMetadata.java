package dev.eventflow.elog;

import elog.pb.Elog.BrokerInfo;
import elog.pb.Elog.Code;
import elog.pb.Elog.PartitionState;
import elog.pb.Elog.TopicInfo;

import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static dev.eventflow.elog.ElogException.Kind.PERMANENT;
import static dev.eventflow.elog.ElogException.Kind.UNAVAILABLE;

final class TopicMetadata {
    static final String TOPIC = "eventflow-expenses-v1";
    static final int PARTITIONS = 3;
    private static final int REPLICATION_FACTOR = 3;
    private static final int MIN_ISR = 2;
    private static final long TTL_NANOS = Duration.ofSeconds(3).toNanos();

    record Route(int brokerId, int epoch, Endpoint endpoint) {}
    record Snapshot(Map<Integer, Route> routes, long expiresAt) {}

    private final ControllerClient controller;
    private final AtomicReference<Snapshot> cached = new AtomicReference<>();

    TopicMetadata(ControllerClient controller) {
        this.controller = controller;
    }

    Snapshot get(RetryBudget budget) {
        Snapshot previous = cached.get();
        if (previous != null && previous.expiresAt() - System.nanoTime() > 0) {
            return previous;
        }
        var response = controller.metadata(TOPIC, budget);
        var topics = response.getTopicsList();
        if (topics.isEmpty()) {
            throw new ElogException(UNAVAILABLE, Code.UNKNOWN_TOPIC_OR_PARTITION, "Workflow topic is missing");
        }
        if (topics.size() != 1) {
            throw incompatible();
        }
        TopicInfo topic = topics.getFirst();
        if (!topic.getName().equals(TOPIC) || topic.getPartitionsCount() != PARTITIONS || topic.getMinIsr() != MIN_ISR) {
            throw incompatible();
        }

        Map<Integer, BrokerInfo> brokers = new HashMap<>();
        for (BrokerInfo broker : response.getBrokersList()) {
            if (brokers.putIfAbsent(broker.getId(), broker) != null) {
                throw incompatible();
            }
        }
        Map<Integer, Route> routes = new HashMap<>();
        for (PartitionState partition : topic.getPartitionsList()) {
            int id = partition.getPartition();
            int leader = partition.getLeader();
            var replicas = new HashSet<>(partition.getReplicasList());
            if (!partition.getTopic().equals(TOPIC) || id < 0 || id >= PARTITIONS
                    || partition.getLeaderEpoch() < 0 || partition.getMinIsr() != MIN_ISR
                    || partition.getReplicasCount() != REPLICATION_FACTOR || replicas.size() != REPLICATION_FACTOR
                    || (leader != -1 && !replicas.contains(leader))
                    || routes.putIfAbsent(id, new Route(leader, partition.getLeaderEpoch(),
                            liveAddress(brokers.get(leader), leader))) != null) {
                throw incompatible();
            }
        }
        Snapshot refreshed = new Snapshot(Map.copyOf(routes), System.nanoTime() + TTL_NANOS);
        cached.compareAndSet(previous, refreshed);
        return refreshed;
    }

    void invalidate(Snapshot snapshot) {
        cached.compareAndSet(snapshot, null);
    }

    private static Endpoint liveAddress(BrokerInfo broker, int leader) {
        if (leader == -1 || broker == null || !broker.getAlive()) {
            return null;
        }
        try {
            return Endpoint.parse(broker.getAddress());
        } catch (IllegalArgumentException ex) {
            throw incompatible();
        }
    }

    private static ElogException incompatible() {
        return new ElogException(PERMANENT, Code.INVALID_REQUEST,
                "Workflow topic metadata is invalid or does not match the required 3 partitions, RF 3, min ISR 2");
    }
}
