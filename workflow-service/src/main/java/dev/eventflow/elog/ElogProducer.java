package dev.eventflow.elog;

import com.google.protobuf.ByteString;
import elog.pb.BrokerGrpc;
import elog.pb.Elog.Code;
import elog.pb.Elog.ProduceRequest;
import elog.pb.Elog.Record;
import io.grpc.StatusRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.Arrays;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

import static dev.eventflow.elog.ElogException.Kind.DELIVERY_UNCERTAIN;
import static dev.eventflow.elog.ElogException.Kind.PERMANENT;
import static dev.eventflow.elog.ElogException.Kind.UNAVAILABLE;

public final class ElogProducer {
    private static final Logger LOG = LoggerFactory.getLogger(ElogProducer.class);
    private static final int BROKER_TIMEOUT_MS = 1500;
    static final Duration RPC_TIMEOUT = Duration.ofSeconds(2);

    public record Acknowledgement(int partition, long offset, long highWatermark) {}

    private final ChannelPool channels;
    private final ControllerClient controller;
    private final TopicMetadata metadata;
    private final Clock clock;
    private final Duration deliveryTimeout;
    private final Runnable published;
    private final Runnable retried;
    private final ReentrantLock lock = new ReentrantLock(true);
    private final int[] sequences = new int[TopicMetadata.PARTITIONS];
    private long producerId;

    ElogProducer(ChannelPool channels, ControllerClient controller, TopicMetadata metadata,
                 Clock clock, Duration deliveryTimeout, Runnable published, Runnable retried) {
        this.channels = channels;
        this.controller = controller;
        this.metadata = metadata;
        this.clock = clock;
        this.deliveryTimeout = deliveryTimeout;
        this.published = published;
        this.retried = retried;
    }

    public Acknowledgement publish(UUID caseId, byte[] json) {
        Objects.requireNonNull(caseId, "caseId");
        if (json.length == 0 || json.length > ElogRecordDecoder.MAX_VALUE_BYTES) {
            throw new IllegalArgumentException("Command must contain between 1 and 65536 UTF-8 bytes");
        }
        var value = ByteString.copyFrom(json);
        if (!value.isValidUtf8()) {
            throw new IllegalArgumentException("Command is not valid UTF-8");
        }

        var budget = new RetryBudget(deliveryTimeout, RPC_TIMEOUT, retried);
        try {
            if (!lock.tryLock(budget.remainingNanos(), TimeUnit.NANOSECONDS)) {
                throw new ElogException(UNAVAILABLE, null, "Timed out waiting to publish");
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new ElogException(UNAVAILABLE, null, "Interrupted before publishing");
        }
        String key = caseId.toString();
        int partition = partitionFor(key, TopicMetadata.PARTITIONS);
        try {
            var acknowledgement = publish(partition, key, value, budget);
            published.run();
            return acknowledgement;
        } catch (ElogException ex) {
            LOG.atWarn().addKeyValue("partition", partition).addKeyValue("kind", ex.kind())
                    .addKeyValue("code", ex.code()).log("Command append did not receive a committed acknowledgement");
            throw ex;
        } finally {
            lock.unlock();
        }
    }

    public static int partitionFor(String key, int partitionCount) {
        if (key.isEmpty() || partitionCount <= 0) {
            throw new IllegalArgumentException("A nonempty key and positive partition count are required");
        }
        int hash = 0x811c9dc5;
        for (byte value : key.getBytes(StandardCharsets.UTF_8)) {
            hash = (hash ^ (value & 0xff)) * 0x01000193;
        }
        return (hash & 0x7fffffff) % partitionCount;
    }

    private Acknowledgement publish(int partition, String key, ByteString value, RetryBudget budget) {
        ProduceRequest request = null;
        boolean sent = false;
        boolean ambiguous = false;
        Code lastCode = null;

        while (budget.hasTime()) {
            TopicMetadata.Snapshot snapshot;
            try {
                snapshot = metadata.get(budget);
            } catch (ElogException ex) {
                lastCode = ex.code();
                if (ex.kind() == PERMANENT) {
                    if (ambiguous) {
                        throw uncertain(lastCode);
                    }
                    throw ex;
                }
                budget.retry("produce metadata", lastCode);
                continue;
            }

            var route = snapshot.routes().get(partition);
            if (route.endpoint() == null) {
                lastCode = Code.LEADER_NOT_AVAILABLE;
                metadata.invalidate(snapshot);
                budget.retry("produce routing", lastCode);
                continue;
            }
            if (request == null) {
                if (producerId == 0 || sequences[partition] == Integer.MAX_VALUE) {
                    producerId = controller.initProducerId(budget);
                    Arrays.fill(sequences, 0);
                }
                request = ProduceRequest.newBuilder().setTopic(TopicMetadata.TOPIC).setPartition(partition)
                        .setAcks(-1).setTimeoutMs(BROKER_TIMEOUT_MS)
                        .setProducerId(producerId).setBaseSequence(sequences[partition]++)
                        .addRecords(Record.newBuilder().setKey(ByteString.copyFromUtf8(key))
                                .setValue(value).setTimestampMs(clock.millis()))
                        .build();
            }
            if (!budget.hasTime()) {
                break;
            }

            var stub = budget.limit(BrokerGrpc.newBlockingStub(channels.channel(route.endpoint())));
            Object reason;
            try {
                sent = true;
                var response = stub.produce(request.toBuilder().setLeaderEpoch(route.epoch()).build());
                lastCode = response.getCode();
                reason = lastCode;
                if (lastCode == Code.OK) {
                    if (response.getBaseOffset() >= 0 && response.getHighWatermark() > response.getBaseOffset()) {
                        return new Acknowledgement(partition, response.getBaseOffset(), response.getHighWatermark());
                    }
                    throw uncertain(lastCode);
                }
                if (lastCode == Code.DUPLICATE_SEQUENCE) {
                    throw uncertain(lastCode);
                }
                if (!ElogException.retryable(lastCode)) {
                    if (ambiguous) {
                        throw uncertain(lastCode);
                    }
                    throw new ElogException(PERMANENT, lastCode, "Broker rejected append: " + lastCode);
                }
                ambiguous |= lastCode == Code.REQUEST_TIMED_OUT || lastCode == Code.NOT_LEADER;
                if (ElogException.refreshMetadata(lastCode)) {
                    metadata.invalidate(snapshot);
                }
            } catch (StatusRuntimeException ex) {
                reason = ex.getStatus().getCode();
                if (!ElogException.retryable(ex.getStatus().getCode())) {
                    if (ambiguous) {
                        throw uncertain(lastCode);
                    }
                    throw new ElogException(PERMANENT, null, "Broker transport: " + ex.getStatus().getCode());
                }
                ambiguous = true;
                metadata.invalidate(snapshot);
            }
            budget.retry("produce", reason);
        }
        if (sent) {
            throw uncertain(lastCode);
        }
        throw new ElogException(UNAVAILABLE, lastCode, "No append attempted within the delivery budget");
    }

    private static ElogException uncertain(Code code) {
        return new ElogException(DELIVERY_UNCERTAIN, code, "Could not confirm the append at a committed offset");
    }
}
