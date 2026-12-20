package dev.eventflow.elog;

import elog.pb.BrokerGrpc;
import elog.pb.Elog.Code;
import elog.pb.Elog.FetchRequest;
import elog.pb.Elog.FetchResponse;
import elog.pb.Elog.ListOffsetsRequest;
import io.grpc.StatusRuntimeException;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static dev.eventflow.elog.ElogException.Kind.PARTITION_BLOCKED;
import static dev.eventflow.elog.ElogException.Kind.PERMANENT;
import static dev.eventflow.elog.ElogException.Kind.UNAVAILABLE;

public final class PartitionReader {
    public static final String TOPIC = TopicMetadata.TOPIC;
    private static final int MAX_FETCH_BYTES = 256 * 1024;
    private static final int MAX_WAIT_MS = 100;

    public record Offsets(long logStart, long highWatermark, long logEnd) {}
    public record Batch(Offsets offsets, List<ElogRecordDecoder.LogRecord> records) {}

    private final ChannelPool channels;
    private final TopicMetadata metadata;
    private final Duration readTimeout;
    private final Runnable retried;
    private final ElogRecordDecoder decoder = new ElogRecordDecoder();

    PartitionReader(ChannelPool channels, TopicMetadata metadata, Duration readTimeout, Runnable retried) {
        this.channels = channels;
        this.metadata = metadata;
        this.readTimeout = readTimeout;
        this.retried = retried;
    }

    public int partitionCount() {
        return TopicMetadata.PARTITIONS;
    }

    public Offsets listOffsets(int partition) {
        return read(partition, null).offsets();
    }

    public Batch fetch(int partition, long offset) {
        if (offset < 0) {
            throw new IllegalArgumentException("Fetch offset must be nonnegative");
        }
        return read(partition, offset);
    }

    private Batch read(int partition, Long offset) {
        if (partition < 0 || partition >= partitionCount()) {
            throw new IllegalArgumentException("Partition outside the workflow topic");
        }

        var budget = new RetryBudget(readTimeout, ElogProducer.RPC_TIMEOUT, retried);
        Code lastCode = null;
        boolean checkRange = false;
        TopicMetadata.Route emptyLeader = null;
        int emptyBeforeHighWatermark = 0;
        while (budget.hasTime()) {
            TopicMetadata.Snapshot snapshot;
            try {
                snapshot = metadata.get(budget);
            } catch (ElogException ex) {
                if (ex.kind() != UNAVAILABLE) {
                    throw ex;
                }
                emptyBeforeHighWatermark = 0;
                emptyLeader = null;
                lastCode = ex.code();
                budget.retry("read metadata", lastCode);
                continue;
            }

            var route = snapshot.routes().get(partition);
            if (route.endpoint() == null) {
                emptyBeforeHighWatermark = 0;
                emptyLeader = null;
                lastCode = Code.LEADER_NOT_AVAILABLE;
                metadata.invalidate(snapshot);
                budget.retry("read routing", lastCode);
                continue;
            }

            var stub = BrokerGrpc.newBlockingStub(channels.channel(route.endpoint()));
            Object reason;
            try {
                if (offset == null || checkRange) {
                    var listed = budget.limit(stub).listOffsets(ListOffsetsRequest.newBuilder()
                            .setTopic(TopicMetadata.TOPIC).setPartition(partition).build());
                    lastCode = listed.getCode();
                    if (lastCode == Code.OK && listed.getLeaderEpoch() == route.epoch()) {
                        Offsets offsets = checkedOffsets(partition, offset, listed.getLogStartOffset(),
                                listed.getHighWatermark(), listed.getLogEndOffset());
                        if (offset == null) {
                            return new Batch(offsets, List.of());
                        }
                        if (offset < offsets.logStart() || offset > offsets.logEnd()) {
                            throw blocked(partition, offset, "Offset outside confirmed log bounds " + offsets);
                        }
                        checkRange = false;
                        continue;
                    }
                    if (lastCode == Code.OK) {
                        lastCode = Code.UNKNOWN_LEADER_EPOCH;
                    }
                } else {
                    var fetched = budget.limit(stub).fetch(FetchRequest.newBuilder().setTopic(TopicMetadata.TOPIC)
                            .setPartition(partition).setLeaderEpoch(route.epoch()).setOffset(offset)
                            .setMaxBytes(MAX_FETCH_BYTES).setMaxWaitMs(MAX_WAIT_MS).build());
                    lastCode = fetched.getCode();
                    if (lastCode == Code.OK && fetched.getLeaderEpoch() == route.epoch()) {
                        Offsets offsets = checkedOffsets(partition, offset, fetched.getLogStartOffset(),
                                fetched.getHighWatermark(), fetched.getLogEndOffset());
                        if (offset < offsets.logStart() || offset > offsets.logEnd()) {
                            throw blocked(partition, offset, "Successful fetch reported inconsistent log bounds");
                        }
                        var records = decode(partition, offset, offsets.highWatermark(), fetched);
                        if (!records.isEmpty() || offset == offsets.highWatermark()) {
                            return new Batch(offsets, records);
                        }
                        if (offset < offsets.highWatermark()) {
                            emptyBeforeHighWatermark = route.equals(emptyLeader) ? emptyBeforeHighWatermark + 1 : 1;
                            emptyLeader = route;
                            if (emptyBeforeHighWatermark >= 3) {
                                throw blocked(partition, offset, "Repeated empty fetch below the committed high watermark");
                            }
                        } else {
                            emptyBeforeHighWatermark = 0;
                            emptyLeader = null;
                        }
                        budget.retry("fetch", offset < offsets.highWatermark()
                                ? "empty below high watermark" : "offset ahead of high watermark");
                        continue;
                    }
                    if (lastCode == Code.OK) {
                        lastCode = Code.UNKNOWN_LEADER_EPOCH;
                    }
                    if (lastCode == Code.OFFSET_OUT_OF_RANGE) {
                        checkRange = true;
                    }
                }

                if (!ElogException.retryable(lastCode) && lastCode != Code.OFFSET_OUT_OF_RANGE) {
                    throw new ElogException(PERMANENT, lastCode, "Broker rejected read: " + lastCode);
                }
                if (ElogException.refreshMetadata(lastCode)) {
                    metadata.invalidate(snapshot);
                }
                reason = lastCode;
            } catch (StatusRuntimeException ex) {
                reason = ex.getStatus().getCode();
                if (!ElogException.retryable(ex.getStatus().getCode())) {
                    throw new ElogException(PERMANENT, null, "Broker transport: " + ex.getStatus().getCode());
                }
                metadata.invalidate(snapshot);
            }
            emptyBeforeHighWatermark = 0;
            emptyLeader = null;
            budget.retry("read", reason);
        }
        throw new ElogException(UNAVAILABLE, lastCode, "Read budget exhausted for partition " + partition);
    }

    private static Offsets checkedOffsets(int partition, Long offset, long start, long hw, long end) {
        if (start < 0 || start > hw || hw > end) {
            throw blocked(partition, offset, "Invalid log start, committed high watermark or log end");
        }
        return new Offsets(start, hw, end);
    }

    private List<ElogRecordDecoder.LogRecord> decode(int partition, long offset, long highWatermark,
                                                     FetchResponse fetched) {
        List<ElogRecordDecoder.LogRecord> records;
        try {
            records = decoder.decode(fetched.getRecords());
        } catch (ElogRecordDecoder.InvalidFrame ex) {
            throw blocked(partition, offset + ex.recordIndex, ex.getMessage());
        }

        long expected = offset;
        for (var record : records) {
            if (record.offset() != expected || record.offset() >= highWatermark) {
                throw blocked(partition, expected, "Noncontiguous or uncommitted record at " + record.offset());
            }
            if (!canonicalKey(record.key()) || ElogProducer.partitionFor(record.key(), partitionCount()) != partition) {
                throw blocked(partition, expected, "Record key is invalid or belongs to another partition");
            }
            expected++;
        }
        return records;
    }

    private static boolean canonicalKey(String key) {
        try {
            return key.length() == 36 && UUID.fromString(key).toString().equals(key);
        } catch (IllegalArgumentException ex) {
            return false;
        }
    }

    private static ElogException blocked(int partition, Long offset, String detail) {
        String location = offset == null ? "" : " at offset " + offset;
        return new ElogException(PARTITION_BLOCKED, null, "Partition " + partition + location + ": " + detail);
    }
}
