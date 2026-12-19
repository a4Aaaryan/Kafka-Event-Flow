package dev.eventflow.elog;

import elog.pb.Elog.Code;
import io.grpc.Status;

public final class ElogException extends RuntimeException {
    public enum Kind {
        UNAVAILABLE, DELIVERY_UNCERTAIN, PERMANENT, PARTITION_BLOCKED
    }

    private final Kind kind;
    private final Code code;

    ElogException(Kind kind, Code code, String message) {
        super(message);
        this.kind = kind;
        this.code = code;
    }

    public Kind kind() {
        return kind;
    }

    public Code code() {
        return code;
    }

    static boolean retryable(Code code) {
        return switch (code) {
            case NOT_LEADER, FENCED_LEADER_EPOCH, UNKNOWN_LEADER_EPOCH, BROKER_FENCED,
                 STALE_BROKER_EPOCH, UNKNOWN_TOPIC_OR_PARTITION, LEADER_NOT_AVAILABLE,
                 NOT_ENOUGH_REPLICAS, REQUEST_TIMED_OUT -> true;
            default -> false;
        };
    }

    static boolean refreshMetadata(Code code) {
        return switch (code) {
            case NOT_LEADER, FENCED_LEADER_EPOCH, UNKNOWN_LEADER_EPOCH, BROKER_FENCED,
                 STALE_BROKER_EPOCH, UNKNOWN_TOPIC_OR_PARTITION, LEADER_NOT_AVAILABLE,
                 OFFSET_OUT_OF_RANGE -> true;
            default -> false;
        };
    }

    static boolean retryable(Status.Code code) {
        return switch (code) {
            case UNAVAILABLE, DEADLINE_EXCEEDED, CANCELLED, INTERNAL, UNKNOWN, ABORTED -> true;
            default -> false;
        };
    }
}
