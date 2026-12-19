package dev.eventflow.elog;

import io.grpc.Deadline;
import io.grpc.stub.AbstractStub;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

final class RetryBudget {
    private final Deadline deadline;
    private final long rpcMillis;
    private long backoffMillis = 100;

    RetryBudget(Duration duration, Duration rpcTimeout) {
        deadline = Deadline.after(duration.toNanos(), TimeUnit.NANOSECONDS);
        rpcMillis = rpcTimeout.toMillis();
    }

    <T extends AbstractStub<T>> T limit(T stub) {
        return stub.withDeadline(deadline.minimum(Deadline.after(rpcMillis, TimeUnit.MILLISECONDS)));
    }

    long remainingNanos() {
        return Math.max(0, deadline.timeRemaining(TimeUnit.NANOSECONDS));
    }

    boolean hasTime() {
        return !deadline.isExpired() && !Thread.currentThread().isInterrupted();
    }

    boolean pause() {
        if (!hasTime()) {
            return false;
        }
        try {
            TimeUnit.NANOSECONDS.sleep(Math.min(remainingNanos(), TimeUnit.MILLISECONDS.toNanos(backoffMillis)));
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
        backoffMillis = Math.min(500, backoffMillis * 2);
        return hasTime();
    }
}
