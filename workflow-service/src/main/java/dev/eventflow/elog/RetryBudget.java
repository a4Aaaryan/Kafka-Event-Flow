package dev.eventflow.elog;

import io.grpc.Deadline;
import io.grpc.stub.AbstractStub;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

final class RetryBudget {
    private static final Logger LOG = LoggerFactory.getLogger(RetryBudget.class);
    private final Deadline deadline;
    private final long rpcMillis;
    private final Runnable retried;
    private long backoffMillis = 100;

    RetryBudget(Duration duration, Duration rpcTimeout, Runnable retried) {
        deadline = Deadline.after(duration.toNanos(), TimeUnit.NANOSECONDS);
        rpcMillis = rpcTimeout.toMillis();
        this.retried = retried;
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

    void retry(String operation, Object reason) {
        if (!hasTime()) {
            return;
        }
        try {
            TimeUnit.NANOSECONDS.sleep(Math.min(remainingNanos(), TimeUnit.MILLISECONDS.toNanos(backoffMillis)));
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
        backoffMillis = Math.min(500, backoffMillis * 2);
        if (hasTime()) {
            retried.run();
            LOG.atDebug().addKeyValue("operation", operation).addKeyValue("reason", reason).log("Retrying event log request");
        }
    }
}
