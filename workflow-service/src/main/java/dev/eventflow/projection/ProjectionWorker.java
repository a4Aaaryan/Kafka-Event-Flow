package dev.eventflow.projection;

import dev.eventflow.elog.ElogClient;
import dev.eventflow.elog.ElogException;
import dev.eventflow.elog.PartitionReader;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.FlywayException;
import org.flywaydb.core.api.exception.FlywayValidateException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.context.SmartLifecycle;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.TransactionTimedOutException;

import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReferenceArray;

@Component("projection")
public class ProjectionWorker implements SmartLifecycle, HealthIndicator {
    private static final Logger LOG = LoggerFactory.getLogger(ProjectionWorker.class);
    private static final int MAX_BATCH_RECORDS = 32;
    private static final long STALE_AFTER_NANOS = Duration.ofSeconds(15).toNanos();
    private static final Set<String> RETRYABLE_SQL_STATES = Set.of("53000", "53300", "55P03", "57014",
            "57P01", "57P02", "57P03");

    private record Observation(long highWatermark, long checkpoint, long unixSeconds, long observedAt,
                               boolean available) {}

    private final PartitionReader reader;
    private final ProjectionStore store;
    private final Flyway flyway;
    private final Map<ProjectionStore.ApplyResult, Counter> outcomes = new EnumMap<>(ProjectionStore.ApplyResult.class);
    private final AtomicReferenceArray<Observation> observations;
    private final Set<Integer> blocked = ConcurrentHashMap.newKeySet();
    private volatile boolean running;
    private volatile boolean initialized;
    private volatile boolean startupBlocked;
    private Thread worker;

    public ProjectionWorker(ElogClient client, ProjectionStore store, Flyway flyway, MeterRegistry meters) {
        reader = client.reader();
        this.store = store;
        this.flyway = flyway;
        outcomes.put(ProjectionStore.ApplyResult.APPLIED, meters.counter("eventflow.commands.applied"));
        outcomes.put(ProjectionStore.ApplyResult.REJECTED, meters.counter("eventflow.commands.rejected"));
        outcomes.put(ProjectionStore.ApplyResult.DUPLICATE, meters.counter("eventflow.commands.duplicates"));
        outcomes.put(ProjectionStore.ApplyResult.CONFLICT, meters.counter("eventflow.commands.conflicts"));
        int partitions = reader.partitionCount();
        observations = new AtomicReferenceArray<>(partitions);
        for (int partition = 0; partition < partitions; partition++) {
            int index = partition;
            String tag = Integer.toString(partition);
            Gauge.builder("eventflow.projection.lag", this, worker -> worker.lag(index))
                    .description("Committed high watermark minus the durable projection checkpoint")
                    .tag("partition", tag).register(meters);
            Gauge.builder("eventflow.projection.last.observation.timestamp", this, worker -> worker.timestamp(index))
                    .description("Unix time of the last successful projection poll").baseUnit("seconds")
                    .tag("partition", tag).register(meters);
            Gauge.builder("eventflow.projection.observation.available", this, worker -> worker.fresh(index) ? 1 : 0)
                    .description("Whether the partition has a fresh and consistent projection observation")
                    .tag("partition", tag).register(meters);
        }
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        initialized = false;
        startupBlocked = false;
        blocked.clear();
        for (int index = 0; index < observations.length(); index++) {
            observations.set(index, null);
        }
        running = true;
        worker = Thread.ofPlatform().name("eventflow-projector").daemon().start(this::run);
    }

    @Override
    public synchronized void stop() {
        running = false;
        if (worker == null) {
            return;
        }
        worker.interrupt();
        try {
            worker.join(12_000);
            if (worker.isAlive()) {
                LOG.error("Projector did not stop within its shutdown budget");
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    public boolean isReady() {
        return running && initialized && !startupBlocked && blocked.isEmpty();
    }

    @Override
    public Health health() {
        return isReady() ? Health.up().build() : Health.outOfService().build();
    }

    private void run() {
        try {
            initialize();
            if (initialized) {
                poll();
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException ex) {
            LOG.atError().addKeyValue("failure", ex.getClass().getSimpleName()).log("Projection worker terminated unexpectedly");
        } finally {
            running = false;
        }
    }

    private void initialize() throws InterruptedException {
        int backoff = 100;
        boolean migrated = false;
        while (running) {
            try {
                if (!migrated) {
                    flyway.migrate();
                    migrated = true;
                }
                var offsets = new ArrayList<PartitionReader.Offsets>();
                for (int partition = 0; partition < reader.partitionCount() && running; partition++) {
                    offsets.add(reader.listOffsets(partition));
                }
                if (running) {
                    store.initialize(offsets);
                    initialized = true;
                    LOG.info("Projection initialized");
                }
                return;
            } catch (ProjectionBlocked | FlywayValidateException | DataIntegrityViolationException ex) {
                blockStartup(ex);
                return;
            } catch (ElogException ex) {
                if (ex.kind() != ElogException.Kind.UNAVAILABLE) {
                    blockStartup(ex);
                    return;
                }
                logStartupRetry(ex, backoff);
            } catch (DataAccessException | TransactionException | FlywayException ex) {
                if (!retryableDatabaseFailure(ex)) {
                    blockStartup(ex);
                    return;
                }
                logStartupRetry(ex, backoff);
            }
            Thread.sleep(backoff);
            backoff = Math.min(2_000, backoff * 2);
        }
    }

    private void poll() throws InterruptedException {
        int partitions = reader.partitionCount();
        int[] backoff = new int[partitions];
        long[] nextPoll = new long[partitions];
        while (running) {
            for (int partition = 0; partition < partitions && running; partition++) {
                if (blocked.contains(partition) || (backoff[partition] != 0 && nextPoll[partition] - System.nanoTime() > 0)) {
                    continue;
                }
                try {
                    pollPartition(partition, partitions);
                    if (backoff[partition] != 0) {
                        LOG.atInfo().addKeyValue("partition", partition).log("Projection polling recovered");
                    }
                    backoff[partition] = 0;
                } catch (ProjectionBlocked | DataIntegrityViolationException ex) {
                    block(partition, ex);
                } catch (ElogException ex) {
                    if (ex.kind() == ElogException.Kind.PARTITION_BLOCKED || ex.kind() == ElogException.Kind.PERMANENT) {
                        block(partition, ex);
                    } else {
                        backoff[partition] = retry(partition, backoff[partition], ex);
                    }
                } catch (DataAccessException | TransactionException ex) {
                    if (retryableDatabaseFailure(ex)) {
                        backoff[partition] = retry(partition, backoff[partition], ex);
                    } else {
                        block(partition, ex);
                    }
                }
                nextPoll[partition] = System.nanoTime() + backoff[partition] * 1_000_000L;
            }
            Thread.sleep(25);
        }
    }

    private void pollPartition(int partition, int partitions) {
        // This is also the entry point after a failed or unconfirmed transaction.
        long offset = store.nextOffset(partition);
        var batch = reader.fetch(partition, offset);
        var records = batch.records();
        int count = Math.min(records.size(), MAX_BATCH_RECORDS);
        for (int index = 0; index < count && running; index++) {
            var record = records.get(index);
            try {
                var outcome = store.apply(partition, record, partitions);
                var counter = outcomes.get(outcome);
                if (counter != null) {
                    counter.increment();
                    var log = outcome == ProjectionStore.ApplyResult.CONFLICT ? LOG.atWarn() : LOG.atDebug();
                    log.addKeyValue("partition", partition).addKeyValue("offset", record.offset())
                            .addKeyValue("outcome", outcome).log("Projected workflow command");
                }
            } catch (DataAccessException | TransactionException ex) {
                var log = retryableDatabaseFailure(ex) ? LOG.atDebug() : LOG.atError();
                log.addKeyValue("partition", partition).addKeyValue("offset", record.offset())
                        .addKeyValue("failure", ex.getClass().getSimpleName()).log("Projection transaction failed");
                throw ex;
            }
        }
        long checkpoint = count == 0 ? offset : store.nextOffset(partition);
        observations.set(partition, new Observation(batch.offsets().highWatermark(), checkpoint,
                Instant.now().getEpochSecond(), System.nanoTime(), true));
    }

    private double lag(int partition) {
        var observation = observations.get(partition);
        return fresh(observation) ? (double) (observation.highWatermark() - observation.checkpoint()) : Double.NaN;
    }

    private double timestamp(int partition) {
        var observation = observations.get(partition);
        return observation == null ? Double.NaN : observation.unixSeconds();
    }

    private boolean fresh(int partition) {
        return fresh(observations.get(partition));
    }

    private boolean fresh(Observation observation) {
        return running && observation != null && observation.available()
                && observation.checkpoint() <= observation.highWatermark()
                && System.nanoTime() - observation.observedAt() <= STALE_AFTER_NANOS;
    }

    private void markUnavailable(int partition) {
        var previous = observations.get(partition);
        if (previous != null) {
            observations.set(partition, new Observation(previous.highWatermark(), previous.checkpoint(),
                    previous.unixSeconds(), previous.observedAt(), false));
        }
    }

    private static boolean retryableDatabaseFailure(RuntimeException failure) {
        if (failure instanceof TransactionSystemException transaction) {
            Throwable original = transaction.getApplicationException();
            if (original instanceof RuntimeException applicationFailure && !retryableDatabaseFailure(applicationFailure)) {
                return false;
            }
        }
        boolean transientType = false;
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof ProjectionBlocked || cause instanceof DataIntegrityViolationException
                    || cause instanceof FlywayValidateException) {
                return false;
            }
            if (cause instanceof SQLException sql && sql.getSQLState() != null) {
                String state = sql.getSQLState();
                if (!(state.startsWith("08") || state.startsWith("40")
                        || RETRYABLE_SQL_STATES.contains(state))) {
                    return false;
                }
                transientType = true;
            }
            transientType |= cause instanceof TransientDataAccessException
                    || cause instanceof RecoverableDataAccessException || cause instanceof TransactionTimedOutException
                    || cause instanceof SQLTransientException || cause instanceof SQLRecoverableException;
        }
        return transientType;
    }

    private void blockStartup(RuntimeException ex) {
        startupBlocked = true;
        LOG.atError().addKeyValue("failure", ex.getClass().getSimpleName())
                .addKeyValue("reason", safeReason(ex)).log("Projection initialization blocked");
    }

    private void block(int partition, RuntimeException ex) {
        markUnavailable(partition);
        if (running && blocked.add(partition)) {
            LOG.atError().addKeyValue("partition", partition).addKeyValue("failure", ex.getClass().getSimpleName())
                    .addKeyValue("reason", safeReason(ex)).log("Projection blocked");
        }
    }

    private static String safeReason(RuntimeException ex) {
        return ex instanceof ProjectionBlocked || ex instanceof ElogException ? ex.getMessage() : ex.getClass().getSimpleName();
    }

    private int retry(int partition, int previous, RuntimeException ex) {
        markUnavailable(partition);
        if (previous == 0 && !Thread.currentThread().isInterrupted()) {
            LOG.atWarn().addKeyValue("partition", partition).addKeyValue("reason", safeReason(ex))
                    .log("Projection polling will retry");
        }
        return previous == 0 ? 100 : Math.min(2_000, previous * 2);
    }

    private static void logStartupRetry(RuntimeException ex, int backoff) {
        if (backoff == 100) {
            LOG.warn("Projection initialization will retry: {}", ex.getClass().getSimpleName());
        }
    }
}
