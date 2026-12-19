package dev.eventflow.projection;

import dev.eventflow.elog.ElogClient;
import dev.eventflow.elog.ElogException;
import dev.eventflow.elog.PartitionReader;
import io.micrometer.core.instrument.Counter;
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
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@Component("projection")
public class ProjectionWorker implements SmartLifecycle, HealthIndicator {
    private static final Logger LOG = LoggerFactory.getLogger(ProjectionWorker.class);
    private static final int MAX_BATCH_RECORDS = 32;

    private final PartitionReader reader;
    private final ProjectionStore store;
    private final Flyway flyway;
    private final Counter duplicates;
    private final Set<Integer> blocked = ConcurrentHashMap.newKeySet();
    private volatile boolean running;
    private volatile boolean initialized;
    private volatile boolean startupBlocked;
    private Thread worker;

    public ProjectionWorker(ElogClient client, ProjectionStore store, Flyway flyway, MeterRegistry meters) {
        reader = client.reader();
        this.store = store;
        this.flyway = flyway;
        duplicates = meters.counter("eventflow.commands.duplicates");
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        initialized = false;
        startupBlocked = false;
        blocked.clear();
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
            LOG.error("Projection worker terminated unexpectedly", ex);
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
            } catch (DataAccessException | FlywayException ex) {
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
                    backoff[partition] = 0;
                } catch (ProjectionBlocked | DataIntegrityViolationException ex) {
                    block(partition, ex);
                } catch (ElogException ex) {
                    if (ex.kind() == ElogException.Kind.PARTITION_BLOCKED || ex.kind() == ElogException.Kind.PERMANENT) {
                        block(partition, ex);
                    } else {
                        backoff[partition] = retry(partition, backoff[partition], ex);
                    }
                } catch (DataAccessException ex) {
                    backoff[partition] = retry(partition, backoff[partition], ex);
                }
                nextPoll[partition] = System.nanoTime() + backoff[partition] * 1_000_000L;
            }
            Thread.sleep(25);
        }
    }

    private void pollPartition(int partition, int partitions) {
        long offset = store.nextOffset(partition);
        var records = reader.fetch(partition, offset).records();
        int count = Math.min(records.size(), MAX_BATCH_RECORDS);
        for (int index = 0; index < count && running; index++) {
            if (store.apply(partition, records.get(index), partitions) == ProjectionStore.ApplyResult.DUPLICATE) {
                duplicates.increment();
            }
        }
    }

    private void blockStartup(RuntimeException ex) {
        startupBlocked = true;
        LOG.error("Projection initialization blocked: {}", ex.getMessage());
    }

    private void block(int partition, RuntimeException ex) {
        if (running && blocked.add(partition)) {
            LOG.atError().addKeyValue("partition", partition).log("Projection blocked: {}", ex.getMessage());
        }
    }

    private static int retry(int partition, int previous, RuntimeException ex) {
        if (previous == 0 && !Thread.currentThread().isInterrupted()) {
            LOG.atWarn().addKeyValue("partition", partition).log("Projection will retry: {}", ex.getClass().getSimpleName());
        }
        return previous == 0 ? 100 : Math.min(2_000, previous * 2);
    }

    private static void logStartupRetry(RuntimeException ex, int backoff) {
        if (backoff == 100) {
            LOG.warn("Projection initialization will retry: {}", ex.getClass().getSimpleName());
        }
    }
}
