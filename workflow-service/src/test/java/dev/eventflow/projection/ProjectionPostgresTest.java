package dev.eventflow.projection;

import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.eventflow.elog.ElogClient;
import dev.eventflow.elog.ElogProducer;
import dev.eventflow.elog.ElogRecordDecoder.LogRecord;
import dev.eventflow.elog.PartitionReader;
import dev.eventflow.workflow.CaseState;
import dev.eventflow.workflow.CommandCodec;
import dev.eventflow.workflow.ExpenseCommand;
import dev.eventflow.workflow.ExpenseReducer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.postgresql.ds.PGSimpleDataSource;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.support.DefaultTransactionStatus;

import java.nio.charset.StandardCharsets;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static dev.eventflow.projection.ProjectionStore.ApplyResult.*;
import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@EnabledIfEnvironmentVariable(named = "EVENTFLOW_TEST_JDBC_URL", matches = ".+")
class ProjectionPostgresTest {
    private static final UUID CASE = UUID.fromString("74adb184-2e88-44d6-a993-1954e980c8ba");
    private static final int PARTITION = ElogProducer.partitionFor(CASE.toString(), 3);
    private static final Instant NOW = Instant.parse("2026-12-20T10:00:00.123456789Z");
    private static final List<PartitionReader.Offsets> BOUNDS =
            Collections.nCopies(3, new PartitionReader.Offsets(0, 50, 50));

    private final CommandCodec codec = new CommandCodec();
    private final List<String> schemas = new ArrayList<>();

    @AfterEach
    void cleanup() {
        var admin = new JdbcTemplate(dataSource());
        schemas.forEach(schema -> admin.execute("DROP SCHEMA " + schema + " CASCADE"));
    }

    @Test
    void rollsBackEverythingWhenCheckpointWriteFails() {
        var db = database();
        db.jdbc.execute("""
                CREATE FUNCTION fail_checkpoint() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'injected checkpoint failure'; END;
                $$
                """);
        db.jdbc.execute("""
                CREATE TRIGGER fail_checkpoint BEFORE UPDATE ON projection_checkpoints
                FOR EACH ROW EXECUTE FUNCTION fail_checkpoint()
                """);

        var command = submission(UUID.randomUUID(), 500_000, NOW);
        var record = record(0, 1, command);
        assertThatThrownBy(() -> db.store.apply(PARTITION, record, 3)).isInstanceOf(DataAccessException.class);
        assertThat(db.store.nextOffset(PARTITION)).isZero();
        assertThat(db.store.current(CASE)).isEmpty();
        assertThat(db.store.history(CASE)).isEmpty();
        assertThat(db.store.receipt(CASE, command.eventId())).isEmpty();

        db.jdbc.execute("DROP TRIGGER fail_checkpoint ON projection_checkpoints");
        assertThat(db.store.apply(PARTITION, record, 3)).isEqualTo(APPLIED);
        assertThat(db.store.nextOffset(PARTITION)).isEqualTo(1);
        assertThat(db.store.history(CASE)).extracting(ProjectionStore.HistoryEntry::version).containsExactly(1, 2);
        assertThat(db.store.current(CASE).orElseThrow().status()).isEqualTo(CaseState.Status.APPROVED);
    }

    @Test
    void resumesDeduplicatesRejectsConflictsAndRebuildsTheSameProjection() {
        var db = database();
        UUID event = UUID.randomUUID();
        var approval = decision(UUID.randomUUID(), ExpenseCommand.Type.APPROVAL_REQUESTED);
        var rejected = decision(UUID.randomUUID(), ExpenseCommand.Type.REJECTION_REQUESTED);
        var records = List.of(record(0, 1, submission(event, 600_000, NOW)),
                record(1, 2, submission(event, 600_000, NOW.plusSeconds(1))),
                record(2, 2, submission(event, 700_000, NOW.plusSeconds(2))),
                record(3, 2, approval), record(4, 2, rejected));
        assertThat(db.store.apply(PARTITION, records.getFirst(), 3)).isEqualTo(APPLIED);

        var resumed = store(db.jdbc);
        resumed.initialize(BOUNDS);
        assertThat(resumed.nextOffset(PARTITION)).isEqualTo(1);
        assertThat(resumed.apply(PARTITION, records.getFirst(), 3)).isEqualTo(ALREADY_PROCESSED);
        assertThat(resumed.nextOffset(PARTITION)).isEqualTo(1);
        assertThat(records.subList(1, 5).stream().map(record -> resumed.apply(PARTITION, record, 3)).toList())
                .containsExactly(DUPLICATE, CONFLICT, APPLIED, REJECTED);

        var current = resumed.current(CASE).orElseThrow();
        assertThat(current.status()).isEqualTo(CaseState.Status.APPROVED);
        assertThat(current.version()).isEqualTo(3);
        assertThat(current.amountMinor()).isEqualTo(600_000);
        assertThat(resumed.state(CASE, 1).orElseThrow().status()).isEqualTo(CaseState.Status.SUBMITTED);
        assertThat(resumed.state(CASE, 2).orElseThrow().status()).isEqualTo(CaseState.Status.PENDING_APPROVAL);
        assertThat(resumed.history(CASE)).extracting(ProjectionStore.HistoryEntry::offset).containsExactly(0L, 0L, 3L);
        var first = resumed.receipt(CASE, event).orElseThrow();
        assertThat(first.offset()).isZero();
        assertThat(first.occurredAt()).isEqualTo(NOW);
        assertThat(resumed.receipt(CASE, rejected.eventId()).orElseThrow().reason())
                .isEqualTo(ExpenseReducer.Rejection.STALE_VERSION);
        assertThat(db.jdbc.queryForObject("SELECT source_offset FROM command_conflicts", Long.class)).isEqualTo(2);
        assertThat(resumed.nextOffset(PARTITION)).isEqualTo(5);

        var rebuilt = database();
        records.forEach(record -> rebuilt.store.apply(PARTITION, record, 3));
        for (String table : List.of("workflow_cases", "workflow_history", "command_receipts",
                "command_conflicts", "projection_checkpoints")) {
            String query = "SELECT to_jsonb(item)::text FROM " + table + " item ORDER BY 1";
            assertThat(rebuilt.jdbc.queryForList(query, String.class)).containsExactlyElementsOf(db.jdbc.queryForList(query, String.class));
        }
    }

    @Test
    void distinguishesRejectedCommandsFromDataThatBlocksThePartition() {
        var db = database();
        var missing = decision(UUID.randomUUID(), ExpenseCommand.Type.REJECTION_REQUESTED);
        assertThat(db.store.apply(PARTITION, record(0, 1, missing), 3)).isEqualTo(REJECTED);
        assertThat(db.store.receipt(CASE, missing.eventId()).orElseThrow().reason())
                .isEqualTo(ExpenseReducer.Rejection.CASE_NOT_FOUND);

        var good = record(1, 1, submission(UUID.randomUUID(), 500_000, NOW));
        var unknown = new LogRecord(1, 1, 0, 1, 1, good.key(),
                good.value().replace("expense-v1", "expense-v2"));
        assertThatExceptionOfType(ProjectionBlocked.class).isThrownBy(() -> db.store.apply(PARTITION, unknown, 3))
                .withMessageContaining("offset 1");
        var gap = new LogRecord(2, 1, 0, 1, 1, good.key(), good.value());
        assertThatExceptionOfType(ProjectionBlocked.class).isThrownBy(() -> db.store.apply(PARTITION, gap, 3))
                .withMessageContaining("expected 1");
        var badKey = new LogRecord(1, 1, 0, 1, 1, UUID.randomUUID().toString(), good.value());
        assertThatExceptionOfType(ProjectionBlocked.class).isThrownBy(() -> db.store.apply(PARTITION, badKey, 3))
                .withMessageContaining("disagree");
        assertThat(db.store.nextOffset(PARTITION)).isEqualTo(1);
        assertThat(db.store.current(CASE)).isEmpty();
    }

    @Test
    void refusesMissingOrInconsistentCheckpointsAndMissingLogHistory() {
        var db = database();
        assertThatExceptionOfType(ProjectionBlocked.class)
                .isThrownBy(() -> db.store.initialize(Collections.nCopies(3, new PartitionReader.Offsets(1, 50, 50))));
        db.store.apply(PARTITION, record(0, 1, submission(UUID.randomUUID(), 300_000, NOW)), 3);
        db.jdbc.update("UPDATE projection_checkpoints SET next_offset = 0 WHERE partition_id = ?", PARTITION);
        assertThatExceptionOfType(ProjectionBlocked.class).isThrownBy(() -> db.store.initialize(BOUNDS))
                .withMessageContaining("Derived rows");
        db.jdbc.update("UPDATE projection_checkpoints SET next_offset = 99 WHERE partition_id = ?", PARTITION);
        assertThatExceptionOfType(ProjectionBlocked.class).isThrownBy(() -> db.store.initialize(BOUNDS))
                .withMessageContaining("log bounds");
        db.jdbc.update("DELETE FROM projection_checkpoints WHERE partition_id = ?", PARTITION);
        assertThatExceptionOfType(ProjectionBlocked.class).isThrownBy(() -> db.store.initialize(BOUNDS))
                .withMessageContaining("Incomplete");
        db.jdbc.update("DELETE FROM projection_checkpoints");
        assertThatExceptionOfType(ProjectionBlocked.class).isThrownBy(() -> db.store.initialize(BOUNDS))
                .withMessageContaining("empty projection");
    }

    @Test
    void workerRecoversFromTransactionCreationAndUnconfirmedCommit() {
        var db = database();
        var begins = new AtomicInteger();
        var commits = new AtomicInteger();
        var manager = new JdbcTransactionManager(db.jdbc.getDataSource()) {
            @Override
            protected void doBegin(Object transaction, TransactionDefinition definition) {
                if (begins.incrementAndGet() == 2) {
                    throw new CannotCreateTransactionException("Injected begin failure",
                            new SQLTransientConnectionException("Disconnected", "08006"));
                }
                super.doBegin(transaction, definition);
            }

            @Override
            protected void doCommit(DefaultTransactionStatus status) {
                super.doCommit(status);
                if (commits.incrementAndGet() == 2) {
                    throw new TransactionSystemException("Injected lost commit response",
                            new SQLTransientConnectionException("Disconnected", "08006"));
                }
            }
        };
        var store = new ProjectionStore(db.jdbc, manager, codec,
                JsonMapper.builder().addModule(new JavaTimeModule()).build());

        var submission = submission(UUID.randomUUID(), 600_000, NOW);
        var approval = decision(UUID.randomUUID(), ExpenseCommand.Type.APPROVAL_REQUESTED);
        var records = List.of(record(0, 1, submission), record(1, 1, approval));
        var requestedOffsets = new CopyOnWriteArrayList<Long>();
        var reader = mock(PartitionReader.class);
        when(reader.partitionCount()).thenReturn(3);
        when(reader.listOffsets(anyInt())).thenAnswer(call -> workerBounds(call.getArgument(0)));
        when(reader.fetch(anyInt(), anyLong())).thenAnswer(call -> {
            int partition = call.getArgument(0);
            long offset = call.getArgument(1);
            if (partition != PARTITION) {
                return new PartitionReader.Batch(workerBounds(partition), List.of());
            }
            requestedOffsets.add(offset);
            return new PartitionReader.Batch(workerBounds(partition), records.subList((int) offset, records.size()));
        });
        var client = mock(ElogClient.class);
        when(client.reader()).thenReturn(reader);
        var meters = new SimpleMeterRegistry();
        var worker = new ProjectionWorker(client, store, mock(Flyway.class), meters);
        worker.start();
        try {
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                    assertThat(store.nextOffset(PARTITION)).isEqualTo(2);
                    assertThat(store.history(CASE)).extracting(ProjectionStore.HistoryEntry::version)
                            .containsExactly(1, 2, 3);
                    assertThat(store.receipt(CASE, submission.eventId()).orElseThrow().offset()).isZero();
                    assertThat(store.receipt(CASE, approval.eventId()).orElseThrow().offset()).isEqualTo(1);
                    assertThat(requestedOffsets).startsWith(0L, 0L, 1L);
                    assertThat(worker.isReady()).isTrue();
                    assertThat(meters.get("eventflow.commands.applied").counter().count()).isEqualTo(1);
                    assertThat(meters.get("eventflow.commands.duplicates").counter().count()).isZero();
                    assertThat(meters.get("eventflow.projection.lag")
                            .tag("partition", Integer.toString(PARTITION)).gauge().value()).isZero();
            });
        } finally {
            worker.stop();
            meters.close();
        }
    }

    private static PartitionReader.Offsets workerBounds(int partition) {
        return partition == PARTITION ? new PartitionReader.Offsets(0, 2, 2) : new PartitionReader.Offsets(0, 0, 0);
    }

    private Database database() {
        String schema = "elog_test_" + UUID.randomUUID().toString().replace("-", "");
        schemas.add(schema);
        var source = dataSource();
        source.setCurrentSchema(schema);
        Flyway.configure().dataSource(source).schemas(schema).load().migrate();
        var jdbc = new JdbcTemplate(source);
        var store = store(jdbc);
        store.initialize(BOUNDS);
        return new Database(jdbc, store);
    }

    private ProjectionStore store(JdbcTemplate jdbc) {
        return new ProjectionStore(jdbc, new JdbcTransactionManager(jdbc.getDataSource()), codec,
                JsonMapper.builder().addModule(new JavaTimeModule()).build());
    }

    private static PGSimpleDataSource dataSource() {
        var source = new PGSimpleDataSource();
        source.setUrl(System.getenv("EVENTFLOW_TEST_JDBC_URL"));
        source.setUser(System.getenv("EVENTFLOW_TEST_DB_USER"));
        source.setPassword(System.getenv("EVENTFLOW_TEST_DB_PASSWORD"));
        return source;
    }

    private LogRecord record(long offset, long producerId, ExpenseCommand command) {
        return new LogRecord(offset, 1, command.occurredAt().toEpochMilli(), producerId, 0,
                CASE.toString(), new String(codec.encode(command), StandardCharsets.UTF_8));
    }

    private static ExpenseCommand submission(UUID event, long amount, Instant time) {
        return new ExpenseCommand(1, event, CASE, ExpenseCommand.Type.EXPENSE_SUBMITTED, "expense-v1",
                0, "employee-17", time, new ExpenseCommand.Submission(amount, "INR", "Travel"));
    }

    private static ExpenseCommand decision(UUID event, ExpenseCommand.Type type) {
        return new ExpenseCommand(1, event, CASE, type, "expense-v1",
                2, "manager-2", NOW.plusSeconds(3), new ExpenseCommand.Decision(null));
    }

    private record Database(JdbcTemplate jdbc, ProjectionStore store) {}
}
