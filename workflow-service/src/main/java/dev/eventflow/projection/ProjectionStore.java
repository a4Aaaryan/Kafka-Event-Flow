package dev.eventflow.projection;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.eventflow.elog.ElogProducer;
import dev.eventflow.elog.ElogRecordDecoder.LogRecord;
import dev.eventflow.elog.PartitionReader;
import dev.eventflow.workflow.CaseState;
import dev.eventflow.workflow.CommandCodec;
import dev.eventflow.workflow.ExpenseCommand;
import dev.eventflow.workflow.ExpenseReducer;
import org.springframework.dao.support.DataAccessUtils;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class ProjectionStore {
    public enum ReceiptOutcome { APPLIED, REJECTED }
    enum ApplyResult { APPLIED, REJECTED, DUPLICATE, CONFLICT, ALREADY_PROCESSED }

    public record Receipt(UUID caseId, UUID eventId, @JsonIgnore String semanticHash, ReceiptOutcome outcome,
                          ExpenseReducer.Rejection reason, Integer resultingVersion, String topic, int partition,
                          long offset, Instant occurredAt) {}

    public record HistoryEntry(int version, UUID eventId, CaseState.Status transitionType, CaseState stateAfter,
                               String topic, int partition, long offset, Instant occurredAt) {}

    private record Checkpoint(String topic, int partition, long offset) {}

    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;
    private final CommandCodec commands;
    private final ObjectMapper json;

    public ProjectionStore(JdbcTemplate jdbc, PlatformTransactionManager manager, CommandCodec commands, ObjectMapper json) {
        this.jdbc = jdbc;
        this.commands = commands;
        this.json = json;
        transactions = new TransactionTemplate(manager);
        transactions.setTimeout(5);
    }

    void initialize(List<PartitionReader.Offsets> offsets) {
        transactions.executeWithoutResult(transaction -> {
            jdbc.execute("LOCK TABLE projection_checkpoints IN SHARE ROW EXCLUSIVE MODE");
            var rows = jdbc.query("SELECT * FROM projection_checkpoints ORDER BY partition_id",
                    (rs, row) -> new Checkpoint(rs.getString("topic"), rs.getInt("partition_id"), rs.getLong("next_offset")));
            if (rows.isEmpty()) {
                initializeFresh(offsets);
                return;
            }
            if (rows.size() != offsets.size()) {
                throw new ProjectionBlocked("Incomplete checkpoint set");
            }
            for (int partition = 0; partition < offsets.size(); partition++) {
                validateCheckpoint(rows.get(partition), partition, offsets.get(partition));
            }
            Boolean inconsistent = jdbc.queryForObject("""
                    SELECT EXISTS (
                      SELECT 1 FROM (
                        SELECT topic, partition_id, source_offset FROM command_receipts
                        UNION ALL SELECT topic, partition_id, source_offset FROM workflow_history
                        UNION ALL SELECT topic, partition_id, source_offset FROM command_conflicts
                      ) AS derived
                      LEFT JOIN projection_checkpoints checkpoints USING (topic, partition_id)
                      WHERE checkpoints.next_offset IS NULL OR derived.source_offset >= checkpoints.next_offset
                    )
                    """, Boolean.class);
            if (Boolean.TRUE.equals(inconsistent)) {
                throw new ProjectionBlocked("Derived rows disagree with checkpoint offsets");
            }
        });
    }

    private void initializeFresh(List<PartitionReader.Offsets> offsets) {
        Boolean containsData = jdbc.queryForObject("""
                SELECT EXISTS (SELECT 1 FROM workflow_cases UNION ALL SELECT 1 FROM workflow_history
                    UNION ALL SELECT 1 FROM command_receipts UNION ALL SELECT 1 FROM command_conflicts)
                """, Boolean.class);
        if (Boolean.TRUE.equals(containsData) || offsets.stream().anyMatch(offset -> offset.logStart() != 0)) {
            throw new ProjectionBlocked("Fresh checkpoints require an empty projection and full history from offset zero");
        }
        for (int partition = 0; partition < offsets.size(); partition++) {
            jdbc.update("INSERT INTO projection_checkpoints (topic, partition_id, next_offset) VALUES (?, ?, 0)",
                    PartitionReader.TOPIC, partition);
        }
    }

    private static void validateCheckpoint(Checkpoint row, int partition, PartitionReader.Offsets offsets) {
        if (!PartitionReader.TOPIC.equals(row.topic()) || row.partition() != partition
                || row.offset() < offsets.logStart() || row.offset() > offsets.logEnd()) {
            throw new ProjectionBlocked("Checkpoint for partition " + partition + " falls outside confirmed log bounds");
        }
    }

    long nextOffset(int partition) {
        return checkpoint(partition, false);
    }

    private long checkpoint(int partition, boolean lock) {
        String sql = "SELECT next_offset FROM projection_checkpoints WHERE topic = ? AND partition_id = ?";
        return DataAccessUtils.optionalResult(jdbc.queryForList(lock ? sql + " FOR UPDATE" : sql, Long.class,
                        PartitionReader.TOPIC, partition))
                .orElseThrow(() -> new ProjectionBlocked("Missing checkpoint for partition " + partition));
    }

    ApplyResult apply(int partition, LogRecord record, int partitionCount) {
        return transactions.execute(transaction -> {
            long next = checkpoint(partition, true);
            if (record.offset() < next) {
                return ApplyResult.ALREADY_PROCESSED;
            }
            if (record.offset() != next || next == Long.MAX_VALUE) {
                throw new ProjectionBlocked("Unexpected record offset " + record.offset() + ", expected " + next);
            }
            ExpenseCommand command = decode(partition, record, partitionCount);
            String hash = commands.semanticHash(command);
            ApplyResult result = applyCommand(partition, record.offset(), command, hash);
            jdbc.update("UPDATE projection_checkpoints SET next_offset = ? WHERE topic = ? AND partition_id = ?",
                    next + 1, PartitionReader.TOPIC, partition);
            return result;
        });
    }

    private ExpenseCommand decode(int partition, LogRecord record, int partitionCount) {
        ExpenseCommand command;
        try {
            command = commands.decode(record.value());
        } catch (IllegalArgumentException ex) {
            throw new ProjectionBlocked("Invalid command envelope at offset " + record.offset());
        }
        if (!command.caseId().toString().equals(record.key())
                || ElogProducer.partitionFor(record.key(), partitionCount) != partition) {
            throw new ProjectionBlocked("Record key, command case ID and partition disagree at offset " + record.offset());
        }
        return command;
    }

    private ApplyResult applyCommand(int partition, long offset, ExpenseCommand command, String hash) {
        var existing = receipt(command.caseId(), command.eventId());
        if (existing.isPresent()) {
            String original = existing.get().semanticHash();
            if (original.equals(hash)) {
                return ApplyResult.DUPLICATE;
            }
            jdbc.update("""
                    INSERT INTO command_conflicts
                      (topic, partition_id, source_offset, case_id, event_id, incoming_hash, existing_hash, reason)
                    VALUES (?, ?, ?, ?, ?, ?, ?, 'EVENT_ID_CONFLICT')
                    """, PartitionReader.TOPIC, partition, offset, command.caseId(), command.eventId(), hash, original);
            return ApplyResult.CONFLICT;
        }

        var previous = findCase(command.caseId(), true).orElse(null);
        var outcome = ExpenseReducer.apply(previous, command);
        if (outcome.rejection() != null) {
            insertReceipt(command, hash, ReceiptOutcome.REJECTED, outcome.rejection(), null, partition, offset);
            return ApplyResult.REJECTED;
        }

        CaseState current = outcome.transitions().getLast();
        saveCase(current);
        for (CaseState state : outcome.transitions()) {
            jdbc.update("""
                    INSERT INTO workflow_history
                      (case_id, version, event_id, transition_type, state_after, topic, partition_id, source_offset, occurred_at)
                    VALUES (?, ?, ?, ?, CAST(? AS jsonb), ?, ?, ?, ?)
                    """, command.caseId(), state.version(), command.eventId(), state.status().name(), serialize(state),
                    PartitionReader.TOPIC, partition, offset, command.occurredAt().toString());
        }
        insertReceipt(command, hash, ReceiptOutcome.APPLIED, null, current.version(), partition, offset);
        return ApplyResult.APPLIED;
    }

    private void saveCase(CaseState state) {
        jdbc.update("""
                INSERT INTO workflow_cases
                  (case_id, state, version, policy_version, amount_minor, currency, employee_id, description, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (case_id) DO UPDATE SET state = EXCLUDED.state, version = EXCLUDED.version,
                                                  updated_at = EXCLUDED.updated_at
                """, state.caseId(), state.status().name(), state.version(), state.policyVersion(), state.amountMinor(),
                state.currency(), state.employeeId(), state.description(), state.createdAt().toString(), state.updatedAt().toString());
    }

    private void insertReceipt(ExpenseCommand command, String hash, ReceiptOutcome outcome, ExpenseReducer.Rejection reason,
                               Integer version, int partition, long offset) {
        jdbc.update("""
                INSERT INTO command_receipts
                  (case_id, event_id, semantic_hash, outcome, reason, resulting_version, topic, partition_id, source_offset, occurred_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, command.caseId(), command.eventId(), hash, outcome.name(), reason == null ? null : reason.name(),
                version, PartitionReader.TOPIC, partition, offset, command.occurredAt().toString());
    }

    public Optional<Receipt> receipt(UUID caseId, UUID eventId) {
        return DataAccessUtils.optionalResult(jdbc.query("""
                SELECT * FROM command_receipts WHERE case_id = ? AND event_id = ?
                """, (rs, row) -> {
            String reason = rs.getString("reason");
            return new Receipt(caseId, eventId, rs.getString("semantic_hash"),
                    ReceiptOutcome.valueOf(rs.getString("outcome")),
                    reason == null ? null : ExpenseReducer.Rejection.valueOf(reason),
                    rs.getObject("resulting_version", Integer.class), rs.getString("topic"),
                    rs.getInt("partition_id"), rs.getLong("source_offset"), instant(rs, "occurred_at"));
        }, caseId, eventId));
    }

    public Optional<CaseState> current(UUID caseId) {
        return findCase(caseId, false);
    }

    private Optional<CaseState> findCase(UUID caseId, boolean lock) {
        String sql = "SELECT * FROM workflow_cases WHERE case_id = ?";
        return DataAccessUtils.optionalResult(jdbc.query(lock ? sql + " FOR UPDATE" : sql,
                (rs, row) -> new CaseState(caseId, CaseState.Status.valueOf(rs.getString("state")), rs.getInt("version"),
                        rs.getString("policy_version"), rs.getLong("amount_minor"), rs.getString("currency"),
                        rs.getString("employee_id"), rs.getString("description"), instant(rs, "created_at"),
                        instant(rs, "updated_at")), caseId));
    }

    public List<HistoryEntry> history(UUID caseId) {
        return jdbc.query("SELECT * FROM workflow_history WHERE case_id = ? ORDER BY version",
                (rs, row) -> new HistoryEntry(rs.getInt("version"), rs.getObject("event_id", UUID.class),
                        CaseState.Status.valueOf(rs.getString("transition_type")), snapshot(rs), rs.getString("topic"),
                        rs.getInt("partition_id"), rs.getLong("source_offset"), instant(rs, "occurred_at")), caseId);
    }

    public Optional<CaseState> state(UUID caseId, int version) {
        return DataAccessUtils.optionalResult(jdbc.query("""
                SELECT state_after FROM workflow_history WHERE case_id = ? AND version = ?
                """, (rs, row) -> snapshot(rs), caseId, version));
    }

    private String serialize(CaseState state) {
        try {
            return json.writeValueAsString(state);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Unable to serialize projection state", ex);
        }
    }

    private CaseState snapshot(ResultSet rs) throws SQLException {
        try {
            return json.readValue(rs.getString("state_after"), CaseState.class);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Invalid projection snapshot", ex);
        }
    }

    private static Instant instant(ResultSet rs, String column) throws SQLException {
        return Instant.parse(rs.getString(column));
    }
}
