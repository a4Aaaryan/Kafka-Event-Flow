package dev.eventflow.workflow;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.cfg.CoercionAction;
import com.fasterxml.jackson.databind.cfg.CoercionInputShape;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.type.LogicalType;

import java.time.Instant;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.format.DateTimeParseException;
import java.util.HexFormat;
import java.util.UUID;

import static dev.eventflow.workflow.ExpenseCommand.POLICY_VERSION;
import static dev.eventflow.workflow.ExpenseCommand.SCHEMA_VERSION;

public final class CommandCodec {
    private final ObjectMapper json = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS, DeserializationFeature.FAIL_ON_NUMBERS_FOR_ENUMS,
                    DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
            .build();
    private final ObjectMapper canonical = JsonMapper.builder().enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY).build();

    public CommandCodec() {
        rejectNontextScalars(json);
    }

    public static void rejectNontextScalars(ObjectMapper mapper) {
        mapper.coercionConfigFor(LogicalType.Textual)
                .setCoercion(CoercionInputShape.Integer, CoercionAction.Fail)
                .setCoercion(CoercionInputShape.Float, CoercionAction.Fail)
                .setCoercion(CoercionInputShape.Boolean, CoercionAction.Fail);
    }

    public byte[] encode(ExpenseCommand command) {
        var envelope = new Envelope(command.schemaVersion(), command.eventId().toString(), command.caseId().toString(),
                command.type(), command.policyVersion(), command.expectedVersion(), command.actorId(),
                command.occurredAt().toString(), json.valueToTree(command.payload()));
        try {
            return json.writeValueAsBytes(envelope);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Could not serialize workflow command", ex);
        }
    }

    public String semanticHash(ExpenseCommand command) {
        try {
            byte[] fields = canonical.writeValueAsBytes(command.semanticInput());
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(fields));
        } catch (JsonProcessingException | NoSuchAlgorithmException ex) {
            throw new IllegalStateException("Could not fingerprint workflow command", ex);
        }
    }

    public ExpenseCommand decode(String value) {
        try {
            Envelope envelope = json.readValue(value, Envelope.class);
            if (envelope == null || envelope.schemaVersion() == null || envelope.schemaVersion() != SCHEMA_VERSION
                    || !POLICY_VERSION.equals(envelope.policyVersion())) {
                throw new IllegalArgumentException("Unsupported workflow schema or policy version");
            }
            if (envelope.type() == null || envelope.expectedVersion() == null || envelope.actorId() == null
                    || envelope.occurredAt() == null || envelope.payload() == null || !envelope.payload().isObject()) {
                throw new IllegalArgumentException("Workflow command envelope is missing required fields");
            }
            ExpenseCommand.Payload payload = switch (envelope.type()) {
                case EXPENSE_SUBMITTED -> decodeSubmission(envelope.payload());
                case APPROVAL_REQUESTED, REJECTION_REQUESTED ->
                        json.treeToValue(envelope.payload(), ExpenseCommand.Decision.class);
            };
            return new ExpenseCommand(envelope.schemaVersion(), canonicalId(envelope.eventId()),
                    canonicalId(envelope.caseId()), envelope.type(), envelope.policyVersion(),
                    envelope.expectedVersion(), envelope.actorId(), Instant.parse(envelope.occurredAt()), payload);
        } catch (JsonProcessingException | DateTimeParseException ex) {
            throw new IllegalArgumentException("Malformed workflow command JSON");
        }
    }

    private ExpenseCommand.Submission decodeSubmission(JsonNode payload) throws JsonProcessingException {
        var fields = json.treeToValue(payload, ExpenseCommand.Submission.class);
        if (fields.currency() == null || fields.description() == null) {
            throw new IllegalArgumentException("Submission payload is missing required fields");
        }
        return fields;
    }

    private static UUID canonicalId(String value) {
        UUID id = value == null ? null : UUID.fromString(value);
        if (id == null || !id.toString().equals(value)) {
            throw new IllegalArgumentException("Workflow command ID is not a canonical UUID");
        }
        return id;
    }

    private record Envelope(Integer schemaVersion, String eventId, String caseId, ExpenseCommand.Type type,
                            String policyVersion, Integer expectedVersion, String actorId, String occurredAt,
                            JsonNode payload) {}
}
