package dev.eventflow.workflow;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

import static dev.eventflow.workflow.ExpenseCommand.Type.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class CommandCodecTest {
    private final CommandCodec codec = new CommandCodec();
    private static final UUID CASE = UUID.fromString("74adb184-2e88-44d6-a993-1954e980c8ba");
    private static final UUID EVENT = UUID.fromString("b0f14413-c10a-455c-a1be-117536a43381");
    private static final Instant NOW = Instant.parse("2026-12-20T10:00:00Z");

    @Test
    void preservesNormalizedValuesAndIgnoresServerTimeForSemanticComparison() {
        var original = submission(NOW, "  Travel caf\u00e9  ", 1200000);
        String json = json(original);
        assertThat(json).contains("\"schemaVersion\":1", "\"policyVersion\":\"expense-v1\"",
                "\"occurredAt\":\"2026-12-20T10:00:00Z\"", "\"description\":\"Travel caf\u00e9\"");
        assertThat(codec.decode(json)).isEqualTo(original);
        var retried = submission(NOW.plusSeconds(60), "Travel caf\u00e9", 1200000);
        assertThat(retried.semanticInput()).isEqualTo(original.semanticInput());
        assertThat(submission(NOW, "Travel caf\u00e9", 1200001).semanticInput()).isNotEqualTo(original.semanticInput());
    }

    @Test
    void supportsBothDecisionTypesAndOptionalReason() {
        for (var type : new ExpenseCommand.Type[]{APPROVAL_REQUESTED, REJECTION_REQUESTED}) {
            var decision = new ExpenseCommand(1, EVENT, CASE, type, "expense-v1", 2, "manager-2",
                    NOW, new ExpenseCommand.Decision(null));
            assertThat(codec.decode(json(decision))).isEqualTo(decision);
        }
    }

    @Test
    void rejectsUnsupportedMalformedOrAmbiguousEnvelopes() {
        String valid = json(submission(NOW, "Travel", 1200000));
        rejects(valid.replace("\"schemaVersion\":1", "\"schemaVersion\":2"));
        rejects(valid.replace("expense-v1", "expense-v2"));
        rejects(valid.replace("EXPENSE_SUBMITTED", "UNKNOWN"));
        rejects(valid.replace("\"expectedVersion\":0,", ""));
        rejects(valid.replace("\"amountMinor\":1200000,", ""));
        rejects(valid.replace("\"amountMinor\":1200000", "\"amountMinor\":12.5"));
        rejects(valid.replace("\"amountMinor\":1200000", "\"amountMinor\":\"1200000\""));
        rejects(valid.replace("\"amountMinor\":1200000", "\"amountMinor\":1,\"amountMinor\":2"));
        rejects(valid.replace("\"description\":\"Travel\"", "\"description\":\"Travel\",\"extra\":false"));
        rejects(valid.replace("\"2026-12-20T10:00:00Z\"", "1"));
        rejects(valid.replace(CASE.toString(), "1-1-1-1-1"));
        rejects(valid + "{}");
    }

    @Test
    void passesRecognizableBusinessInvalidCommandToTheReducer() {
        String invalidBusinessInput = json(submission(NOW, "Travel", 0));
        var command = codec.decode(invalidBusinessInput);
        assertThat(ExpenseReducer.apply(null, command).rejection())
                .isEqualTo(ExpenseReducer.Rejection.INVALID_BUSINESS_INPUT);
    }

    private void rejects(String input) {
        assertThatIllegalArgumentException().isThrownBy(() -> codec.decode(input));
    }

    private String json(ExpenseCommand command) {
        return new String(codec.encode(command), StandardCharsets.UTF_8);
    }

    private static ExpenseCommand submission(Instant time, String description, long amount) {
        return new ExpenseCommand(1, EVENT, CASE, EXPENSE_SUBMITTED, "expense-v1", 0, "employee-17", time,
                new ExpenseCommand.Submission(amount, "INR", description));
    }
}
