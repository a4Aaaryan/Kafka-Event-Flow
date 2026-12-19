package dev.eventflow.workflow;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import java.util.regex.Pattern;

public record ExpenseCommand(int schemaVersion, UUID eventId, UUID caseId, Type type, String policyVersion,
                             int expectedVersion, String actorId, Instant occurredAt, Payload payload) {
    public static final int SCHEMA_VERSION = 1;
    public static final String POLICY_VERSION = "expense-v1";
    public static final String CURRENCY = "INR";
    public static final long MAX_AMOUNT_MINOR = 100_000_000;
    public static final int MAX_DESCRIPTION = 500;
    public static final int MAX_REASON = 500;
    public static final String ACTOR_PATTERN = "[A-Za-z0-9][A-Za-z0-9._-]{0,63}";
    private static final Pattern ACTOR_ID = Pattern.compile(ACTOR_PATTERN);

    public enum Type {
        EXPENSE_SUBMITTED, APPROVAL_REQUESTED, REJECTION_REQUESTED
    }

    public sealed interface Payload permits Submission, Decision {}

    public record Submission(long amountMinor, String currency, String description) implements Payload {
        public Submission {
            description = description == null ? null : description.strip();
        }
    }

    public record Decision(String reason) implements Payload {
        public Decision {
            reason = reason == null || reason.isBlank() ? null : reason.strip();
        }
    }

    public record SemanticInput(int schemaVersion, UUID caseId, Type type, String policyVersion,
                                int expectedVersion, String actorId, Payload payload) {}

    public SemanticInput semanticInput() {
        return new SemanticInput(schemaVersion, caseId, type, policyVersion, expectedVersion, actorId, payload);
    }

    public boolean hasValidBusinessInput() {
        if (schemaVersion != SCHEMA_VERSION || !POLICY_VERSION.equals(policyVersion) || caseId == null
                || eventId == null || occurredAt == null || actorId == null || !ACTOR_ID.matcher(actorId).matches()
                || type == null) {
            return false;
        }
        return switch (type) {
            case EXPENSE_SUBMITTED -> expectedVersion == 0 && payload instanceof Submission submission
                    && submission.amountMinor() > 0 && submission.amountMinor() <= MAX_AMOUNT_MINOR
                    && CURRENCY.equals(submission.currency())
                    && validText(submission.description(), MAX_DESCRIPTION);
            case APPROVAL_REQUESTED, REJECTION_REQUESTED -> expectedVersion > 0 && payload instanceof Decision decision
                    && (decision.reason() == null || validText(decision.reason(), MAX_REASON));
        };
    }

    private static boolean validText(String text, int maxLength) {
        return text != null && !text.isBlank() && text.length() <= maxLength
                && text.codePoints().noneMatch(Character::isISOControl) && StandardCharsets.UTF_8.newEncoder().canEncode(text);
    }
}
