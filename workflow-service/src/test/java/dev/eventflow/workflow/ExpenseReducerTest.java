package dev.eventflow.workflow;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.UUID;

import static dev.eventflow.workflow.CaseState.Status.*;
import static dev.eventflow.workflow.ExpenseCommand.Type.*;
import static dev.eventflow.workflow.ExpenseReducer.Rejection.*;
import static org.assertj.core.api.Assertions.assertThat;

class ExpenseReducerTest {
    private static final UUID CASE = UUID.fromString("74adb184-2e88-44d6-a993-1954e980c8ba");
    private static final UUID SUBMISSION = UUID.fromString("b0f14413-c10a-455c-a1be-117536a43381");
    private static final UUID APPROVAL = UUID.fromString("d0f14413-c10a-455c-a1be-117536a43382");
    private static final UUID REJECTION = UUID.fromString("ea114413-c10a-455c-a1be-117536a43383");
    private static final Instant SUBMITTED_AT = Instant.parse("2026-12-20T10:00:00Z");
    private static final Instant DECIDED_AT = Instant.parse("2026-12-20T10:10:00Z");

    @ParameterizedTest
    @CsvSource({"499999,APPROVED", "500000,APPROVED", "500001,PENDING_APPROVAL"})
    void ruleBoundaryProducesTwoDeterministicSnapshots(long amount, CaseState.Status status) {
        ExpenseCommand command = submission(amount);
        var outcome = ExpenseReducer.apply(null, command);
        assertThat(outcome.rejection()).isNull();
        assertThat(outcome.transitions()).extracting(CaseState::status).containsExactly(SUBMITTED, status);
        assertThat(outcome.transitions()).extracting(CaseState::version).containsExactly(1, 2);
        assertThat(outcome.transitions()).allSatisfy(state -> {
            assertThat(state.amountMinor()).isEqualTo(amount);
            assertThat(state.policyVersion()).isEqualTo("expense-v1");
            assertThat(state.createdAt()).isEqualTo(SUBMITTED_AT);
            assertThat(state.updatedAt()).isEqualTo(SUBMITTED_AT);
        });
        assertThat(ExpenseReducer.apply(null, command)).isEqualTo(outcome);
    }

    @ParameterizedTest
    @ValueSource(longs = {-1, 0, 100_000_001})
    void rejectsInvalidMoney(long amount) {
        assertRejected(ExpenseReducer.apply(null, submission(amount)), INVALID_BUSINESS_INPUT);
    }

    @Test
    void acceptsEitherManagerDecisionAndUsesOnlyTheCommandTimestamp() {
        CaseState pending = ExpenseReducer.apply(null, submission(1_200_000)).transitions().getLast();
        var approval = ExpenseReducer.apply(pending, decision(APPROVAL, APPROVAL_REQUESTED, 2));
        var rejection = ExpenseReducer.apply(pending, decision(REJECTION, REJECTION_REQUESTED, 2));

        assertThat(approval.rejection()).isNull();
        assertThat(rejection.rejection()).isNull();
        assertThat(approval.transitions()).containsExactly(new CaseState(CASE, APPROVED, 3, "expense-v1",
                1_200_000, "INR", "employee-17", "Travel", SUBMITTED_AT, DECIDED_AT));
        assertThat(rejection.transitions()).containsExactly(new CaseState(CASE, REJECTED, 3, "expense-v1",
                1_200_000, "INR", "employee-17", "Travel", SUBMITTED_AT, DECIDED_AT));
        assertThat(pending.version()).isEqualTo(2);
        assertThat(pending.status()).isEqualTo(PENDING_APPROVAL);
    }

    @Test
    void rejectsMissingDuplicateStaleAndTerminalCommands() {
        var approve = decision(APPROVAL, APPROVAL_REQUESTED, 2);
        assertRejected(ExpenseReducer.apply(null, approve), CASE_NOT_FOUND);
        var submitted = submission(500_001);
        var pending = ExpenseReducer.apply(null, submitted).transitions().getLast();
        assertRejected(ExpenseReducer.apply(pending, submitted), CASE_ALREADY_EXISTS);
        assertRejected(ExpenseReducer.apply(pending, decision(APPROVAL, APPROVAL_REQUESTED, 1)), STALE_VERSION);
        var approved = ExpenseReducer.apply(pending, approve).transitions().getFirst();
        assertRejected(ExpenseReducer.apply(approved, decision(REJECTION, REJECTION_REQUESTED, 2)), STALE_VERSION);
        assertRejected(ExpenseReducer.apply(approved, decision(REJECTION, REJECTION_REQUESTED, 3)), INVALID_TRANSITION);
        var autoApproved = ExpenseReducer.apply(null, submission(499_999)).transitions().getLast();
        assertRejected(ExpenseReducer.apply(autoApproved, approve), INVALID_TRANSITION);
    }

    private static ExpenseCommand submission(long amount) {
        return new ExpenseCommand(1, SUBMISSION, CASE, EXPENSE_SUBMITTED, "expense-v1", 0, "employee-17",
                SUBMITTED_AT, new ExpenseCommand.Submission(amount, "INR", "Travel"));
    }

    private static ExpenseCommand decision(UUID event, ExpenseCommand.Type type, int version) {
        return new ExpenseCommand(1, event, CASE, type, "expense-v1", version, "manager-2", DECIDED_AT,
                new ExpenseCommand.Decision(null));
    }

    private static void assertRejected(ExpenseReducer.Outcome outcome, ExpenseReducer.Rejection rejection) {
        assertThat(outcome.rejection()).isEqualTo(rejection);
        assertThat(outcome.transitions()).isEmpty();
    }
}
