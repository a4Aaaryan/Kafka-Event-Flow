package dev.eventflow.workflow;

import java.util.List;

import static dev.eventflow.workflow.CaseState.Status.*;

public final class ExpenseReducer {
    private static final long AUTO_APPROVAL_LIMIT = 500_000;

    private ExpenseReducer() {}

    public enum Rejection {
        CASE_ALREADY_EXISTS, CASE_NOT_FOUND, STALE_VERSION, INVALID_TRANSITION, INVALID_BUSINESS_INPUT
    }

    public record Outcome(List<CaseState> transitions, Rejection rejection) {
        public Outcome {
            transitions = List.copyOf(transitions);
        }
    }

    public static Outcome apply(CaseState previous, ExpenseCommand command) {
        if (!command.hasValidBusinessInput()) {
            return rejected(Rejection.INVALID_BUSINESS_INPUT);
        }
        if (command.type() == ExpenseCommand.Type.EXPENSE_SUBMITTED) {
            if (previous != null) {
                return rejected(Rejection.CASE_ALREADY_EXISTS);
            }

            var expense = (ExpenseCommand.Submission) command.payload();
            var submitted = new CaseState(command.caseId(), SUBMITTED, 1, command.policyVersion(),
                    expense.amountMinor(), expense.currency(), command.actorId(), expense.description(),
                    command.occurredAt(), command.occurredAt());
            var next = expense.amountMinor() <= AUTO_APPROVAL_LIMIT ? APPROVED : PENDING_APPROVAL;
            return new Outcome(List.of(submitted, submitted.transitionTo(next, command.occurredAt())), null);
        }
        if (previous == null) {
            return rejected(Rejection.CASE_NOT_FOUND);
        }
        if (command.expectedVersion() != previous.version()) {
            return rejected(Rejection.STALE_VERSION);
        }
        if (previous.status() != PENDING_APPROVAL) {
            return rejected(Rejection.INVALID_TRANSITION);
        }

        var next = command.type() == ExpenseCommand.Type.APPROVAL_REQUESTED ? APPROVED : REJECTED;
        return new Outcome(List.of(previous.transitionTo(next, command.occurredAt())), null);
    }

    private static Outcome rejected(Rejection reason) {
        return new Outcome(List.of(), reason);
    }
}
