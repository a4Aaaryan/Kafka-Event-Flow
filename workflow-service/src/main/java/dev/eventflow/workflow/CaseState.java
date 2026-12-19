package dev.eventflow.workflow;

import java.time.Instant;
import java.util.UUID;

public record CaseState(UUID caseId, Status status, int version, String policyVersion, long amountMinor,
                        String currency, String employeeId, String description, Instant createdAt, Instant updatedAt) {
    public enum Status {
        SUBMITTED, APPROVED, PENDING_APPROVAL, REJECTED
    }

    CaseState transitionTo(Status nextStatus, Instant occurredAt) {
        return new CaseState(caseId, nextStatus, version + 1, policyVersion, amountMinor, currency,
                employeeId, description, createdAt, occurredAt);
    }
}
