package dev.eventflow.api;

import dev.eventflow.elog.ElogException;
import dev.eventflow.elog.ElogProducer;
import dev.eventflow.projection.ProjectionStore;
import dev.eventflow.projection.ProjectionWorker;
import dev.eventflow.workflow.CommandCodec;
import dev.eventflow.workflow.ExpenseCommand;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.net.URI;
import java.time.Clock;
import java.util.UUID;

import static dev.eventflow.workflow.ExpenseCommand.*;

@RestController
@RequestMapping(value = "/api/v1/cases", produces = MediaType.APPLICATION_JSON_VALUE)
public class WorkflowController {
    private final ElogProducer producer;
    private final CommandCodec codec;
    private final Clock clock;
    private final ProjectionStore projection;
    private final ProjectionWorker worker;

    public WorkflowController(ElogProducer producer, CommandCodec codec, Clock clock,
                              ProjectionStore projection, ProjectionWorker worker) {
        this.producer = producer;
        this.codec = codec;
        this.clock = clock;
        this.projection = projection;
        this.worker = worker;
    }

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<?> submit(@RequestHeader("Idempotency-Key") String idempotencyKey,
                                    @Valid @RequestBody SubmissionRequest body) {
        var command = new ExpenseCommand(SCHEMA_VERSION, requestId(idempotencyKey), requestId(body.caseId()),
                Type.EXPENSE_SUBMITTED, POLICY_VERSION, 0, body.actorId(), clock.instant(),
                new Submission(body.amountMinor(), body.currency(), body.description()));
        return append(command);
    }

    @PostMapping(value = "/{caseId}/decisions", consumes = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<?> decide(@PathVariable String caseId, @RequestHeader("Idempotency-Key") String idempotencyKey,
                                    @Valid @RequestBody DecisionRequest body) {
        Type type = body.decision() == DecisionChoice.APPROVE ? Type.APPROVAL_REQUESTED : Type.REJECTION_REQUESTED;
        var command = new ExpenseCommand(SCHEMA_VERSION, requestId(idempotencyKey), requestId(caseId), type,
                POLICY_VERSION, body.expectedVersion(), body.actorId(), clock.instant(), new Decision(body.reason()));
        return append(command);
    }

    @GetMapping("/{caseId}")
    ResponseEntity<?> current(@PathVariable String caseId) {
        requireProjection();
        return ResponseEntity.of(projection.current(requestId(caseId)));
    }

    @GetMapping("/{caseId}/commands/{eventId}")
    ResponseEntity<?> receipt(@PathVariable String caseId, @PathVariable String eventId) {
        requireProjection();
        return ResponseEntity.of(projection.receipt(requestId(caseId), requestId(eventId)));
    }

    @GetMapping("/{caseId}/history")
    ResponseEntity<?> history(@PathVariable String caseId) {
        requireProjection();
        var entries = projection.history(requestId(caseId));
        return entries.isEmpty() ? ResponseEntity.notFound().build() : ResponseEntity.ok(entries);
    }

    @GetMapping("/{caseId}/state")
    ResponseEntity<?> state(@PathVariable String caseId, @RequestParam int version) {
        if (version <= 0) {
            throw new WorkflowHttpAdvice.InvalidInput();
        }
        requireProjection();
        return ResponseEntity.of(projection.state(requestId(caseId), version));
    }

    private ResponseEntity<?> append(ExpenseCommand command) {
        if (!command.hasValidBusinessInput()) {
            throw new WorkflowHttpAdvice.InvalidInput();
        }
        requireProjection();
        var existing = projection.receipt(command.caseId(), command.eventId());
        if (existing.isPresent()) {
            if (!existing.get().semanticHash().equals(codec.semanticHash(command))) {
                throw new WorkflowHttpAdvice.IdempotencyConflict(command.caseId(), command.eventId());
            }
            return ResponseEntity.ok(existing.get());
        }
        try {
            producer.publish(command.caseId(), codec.encode(command));
        } catch (ElogException ex) {
            throw new WorkflowHttpAdvice.AppendFailure(command.caseId(), command.eventId(), ex);
        }
        String receiptUrl = "/api/v1/cases/" + command.caseId() + "/commands/" + command.eventId();
        return ResponseEntity.accepted().location(URI.create(receiptUrl))
                .body(new Accepted(command.caseId(), command.eventId(), receiptUrl));
    }

    private void requireProjection() {
        if (!worker.isReady()) {
            throw new WorkflowHttpAdvice.ProjectionUnavailable();
        }
    }

    private static UUID requestId(String value) {
        if (value.length() == 36) {
            try {
                UUID id = UUID.fromString(value);
                if (id.toString().equalsIgnoreCase(value)) {
                    return id;
                }
            } catch (IllegalArgumentException ex) {
                throw new WorkflowHttpAdvice.InvalidInput();
            }
        }
        throw new WorkflowHttpAdvice.InvalidInput();
    }

    record SubmissionRequest(@NotNull @Size(min = 36, max = 36) String caseId,
                             @NotNull @Pattern(regexp = ACTOR_PATTERN) String actorId,
                             @NotNull @Min(1) @Max(MAX_AMOUNT_MINOR) Long amountMinor,
                             @NotNull @Pattern(regexp = CURRENCY) String currency,
                             @NotBlank @Size(max = MAX_DESCRIPTION) String description) {}

    record DecisionRequest(@NotNull DecisionChoice decision,
                           @NotNull @Pattern(regexp = ACTOR_PATTERN) String actorId,
                           @NotNull @Min(2) @Max(2) Integer expectedVersion,
                           @Size(max = MAX_REASON) String reason) {}

    enum DecisionChoice {
        APPROVE, REJECT
    }

    record Accepted(UUID caseId, UUID eventId, String receiptUrl) {}
}
