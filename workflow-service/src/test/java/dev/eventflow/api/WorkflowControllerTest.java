package dev.eventflow.api;

import dev.eventflow.config.EventFlowConfiguration;
import dev.eventflow.elog.ElogException;
import dev.eventflow.elog.ElogProducer;
import dev.eventflow.projection.ProjectionStore;
import dev.eventflow.projection.ProjectionWorker;
import dev.eventflow.workflow.CommandCodec;
import dev.eventflow.workflow.ExpenseCommand;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(controllers = WorkflowController.class, properties = "eventflow.controllers=127.0.0.1:7001")
@Import(EventFlowConfiguration.class)
class WorkflowControllerTest {
    private static final String CASE = "74adb184-2e88-44d6-a993-1954e980c8ba";
    private static final UUID CASE_ID = UUID.fromString(CASE);
    private static final String EVENT = "b0f14413-c10a-455c-a1be-117536a43381";
    private static final String BASE = "/api/v1/cases";
    private static final String DECISIONS = BASE + "/" + CASE + "/decisions";
    private static final String RECEIPT = BASE + "/" + CASE + "/commands/" + EVENT;
    private static final Instant NOW = Instant.parse("2026-12-20T10:00:00Z");
    private static final String SUBMISSION = """
            {"caseId":"%s","actorId":"employee-17","amountMinor":200000,"currency":"INR","description":" Travel "}
            """.formatted(CASE);

    @Autowired
    MockMvc mvc;
    @Autowired
    CommandCodec codec;
    @MockitoBean
    ElogProducer producer;
    @MockitoBean
    Clock clock;
    @MockitoBean
    ProjectionStore projection;
    @MockitoBean
    ProjectionWorker worker;

    @BeforeEach
    void setup() {
        when(clock.instant()).thenReturn(NOW);
        when(worker.isReady()).thenReturn(true);
        when(producer.publish(any(), any())).thenReturn(new ElogProducer.Acknowledgement(1, 0, 1));
    }

    @Test
    void submitsCanonicalCommandAndReturnsReceiptLocation() throws Exception {
        mvc.perform(post(BASE).contentType(MediaType.APPLICATION_JSON).header("Idempotency-Key", EVENT)
                        .content(SUBMISSION.replace(CASE, CASE.toUpperCase(java.util.Locale.ROOT))))
                .andExpect(status().isAccepted()).andExpect(header().string(HttpHeaders.LOCATION, RECEIPT))
                .andExpect(jsonPath("$.caseId").value(CASE)).andExpect(jsonPath("$.eventId").value(EVENT))
                .andExpect(jsonPath("$.receiptUrl").value(RECEIPT));

        var command = capturedCommand();
        assertThat(command.expectedVersion()).isZero();
        assertThat(command.type()).isEqualTo(ExpenseCommand.Type.EXPENSE_SUBMITTED);
        assertThat(command.occurredAt()).isEqualTo(NOW);
        assertThat(command.payload()).isEqualTo(new ExpenseCommand.Submission(200000, "INR", "Travel"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"APPROVE", "REJECT"})
    void appendsManagerRequestWithoutReadingState(String choice) throws Exception {
        mvc.perform(post(DECISIONS).contentType(MediaType.APPLICATION_JSON).header("Idempotency-Key", EVENT)
                        .content("""
                                {"decision":"%s","actorId":"manager-2","expectedVersion":2,"reason":" Approved travel "}
                                """.formatted(choice)))
                .andExpect(status().isAccepted()).andExpect(header().string(HttpHeaders.LOCATION, RECEIPT));

        var command = capturedCommand();
        assertThat(command.type()).isEqualTo(choice.equals("APPROVE")
                ? ExpenseCommand.Type.APPROVAL_REQUESTED : ExpenseCommand.Type.REJECTION_REQUESTED);
        assertThat(command.expectedVersion()).isEqualTo(2);
        assertThat(command.payload()).isEqualTo(new ExpenseCommand.Decision("Approved travel"));
    }

    @Test
    void rejectsInvalidSubmissionFieldsBeforeCallingBroker() throws Exception {
        var requests = new String[]{
                SUBMISSION.replace(CASE, "1-1-1-1-1"),
                SUBMISSION.replace("200000", "0"),
                SUBMISSION.replace("200000", "-1"),
                SUBMISSION.replace("200000", "100000001"),
                SUBMISSION.replace("200000", "1.5"),
                SUBMISSION.replace("200000", "\"200000\""),
                SUBMISSION.replace("INR", "USD"),
                SUBMISSION.replace("employee-17", "employee/17"),
                SUBMISSION.replace("\"employee-17\"", "123"),
                SUBMISSION.replace(" Travel ", "x".repeat(501)),
                SUBMISSION.replace(" Travel ", "\\u0000"),
                SUBMISSION.replace("\"description\":", "\"unknown\":false,\"description\":"),
                SUBMISSION.replace("\"amountMinor\":", "\"amountMinor\":1,\"amountMinor\":"),
                SUBMISSION + "{}"
        };
        for (String body : requests) {
            mvc.perform(post(BASE).contentType(MediaType.APPLICATION_JSON).header("Idempotency-Key", EVENT).content(body))
                    .andExpect(status().isBadRequest()).andExpect(jsonPath("$.code").value("VALIDATION_ERROR"));
        }
        verifyNoInteractions(producer);
    }

    @Test
    void requiresValidIdempotencyKeyDecisionAndExpectedVersion() throws Exception {
        mvc.perform(post(BASE).contentType(MediaType.APPLICATION_JSON).content(SUBMISSION))
                .andExpect(status().isBadRequest());
        mvc.perform(post(BASE).contentType(MediaType.APPLICATION_JSON).header("Idempotency-Key", "1-1-1-1-1")
                        .content(SUBMISSION))
                .andExpect(status().isBadRequest());
        mvc.perform(post(BASE + "/bad/decisions").contentType(MediaType.APPLICATION_JSON)
                        .header("Idempotency-Key", EVENT)
                        .content("{\"decision\":\"APPROVE\",\"actorId\":\"manager-2\",\"expectedVersion\":2}"))
                .andExpect(status().isBadRequest());
        mvc.perform(post(DECISIONS).contentType(MediaType.APPLICATION_JSON).header("Idempotency-Key", EVENT)
                        .content("{\"decision\":\"APPROVE\",\"actorId\":\"manager-2\",\"expectedVersion\":1}"))
                .andExpect(status().isBadRequest());
        mvc.perform(post(DECISIONS).contentType(MediaType.APPLICATION_JSON).header("Idempotency-Key", EVENT)
                        .content("{\"decision\":0,\"actorId\":\"manager-2\",\"expectedVersion\":2}"))
                .andExpect(status().isBadRequest());
        verifyNoInteractions(producer);
    }

    @Test
    void boundsBothKnownLengthAndChunkedBodies() throws Exception {
        String big = SUBMISSION + " ".repeat(16 * 1024);
        mvc.perform(post(BASE).contentType(MediaType.APPLICATION_JSON).header("Idempotency-Key", EVENT)
                        .header(HttpHeaders.CONTENT_LENGTH, big.length()).content(big))
                .andExpect(status().isPayloadTooLarge()).andExpect(jsonPath("$.code").value("REQUEST_TOO_LARGE"));
        mvc.perform(post(BASE).contentType(MediaType.APPLICATION_JSON).header("Idempotency-Key", EVENT)
                        .header(HttpHeaders.TRANSFER_ENCODING, "chunked").content(big))
                .andExpect(status().isPayloadTooLarge())
                .andExpect(result -> assertThat(result.getRequest().getHeader(HttpHeaders.CONTENT_LENGTH)).isNull());
        verifyNoInteractions(producer);
    }

    @Test
    void uncertainResponseKeepsTheIdentityForRetry() throws Exception {
        when(clock.instant()).thenReturn(NOW, NOW.plusSeconds(10));
        var failure = mock(ElogException.class);
        when(failure.kind()).thenReturn(ElogException.Kind.DELIVERY_UNCERTAIN);
        when(producer.publish(any(), any())).thenThrow(failure).thenReturn(new ElogProducer.Acknowledgement(1, 1, 2));

        mvc.perform(post(BASE).contentType(MediaType.APPLICATION_JSON).header("Idempotency-Key", EVENT).content(SUBMISSION))
                .andExpect(status().isServiceUnavailable()).andExpect(jsonPath("$.code").value("DELIVERY_UNCERTAIN"))
                .andExpect(jsonPath("$.caseId").value(CASE)).andExpect(jsonPath("$.eventId").value(EVENT));
        mvc.perform(post(BASE).contentType(MediaType.APPLICATION_JSON).header("Idempotency-Key", EVENT).content(SUBMISSION))
                .andExpect(status().isAccepted());

        ArgumentCaptor<byte[]> values = ArgumentCaptor.forClass(byte[].class);
        verify(producer, times(2)).publish(eq(CASE_ID), values.capture());
        var first = codec.decode(new String(values.getAllValues().get(0), StandardCharsets.UTF_8));
        var second = codec.decode(new String(values.getAllValues().get(1), StandardCharsets.UTF_8));
        assertThat(second.eventId()).isEqualTo(first.eventId());
        assertThat(second.semanticInput()).isEqualTo(first.semanticInput());
        assertThat(second.occurredAt()).isEqualTo(NOW.plusSeconds(10));
    }

    @Test
    void returnsSanitizedBrokerErrors() throws Exception {
        var unavailable = mock(ElogException.class);
        when(unavailable.kind()).thenReturn(ElogException.Kind.UNAVAILABLE);
        var rejected = mock(ElogException.class);
        when(rejected.kind()).thenReturn(ElogException.Kind.PERMANENT);
        when(rejected.getMessage()).thenReturn("internal broker endpoint");
        when(producer.publish(any(), any())).thenThrow(unavailable, rejected);

        mvc.perform(post(BASE).contentType(MediaType.APPLICATION_JSON).header("Idempotency-Key", EVENT).content(SUBMISSION))
                .andExpect(status().isServiceUnavailable()).andExpect(jsonPath("$.code").value("BROKER_UNAVAILABLE"));
        mvc.perform(post(BASE).contentType(MediaType.APPLICATION_JSON).header("Idempotency-Key", EVENT).content(SUBMISSION))
                .andExpect(status().isInternalServerError()).andExpect(jsonPath("$.code").value("APPEND_FAILED"))
                .andExpect(result -> assertThat(result.getResponse().getContentAsString()).doesNotContain("endpoint"));
    }

    @Test
    void returnsExistingReceiptOrConflictWithoutAppending() throws Exception {
        UUID eventId = UUID.fromString(EVENT);
        var command = new ExpenseCommand(1, eventId, CASE_ID, ExpenseCommand.Type.EXPENSE_SUBMITTED,
                "expense-v1", 0, "employee-17", NOW.minusSeconds(5),
                new ExpenseCommand.Submission(200000, "INR", "Travel"));
        when(projection.receipt(CASE_ID, eventId)).thenReturn(Optional.of(new ProjectionStore.Receipt(
                CASE_ID, eventId, codec.semanticHash(command), ProjectionStore.ReceiptOutcome.APPLIED,
                null, 2, "eventflow-expenses-v1", 1, 7, NOW.minusSeconds(5))));

        mvc.perform(post(BASE).contentType(MediaType.APPLICATION_JSON).header("Idempotency-Key", EVENT).content(SUBMISSION))
                .andExpect(status().isOk()).andExpect(jsonPath("$.offset").value(7))
                .andExpect(jsonPath("$.semanticHash").doesNotExist());
        mvc.perform(post(BASE).contentType(MediaType.APPLICATION_JSON).header("Idempotency-Key", EVENT)
                        .content(SUBMISSION.replace("200000", "200001")))
                .andExpect(status().isConflict()).andExpect(jsonPath("$.code").value("IDEMPOTENCY_CONFLICT"));
        mvc.perform(get(RECEIPT)).andExpect(status().isOk()).andExpect(jsonPath("$.resultingVersion").value(2));
        verifyNoInteractions(producer);
    }

    @Test
    void blocksReadsAndAppendsUntilProjectionIsReady() throws Exception {
        mvc.perform(get(BASE + "/" + CASE)).andExpect(status().isNotFound());
        when(worker.isReady()).thenReturn(false);
        mvc.perform(get(RECEIPT)).andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.code").value("PROJECTION_UNAVAILABLE"));
        mvc.perform(post(BASE).contentType(MediaType.APPLICATION_JSON).header("Idempotency-Key", EVENT).content(SUBMISSION))
                .andExpect(status().isServiceUnavailable());
        verifyNoInteractions(producer);
    }

    private ExpenseCommand capturedCommand() {
        ArgumentCaptor<byte[]> json = ArgumentCaptor.forClass(byte[].class);
        verify(producer).publish(eq(CASE_ID), json.capture());
        return codec.decode(new String(json.getValue(), StandardCharsets.UTF_8));
    }
}
