package dev.eventflow.api;

import com.fasterxml.jackson.annotation.JsonInclude;
import dev.eventflow.elog.ElogException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.MethodParameter;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpInputMessage;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageConverter;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.mvc.method.annotation.RequestBodyAdviceAdapter;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Type;
import java.util.UUID;

@RestControllerAdvice(assignableTypes = WorkflowController.class)
class WorkflowHttpAdvice extends RequestBodyAdviceAdapter {
    private static final Logger LOG = LoggerFactory.getLogger(WorkflowHttpAdvice.class);
    private static final int MAX_HTTP_BYTES = 16 * 1024;

    @Override
    public boolean supports(MethodParameter parameter, Type type,
                            Class<? extends HttpMessageConverter<?>> converter) {
        return true;
    }

    @Override
    public HttpInputMessage beforeBodyRead(HttpInputMessage message, MethodParameter parameter, Type type,
                                           Class<? extends HttpMessageConverter<?>> converter) throws IOException {
        if (message.getHeaders().getContentLength() > MAX_HTTP_BYTES) {
            throw new BodyTooLarge();
        }
        byte[] body = message.getBody().readNBytes(MAX_HTTP_BYTES + 1);
        if (body.length > MAX_HTTP_BYTES) {
            throw new BodyTooLarge();
        }
        return new HttpInputMessage() {
            @Override
            public InputStream getBody() {
                return new ByteArrayInputStream(body);
            }

            @Override
            public HttpHeaders getHeaders() {
                return message.getHeaders();
            }
        };
    }

    @ExceptionHandler({MethodArgumentNotValidException.class, MissingRequestHeaderException.class,
            MissingServletRequestParameterException.class, MethodArgumentTypeMismatchException.class,
            HttpMessageNotReadableException.class, InvalidInput.class})
    ResponseEntity<ApiError> invalidInput() {
        return ResponseEntity.badRequest()
                .body(new ApiError("VALIDATION_ERROR", "Invalid workflow command", null, null));
    }

    @ExceptionHandler(BodyTooLarge.class)
    ResponseEntity<ApiError> tooLarge() {
        return ResponseEntity.status(HttpStatus.PAYLOAD_TOO_LARGE)
                .body(new ApiError("REQUEST_TOO_LARGE", "Request body exceeds 16384 bytes", null, null));
    }

    @ExceptionHandler({ProjectionUnavailable.class, DataAccessException.class})
    ResponseEntity<ApiError> projectionUnavailable() {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .body(new ApiError("PROJECTION_UNAVAILABLE", "The projection is temporarily unavailable", null, null));
    }

    @ExceptionHandler(IdempotencyConflict.class)
    ResponseEntity<ApiError> conflict(IdempotencyConflict failure) {
        return ResponseEntity.status(HttpStatus.CONFLICT)
                .body(new ApiError("IDEMPOTENCY_CONFLICT", "The event ID already identifies a different command",
                        failure.caseId, failure.eventId));
    }

    @ExceptionHandler(AppendFailure.class)
    ResponseEntity<ApiError> appendFailed(AppendFailure failure) {
        return switch (failure.error.kind()) {
            case DELIVERY_UNCERTAIN -> ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(new ApiError("DELIVERY_UNCERTAIN", "The broker append could not be confirmed",
                            failure.caseId, failure.eventId));
            case UNAVAILABLE -> ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(new ApiError("BROKER_UNAVAILABLE", "The broker is temporarily unavailable",
                            failure.caseId, failure.eventId));
            case PERMANENT, PARTITION_BLOCKED -> {
                LOG.atError().addKeyValue("caseId", failure.caseId).addKeyValue("eventId", failure.eventId)
                        .addKeyValue("brokerCode", failure.error.code()).log("Workflow append was rejected");
                yield ResponseEntity.internalServerError()
                        .body(new ApiError("APPEND_FAILED", "The workflow command could not be appended",
                                failure.caseId, failure.eventId));
            }
        };
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    record ApiError(String code, String message, UUID caseId, UUID eventId) {}

    static final class InvalidInput extends RuntimeException {}

    static final class ProjectionUnavailable extends RuntimeException {}

    static final class IdempotencyConflict extends RuntimeException {
        private final UUID caseId;
        private final UUID eventId;

        IdempotencyConflict(UUID caseId, UUID eventId) {
            this.caseId = caseId;
            this.eventId = eventId;
        }
    }

    private static final class BodyTooLarge extends RuntimeException {}

    static final class AppendFailure extends RuntimeException {
        private final UUID caseId;
        private final UUID eventId;
        private final ElogException error;

        AppendFailure(UUID caseId, UUID eventId, ElogException error) {
            super(error);
            this.caseId = caseId;
            this.eventId = eventId;
            this.error = error;
        }
    }
}
