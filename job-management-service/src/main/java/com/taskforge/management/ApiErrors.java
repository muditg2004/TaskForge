package com.taskforge.management;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

@RestControllerAdvice(assignableTypes = JobController.class)
class ApiErrors {
    private static final Logger log = LoggerFactory.getLogger(ApiErrors.class);

    @ExceptionHandler(InvalidRequest.class)
    ProblemDetail invalid(InvalidRequest error) {
        return problem(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", error.getMessage());
    }

    @ExceptionHandler({HttpMessageNotReadableException.class, MethodArgumentTypeMismatchException.class})
    ProblemDetail malformed() {
        return problem(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "Malformed input or unsupported value.");
    }

    @ExceptionHandler(JobService.MissingJob.class)
    ProblemDetail missing() {
        return problem(HttpStatus.NOT_FOUND, "JOB_NOT_FOUND", "Job not found.");
    }

    @ExceptionHandler(JobService.CancellationConflict.class)
    ProblemDetail cancellationConflict() {
        return problem(HttpStatus.CONFLICT, "CANCELLATION_CONFLICT", "A running or completed job cannot be cancelled.");
    }

    @ExceptionHandler(JobService.KeyConflict.class)
    ProblemDetail conflict() {
        return problem(HttpStatus.CONFLICT, "IDEMPOTENCY_CONFLICT", "Key already used with different input.");
    }

    @ExceptionHandler(Exception.class)
    ProblemDetail unexpected(Exception error) {
        log.error("Job API failure of type {}", error.getClass().getName());
        return problem(HttpStatus.INTERNAL_SERVER_ERROR, "INTERNAL_ERROR", "Unable to process request.");
    }

    private ProblemDetail problem(HttpStatus status, String code, String detail) {
        ProblemDetail result = ProblemDetail.forStatusAndDetail(status, detail);
        result.setProperty("code", code);
        return result;
    }
}
