package com.taskforge.worker;

import com.fasterxml.jackson.databind.JsonNode;
import com.taskforge.core.JobPayload;
import org.springframework.amqp.AmqpException;
import org.springframework.dao.DataAccessException;
import org.springframework.transaction.TransactionException;

import java.util.Objects;

record ExecutionOutcome(Classification classification, JsonNode result, String error) {
    enum Classification { SUCCESS, RETRYABLE, NON_RETRYABLE }

    static ExecutionOutcome success(JsonNode result) {
        return new ExecutionOutcome(Classification.SUCCESS, Objects.requireNonNull(result), null);
    }

    static ExecutionOutcome demoFailure() {
        return new ExecutionOutcome(Classification.RETRYABLE, null, "DEMO_TASK configured failure");
    }

    static ExecutionOutcome execute(JobHandler handler, ExecutionStore.Claim claim) throws InterruptedException {
        try {
            var payload = JobPayload.normalize(claim.type(), claim.payload());
            return success(handler.execute(payload, claim.number()));
        } catch (DataAccessException | TransactionException | AmqpException ex) {
            throw ex;
        } catch (JobPayload.Invalid ex) {
            return new ExecutionOutcome(Classification.NON_RETRYABLE, null, "Invalid persisted payload");
        } catch (DemoTaskHandler.DemoFailure ex) {
            return demoFailure();
        } catch (RuntimeException ex) {
            return new ExecutionOutcome(Classification.NON_RETRYABLE, null, "Handler failed");
        }
    }
}
