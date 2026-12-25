package com.taskforge.worker;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.taskforge.core.JobType;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.AmqpException;
import org.springframework.dao.DataAccessResourceFailureException;

import java.util.UUID;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class RetryPolicyTest {
    private final RetryPolicy policy = new RetryPolicy(1000, 60000);

    @Test
    void doublesAndCapsWithoutOverflow() {
        assertThat(IntStream.rangeClosed(1, 8).mapToLong(policy::delayMs).toArray())
                .containsExactly(1000, 2000, 4000, 8000, 16000, 32000, 60000, 60000);
        assertThat(policy.delayMs(Integer.MAX_VALUE)).isEqualTo(60000);
        assertThat(new RetryPolicy(1500000000, Integer.MAX_VALUE).delayMs(2)).isEqualTo(Integer.MAX_VALUE);
    }

    @Test
    void validatesSettingsAndAttemptNumber() {
        assertThatIllegalArgumentException().isThrownBy(() -> new RetryPolicy(0, 100));
        assertThatIllegalArgumentException().isThrownBy(() -> new RetryPolicy(10, 9));
        assertThatIllegalArgumentException().isThrownBy(() -> policy.delayMs(0));
    }

    private ExecutionStore.Claim claim() {
        return new ExecutionStore.Claim(null, JobType.DEMO_TASK, JsonNodeFactory.instance.objectNode()
                .put("durationMs", 0).put("failUntilAttempt", 2), 1, 3, UUID.randomUUID());
    }

    @Test
    void budgetIncludesInitialClaim() throws Exception {
        var outcome = ExecutionOutcome.execute(new DemoTaskHandler(), claim());
        assertThat(outcome.classification()).isEqualTo(ExecutionOutcome.Classification.RETRYABLE);
        assertThat(policy.delayFor(outcome, 1, 1)).isZero();
        assertThat(policy.delayFor(outcome, 2, 3)).isEqualTo(2000);
        assertThat(policy.delayFor(outcome, 3, 3)).isZero();
        assertThat(policy.delayFor(ExecutionOutcome.success(JsonNodeFactory.instance.objectNode()), 1, 3)).isZero();
    }

    @Test
    void unclassifiedFailureIsSanitizedAndTerminal() throws Exception {
        var handler = mock(JobHandler.class);
        when(handler.execute(any(), anyInt())).thenThrow(new IllegalStateException("private input"));
        var outcome = ExecutionOutcome.execute(handler, claim());
        assertThat(outcome.classification()).isEqualTo(ExecutionOutcome.Classification.NON_RETRYABLE);
        assertThat(outcome.error()).isEqualTo("Handler failed");
        assertThat(policy.delayFor(outcome, 1, 3)).isZero();
    }

    @Test
    void infrastructureFailuresEscapeClassification() throws Exception {
        var handler = mock(JobHandler.class);
        when(handler.execute(any(), anyInt())).thenThrow(new DataAccessResourceFailureException("database"))
                .thenThrow(new AmqpException("broker")).thenThrow(new InterruptedException());
        assertThatThrownBy(() -> ExecutionOutcome.execute(handler, claim())).isInstanceOf(DataAccessResourceFailureException.class);
        assertThatThrownBy(() -> ExecutionOutcome.execute(handler, claim())).isInstanceOf(AmqpException.class);
        assertThatThrownBy(() -> ExecutionOutcome.execute(handler, claim())).isInstanceOf(InterruptedException.class);
    }
}
