package com.taskforge.management;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.taskforge.core.JobType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;

import static org.assertj.core.api.Assertions.*;

class SubmissionTest {
    private final ObjectMapper mapper = new ObjectMapper();

    private Submission demo(String payload) throws Exception {
        return Submission.normalize(new SubmitJobRequest(JobType.DEMO_TASK, mapper.readTree(payload), null, null));
    }

    @Test
    void defaultsAreStableAcrossImmediateRequests() throws Exception {
        var result = demo("{\"durationMs\":20000}");
        assertThat(result.scheduledAt()).isNull();
        assertThat(result.maxAttempts()).isEqualTo(3);
        assertThat(result.payload()).isEqualTo("{\"durationMs\":20000,\"failUntilAttempt\":0}");
        assertThat(result.hash()).matches("[0-9a-f]{64}")
                .isEqualTo(demo("{\"failUntilAttempt\":0,\"durationMs\":20000}").hash())
                .isNotEqualTo(demo("{\"durationMs\":2}").hash());
    }

    @ParameterizedTest
    @ValueSource(strings = {"null", "[]", "{}", "{\"durationMs\":-1}", "{\"durationMs\":20001}",
            "{\"durationMs\":1.5}", "{\"durationMs\":\"1\"}", "{\"durationMs\":1,\"failUntilAttempt\":11}",
            "{\"durationMs\":1,\"extra\":0}", "{\"durationMs\":1,\"failUntilAttempt\":null}"})
    void rejectsInvalidDemo(String json) {
        assertThatThrownBy(() -> demo(json)).isInstanceOf(InvalidRequest.class);
    }

    @Test
    void normalizesOffsetsAndRecordKeysButPreservesOrder() throws Exception {
        var records = mapper.readTree("""
                {"records":[{"id":"","amount":-2},{"amount":3,"id":"b"}]}
                """);
        var input = new SubmitJobRequest(JobType.DATA_VALIDATION, records, "2030-01-01T05:30:00+05:30", 1);
        var result = Submission.normalize(input);
        assertThat(result.scheduledAt()).isEqualTo(Instant.parse("2030-01-01T00:00:00Z"));
        assertThat(result.payload()).startsWith("{\"records\":[{\"amount\":-2,\"id\":\"\"}");
        var reversed = mapper.readTree("""
                {"records":[{"id":"b","amount":3},{"amount":-2,"id":""}]}
                """);
        assertThat(Submission.normalize(new SubmitJobRequest(input.type(), reversed, input.scheduledAt(), 1)).hash())
                .isNotEqualTo(result.hash());
    }

    @Test
    void rejectsMalformedRecords() throws Exception {
        var missingId = mapper.readTree("""
                {"records":[{"amount":12}]}
                """);
        var nonNumeric = mapper.readTree("""
                {"records":[{"amount":"12"}]}
                """);
        var extra = mapper.readTree("""
                {"records":[{"amount":12,"id":"a"}]}
                """);
        assertThatThrownBy(() -> Submission.normalize(new SubmitJobRequest(JobType.DATA_VALIDATION,
                missingId, null, null))).isInstanceOf(InvalidRequest.class);
        for (var payload : java.util.List.of(nonNumeric, extra)) {
            assertThatThrownBy(() -> Submission.normalize(new SubmitJobRequest(JobType.REPORT_GENERATION,
                    payload, null, null))).isInstanceOf(InvalidRequest.class);
        }
    }

    @Test
    void enforcesRecordCountAndByteLimit() {
        var payload = mapper.createObjectNode();
        var records = payload.putArray("records");
        var input = new SubmitJobRequest(JobType.REPORT_GENERATION, payload, null, 10);
        assertThatThrownBy(() -> Submission.normalize(input)).isInstanceOf(InvalidRequest.class);
        for (int i = 0; i < 1000; i++) records.addObject().put("amount", i);
        assertThat(Submission.normalize(input).maxAttempts()).isEqualTo(10);
        records.addObject().put("amount", 1);
        assertThatThrownBy(() -> Submission.normalize(input)).isInstanceOf(InvalidRequest.class);
        records.removeAll().addObject().put("id", "é".repeat(33000)).put("amount", 0);
        assertThatThrownBy(() -> Submission.normalize(new SubmitJobRequest(JobType.DATA_VALIDATION,
                payload, null, null))).isInstanceOf(InvalidRequest.class);
    }
}
