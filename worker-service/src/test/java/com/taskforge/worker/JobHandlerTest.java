package com.taskforge.worker;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.*;

class JobHandlerTest {
    private final ObjectMapper json = new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);

    @Test
    void demoFailsOnlyThroughConfiguredAttempt() throws Exception {
        var handler = new DemoTaskHandler();
        var input = json.readTree("""
                {"durationMs":0,"failUntilAttempt":2}
                """);
        assertThatThrownBy(() -> handler.execute(input, 2)).isInstanceOf(DemoTaskHandler.DemoFailure.class);
        var output = handler.execute(input, 3);
        assertThat(output.get("attemptNumber").asInt()).isEqualTo(3);
        assertThat(output.get("durationMs").asInt()).isZero();
    }

    @Test
    void reportUsesExactDecimalsAndRejectsEmptyInput() throws Exception {
        var handler = new ReportHandler();
        var output = handler.execute(json.readTree("""
                {"records":[{"amount":0.1234567890123456789},{"amount":-1.1},{"amount":2.2}]}
                """), 1);
        assertThat(output.get("sum").decimalValue()).isEqualByComparingTo("1.2234567890123456789");
        assertThat(output.get("minimum").decimalValue()).isEqualByComparingTo("-1.1");
        assertThat(output.get("maximum").decimalValue()).isEqualByComparingTo("2.2");
        assertThat(output.get("recordCount").intValue()).isEqualTo(3);
        var empty = json.createObjectNode();
        empty.putArray("records");
        assertThatThrownBy(() -> handler.execute(empty, 1)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void findingsHaveDeterministicOrderAndCountEachInvalidRecordOnce() throws Exception {
        var result = new ValidationHandler().execute(json.readTree("""
                {"records":[{"id":" ","amount":-1},{"id":"b","amount":0}]}
                """), 1);
        assertThat(result).isEqualTo(json.readTree("""
                {"total":2,"valid":1,"invalid":1,"findings":[
                  {"index":0,"code":"BLANK_ID"},{"index":0,"code":"NEGATIVE_AMOUNT"}]}
                """));
    }

    @Test
    void settingsRequireBoundedConcurrencyAndLeaseHeadroom() {
        assertThatThrownBy(() -> new WorkerSettings(true, 0, 1, 30000, 5000)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new WorkerSettings(true, 4, 0, 30000, 5000)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new WorkerSettings(true, 4, 1, 2999, 1000)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new WorkerSettings(true, 4, 1, 30000, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThat(new WorkerSettings(true, 4, 1, 3000, 1000).leaseMs()).isEqualTo(3000);
    }
}
