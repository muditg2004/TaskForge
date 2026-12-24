package com.taskforge.worker;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.taskforge.core.JobType;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;

@Component
class ReportHandler implements JobHandler {
    public JobType type() {
        return JobType.REPORT_GENERATION;
    }

    public JsonNode execute(JsonNode payload, int attemptNumber) {
        var records = payload.required("records");
        if (!records.isArray() || records.isEmpty() || records.size() > 1000) throw new IllegalArgumentException();
        BigDecimal sum = BigDecimal.ZERO;
        BigDecimal minimum = records.get(0).required("amount").decimalValue();
        BigDecimal maximum = minimum;
        for (var record : records) {
            var amount = record.required("amount").decimalValue();
            sum = sum.add(amount);
            minimum = minimum.min(amount);
            maximum = maximum.max(amount);
        }
        return JsonNodeFactory.instance.objectNode().put("recordCount", records.size())
                .put("sum", sum).put("minimum", minimum).put("maximum", maximum);
    }
}
