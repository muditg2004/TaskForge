package com.taskforge.worker;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.taskforge.core.JobType;
import org.springframework.stereotype.Component;

@Component
class ValidationHandler implements JobHandler {
    public JobType type() {
        return JobType.DATA_VALIDATION;
    }

    public JsonNode execute(JsonNode payload, int attemptNumber) {
        var records = payload.required("records");
        if (!records.isArray() || records.isEmpty() || records.size() > 1000) throw new IllegalArgumentException();
        var result = JsonNodeFactory.instance.objectNode();
        var findings = result.putArray("findings");
        int invalid = 0;
        for (int i = 0; i < records.size(); i++) {
            var record = records.get(i);
            boolean blank = record.required("id").textValue().isBlank();
            boolean negative = record.required("amount").decimalValue().signum() < 0;
            if (blank) findings.addObject().put("index", i).put("code", "BLANK_ID");
            if (negative) findings.addObject().put("index", i).put("code", "NEGATIVE_AMOUNT");
            if (blank || negative) invalid++;
        }
        return result.put("total", records.size()).put("valid", records.size() - invalid).put("invalid", invalid);
    }
}
