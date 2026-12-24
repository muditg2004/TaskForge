package com.taskforge.worker;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.taskforge.core.JobType;
import org.springframework.stereotype.Component;

@Component
class DemoTaskHandler implements JobHandler {
    static class DemoFailure extends RuntimeException {}

    public JobType type() {
        return JobType.DEMO_TASK;
    }

    public JsonNode execute(JsonNode payload, int attemptNumber) throws InterruptedException {
        int duration = payload.required("durationMs").intValue();
        if (duration < 0 || duration > 20000) throw new IllegalArgumentException();
        Thread.sleep(duration);
        if (attemptNumber <= payload.path("failUntilAttempt").asInt(0)) throw new DemoFailure();
        return JsonNodeFactory.instance.objectNode().put("durationMs", duration).put("attemptNumber", attemptNumber);
    }
}
