package com.taskforge.worker;

import com.fasterxml.jackson.databind.JsonNode;
import com.taskforge.core.JobType;

interface JobHandler {
    JobType type();
    JsonNode execute(JsonNode payload, int attemptNumber) throws InterruptedException;
}
