package com.taskforge.management;

import com.fasterxml.jackson.databind.JsonNode;
import com.taskforge.core.JobType;
import io.swagger.v3.oas.annotations.media.Schema;

public record SubmitJobRequest(
        @Schema(requiredMode = Schema.RequiredMode.REQUIRED) JobType type,
        @Schema(type = "object", requiredMode = Schema.RequiredMode.REQUIRED,
                description = "Up to 64 KiB canonical JSON. DEMO_TASK requires durationMs (0..20000), optional "
                        + "failUntilAttempt (0..10). REPORT_GENERATION and DATA_VALIDATION require 1..1000 "
                        + "records with numeric amount. DATA_VALIDATION also requires string id.",
                example = "{\"durationMs\":2000}") JsonNode payload,
        @Schema(type = "string", format = "date-time", description = "Omit or send null for immediate eligibility")
        String scheduledAt,
        @Schema(minimum = "1", maximum = "10", defaultValue = "3") Integer maxAttempts) {}
