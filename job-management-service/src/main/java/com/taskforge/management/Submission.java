package com.taskforge.management;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.taskforge.core.JobPayload;
import com.taskforge.core.JobType;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.HexFormat;

record Submission(JobType type, String payload, Instant scheduledAt, int maxAttempts, String hash) {
    static Submission normalize(SubmitJobRequest input) {
        int limit = input.maxAttempts() == null ? 3 : input.maxAttempts();
        if (limit < 1 || limit > 10 || input.type() == null) {
            throw new InvalidRequest("Provide a job type and maxAttempts between 1 and 10.");
        }
        Instant schedule = parseSchedule(input.scheduledAt());
        JsonNode payload;
        try {
            payload = JobPayload.normalize(input.type(), input.payload());
        } catch (JobPayload.Invalid invalid) {
            throw new InvalidRequest(invalid.getMessage());
        }
        String json = payload.toString();

        // Use fixed field order and null for immediate requests, independent of the insertion clock.
        ObjectNode request = JsonNodeFactory.instance.objectNode();
        request.put("maxAttempts", limit);
        request.set("payload", payload);
        request.put("scheduledAt", schedule == null ? null : schedule.toString());
        request.put("type", input.type().name());
        return new Submission(input.type(), json, schedule, limit, sha256(request.toString()));
    }

    private static Instant parseSchedule(String value) {
        if (value == null) return null;
        try {
            OffsetDateTime date = OffsetDateTime.parse(value);
            if (date.getYear() < 1 || date.getYear() > 9999) {
                throw new InvalidRequest("Use a scheduledAt year between 0001 and 9999.");
            }
            return date.toInstant();
        } catch (DateTimeParseException ex) {
            throw new InvalidRequest("scheduledAt must be an ISO-8601 timestamp with a UTC offset.");
        }
    }

    private static String sha256(String json) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(json.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException(ex);
        }
    }
}
