package com.taskforge.management;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.NumericNode;
import com.taskforge.core.JobType;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.HexFormat;
import java.util.Set;
import java.util.TreeSet;

record Submission(JobType type, String payload, Instant scheduledAt, int maxAttempts, String hash) {
    static Submission normalize(SubmitJobRequest input) {
        int limit = input.maxAttempts() == null ? 3 : input.maxAttempts();
        if (limit < 1 || limit > 10 || input.type() == null) {
            throw new InvalidRequest("Provide a job type and maxAttempts between 1 and 10.");
        }
        Instant schedule = parseSchedule(input.scheduledAt());
        JsonNode payload = sorted(validate(input.type(), input.payload()));
        String json = payload.toString();
        if (json.getBytes(StandardCharsets.UTF_8).length > 65536) {
            throw new InvalidRequest("Canonical payload exceeds 64 KiB.");
        }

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

    private static ObjectNode validate(JobType type, JsonNode input) {
        if (!(input instanceof ObjectNode object)) {
            throw new InvalidRequest("payload must be an object.");
        }
        ObjectNode payload = object.deepCopy();
        switch (type) {
            case DEMO_TASK -> {
                requireFields(payload, Set.of("durationMs", "failUntilAttempt"));
                if (!payload.has("failUntilAttempt")) payload.put("failUntilAttempt", 0);
                checkInteger(payload.path("durationMs"), 20000, "durationMs");
                checkInteger(payload.path("failUntilAttempt"), 10, "failUntilAttempt");
            }
            case REPORT_GENERATION, DATA_VALIDATION -> {
                requireFields(payload, Set.of("records"));
                JsonNode records = payload.path("records");
                if (!records.isArray() || records.isEmpty() || records.size() > 1000) {
                    throw new InvalidRequest("records must be an array of 1 to 1000 items.");
                }
                boolean needsId = type == JobType.DATA_VALIDATION;
                Set<String> fields = needsId ? Set.of("id", "amount") : Set.of("amount");
                for (JsonNode item : records) {
                    if (!(item instanceof ObjectNode record)
                            || !(item.get("amount") instanceof NumericNode number) || number.isNaN()) {
                        throw new InvalidRequest("Each record requires a finite numeric amount.");
                    }
                    if (needsId) {
                        String id = record.path("id").textValue();
                        if (id == null || id.contains("\0") || !StandardCharsets.UTF_8.newEncoder().canEncode(id)) {
                            throw new InvalidRequest("Each validation record requires a UTF-8 string id without NUL.");
                        }
                    }
                    requireFields(record, fields);
                    var amount = number.decimalValue().stripTrailingZeros();
                    if (amount.scale() > 16383 || (long) amount.precision() - amount.scale() > 131072) {
                        throw new InvalidRequest("Amount exceeds the PostgreSQL numeric range.");
                    }
                    record.put("amount", amount);
                }
            }
        }
        return payload;
    }

    private static void requireFields(ObjectNode object, Set<String> allowed) {
        object.fieldNames().forEachRemaining(field -> {
            if (!allowed.contains(field)) throw new InvalidRequest("Unexpected payload field.");
        });
    }

    private static void checkInteger(JsonNode node, int max, String field) {
        if (!node.isIntegralNumber() || !node.canConvertToInt() || node.intValue() < 0 || node.intValue() > max) {
            throw new InvalidRequest(field + " must be an integer between 0 and " + max + ".");
        }
    }

    private static JsonNode sorted(JsonNode node) {
        if (node.isArray()) {
            var array = JsonNodeFactory.instance.arrayNode();
            node.forEach(value -> array.add(sorted(value)));
            return array;
        }
        if (!node.isObject()) return node;
        var keys = new TreeSet<String>();
        node.fieldNames().forEachRemaining(keys::add);
        var object = JsonNodeFactory.instance.objectNode();
        keys.forEach(key -> object.set(key, sorted(node.get(key))));
        return object;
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
