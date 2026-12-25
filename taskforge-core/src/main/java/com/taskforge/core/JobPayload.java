package com.taskforge.core;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.NumericNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.TreeSet;

/** The same canonical payload contract applies at submission and execution. */
public final class JobPayload {
    private JobPayload() {}

    public static final class Invalid extends IllegalArgumentException {
        private Invalid(String message) {
            super(message);
        }
    }

    public static JsonNode normalize(JobType type, JsonNode input) {
        JsonNode payload = sorted(validate(type, input));
        if (payload.toString().getBytes(StandardCharsets.UTF_8).length > 65536) {
            throw new Invalid("Canonical payload exceeds 64 KiB.");
        }
        return payload;
    }

    private static ObjectNode validate(JobType type, JsonNode input) {
        if (!(input instanceof ObjectNode object)) {
            throw new Invalid("payload must be an object.");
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
                    throw new Invalid("records must be an array of 1 to 1000 items.");
                }
                boolean needsId = type == JobType.DATA_VALIDATION;
                Set<String> fields = needsId ? Set.of("id", "amount") : Set.of("amount");
                for (JsonNode item : records) {
                    if (!(item instanceof ObjectNode record)
                            || !(item.get("amount") instanceof NumericNode number) || number.isNaN()) {
                        throw new Invalid("Each record requires a finite numeric amount.");
                    }
                    if (needsId) {
                        String id = record.path("id").textValue();
                        if (id == null || id.contains("\0") || !StandardCharsets.UTF_8.newEncoder().canEncode(id)) {
                            throw new Invalid("Each validation record requires a UTF-8 string id without NUL.");
                        }
                    }
                    requireFields(record, fields);
                    var amount = number.decimalValue().stripTrailingZeros();
                    // JSONB expands exponents. Even a mixed-scale sum of 1000 amounts
                    // needs at most 493 integer and 490 fractional digits (Jackson limit 1000).
                    if (amount.scale() > 490 || (long) amount.precision() - amount.scale() > 490) {
                        throw new Invalid("Amount exceeds 490 integer or 490 fractional digits.");
                    }
                    record.put("amount", amount);
                }
            }
        }
        return payload;
    }

    private static void requireFields(ObjectNode object, Set<String> allowed) {
        object.fieldNames().forEachRemaining(field -> {
            if (!allowed.contains(field)) throw new Invalid("Unexpected payload field.");
        });
    }

    private static void checkInteger(JsonNode node, int max, String field) {
        if (!node.isIntegralNumber() || !node.canConvertToInt() || node.intValue() < 0 || node.intValue() > max) {
            throw new Invalid(field + " must be an integer between 0 and " + max + ".");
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
}
