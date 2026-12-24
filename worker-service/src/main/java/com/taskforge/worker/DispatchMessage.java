package com.taskforge.worker;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.taskforge.core.JobExecutionRequested;
import org.springframework.amqp.core.Message;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.UUID;

@Component
class DispatchMessage {
    static class Invalid extends RuntimeException {}

    private final ObjectReader reader;

    DispatchMessage(ObjectMapper mapper) {
        reader = mapper.reader().with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    }

    JobExecutionRequested decode(Message message) {
        try {
            var body = reader.readTree(message.getBody());
            if (body == null || !body.isObject() || body.size() != 6
                    || !body.path("schemaVersion").isInt()
                    || body.path("schemaVersion").intValue() != JobExecutionRequested.SCHEMA_VERSION
                    || !JobExecutionRequested.EVENT_TYPE.equals(body.path("eventType").textValue())
                    || !body.path("dispatchVersion").isIntegralNumber()
                    || !body.path("dispatchVersion").canConvertToLong()
                    || body.path("dispatchVersion").longValue() < 1) throw new Invalid();
            var eventId = uuid(body.path("eventId").textValue());
            var jobId = uuid(body.path("jobId").textValue());
            String timestamp = body.path("occurredAt").textValue();
            if (!eventId.toString().equals(message.getMessageProperties().getMessageId())
                    || timestamp == null || !timestamp.endsWith("Z")) throw new Invalid();
            return new JobExecutionRequested(JobExecutionRequested.SCHEMA_VERSION, eventId,
                    JobExecutionRequested.EVENT_TYPE, jobId, body.get("dispatchVersion").longValue(),
                    Instant.parse(timestamp));
        } catch (IOException | IllegalArgumentException | DateTimeParseException ex) {
            throw new Invalid();
        }
    }

    private UUID uuid(String value) {
        if (value == null || !UUID.fromString(value).toString().equals(value)) throw new Invalid();
        return UUID.fromString(value);
    }
}
