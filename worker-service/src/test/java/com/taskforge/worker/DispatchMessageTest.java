package com.taskforge.worker;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.*;

class DispatchMessageTest {
    @Test
    void rejectsInvalidFieldsBeforeDatabaseAccess() throws Exception {
        var mapper = new ObjectMapper();
        var decoder = new DispatchMessage(mapper);
        var props = new MessageProperties();
        props.setMessageId(UUID.randomUUID().toString());
        ObjectNode valid = mapper.createObjectNode().put("schemaVersion", 1)
                .put("eventId", props.getMessageId()).put("eventType", "JOB_EXECUTION_REQUESTED")
                .put("jobId", UUID.randomUUID().toString()).put("dispatchVersion", 2)
                .put("occurredAt", "2026-12-25T05:00:00Z");
        assertThat(decoder.decode(new Message(mapper.writeValueAsBytes(valid), props)).dispatchVersion()).isEqualTo(2);
        for (var invalid : List.of(valid.deepCopy().put("schemaVersion", "1"),
                valid.deepCopy().put("eventId", "invalid"),
                valid.deepCopy().put("eventType", "OTHER"),
                valid.deepCopy().put("jobId", "0-0-0-0-0"),
                valid.deepCopy().put("dispatchVersion", 0),
                valid.deepCopy().put("dispatchVersion", 1.1),
                valid.deepCopy().put("occurredAt", "invalidZ"),
                valid.deepCopy().put("extra", 1))) {
            var message = new Message(mapper.writeValueAsBytes(invalid), props);
            assertThatThrownBy(() -> decoder.decode(message)).isInstanceOf(DispatchMessage.Invalid.class);
        }
    }
}
