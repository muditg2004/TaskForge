package com.taskforge.management.dispatch;

import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class EventPublisherTest {
    @Test
    void lateAckCannotCompleteAnotherAttempt() {
        class Stub extends RabbitTemplate {
            CorrelationData previous;

            @Override
            public void send(String exchange, String route, Message message, CorrelationData current) {
                if (previous != null) {
                    assertThat(current.getId()).isNotEqualTo(previous.getId());
                    previous.getFuture().complete(new CorrelationData.Confirm(true, null));
                    current.getFuture().complete(new CorrelationData.Confirm(false, "rejected"));
                }
                previous = current;
            }
        }
        var publisher = new EventPublisher(new Stub(), new OutboxSettings(true, 1, 1, 100, 10, 1, 10));
        UUID event = UUID.randomUUID();
        UUID job = UUID.randomUUID();
        assertThat(publisher.publish(new OutboxStore.Claim(event, job, 1, UUID.randomUUID(), 1, "{}")))
                .isEqualTo(EventPublisher.Outcome.TIMEOUT);
        assertThat(publisher.publish(new OutboxStore.Claim(event, job, 1, UUID.randomUUID(), 2, "{}")))
                .isEqualTo(EventPublisher.Outcome.NACK);
    }
}
