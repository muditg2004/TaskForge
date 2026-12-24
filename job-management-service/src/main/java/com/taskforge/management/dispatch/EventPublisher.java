package com.taskforge.management.dispatch;

import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Component
class EventPublisher {
    enum Outcome { CONFIRMED, RETURNED, NACK, TIMEOUT, INTERRUPTED, BROKER_FAILURE }

    private final RabbitTemplate rabbit;
    private final OutboxSettings settings;

    EventPublisher(RabbitTemplate rabbit, OutboxSettings settings) {
        this.rabbit = rabbit;
        this.settings = settings;
    }

    Outcome publish(OutboxStore.Claim claim) {
        var properties = new MessageProperties();
        properties.setMessageId(claim.eventId().toString());
        properties.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        properties.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
        var message = new Message(claim.body().getBytes(StandardCharsets.UTF_8), properties);
        var correlation = new CorrelationData(claim.token().toString());
        try {
            rabbit.send(DispatchConfiguration.EXCHANGE, DispatchConfiguration.ROUTE, message, correlation);
            var confirm = correlation.getFuture().get(settings.confirmTimeoutMs(), TimeUnit.MILLISECONDS);
            // Spring AMQP populates returned before completing the correlated confirm.
            if (correlation.getReturned() != null) return Outcome.RETURNED;
            return confirm.isAck() ? Outcome.CONFIRMED : Outcome.NACK;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return Outcome.INTERRUPTED;
        } catch (TimeoutException ex) {
            return Outcome.TIMEOUT;
        } catch (AmqpException | ExecutionException | IllegalStateException ex) {
            return Outcome.BROKER_FAILURE;
        }
    }
}
