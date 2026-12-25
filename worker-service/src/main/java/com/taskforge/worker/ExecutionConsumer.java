package com.taskforge.worker;

import com.rabbitmq.client.Channel;
import com.taskforge.core.JobExecutionRequested;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.spi.LoggingEventBuilder;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.listener.api.ChannelAwareMessageListener;
import org.springframework.stereotype.Component;

import java.io.IOException;

@Component
class ExecutionConsumer implements ChannelAwareMessageListener {
    private static final Logger log = LoggerFactory.getLogger(ExecutionConsumer.class);
    private final DispatchMessage decoder;
    private final ExecutionStore store;
    private final HandlerRegistry handlers;
    private final WorkerIdentity worker;

    private final Heartbeats heartbeats;

    ExecutionConsumer(DispatchMessage decoder, ExecutionStore store, HandlerRegistry handlers, WorkerIdentity worker,
                      Heartbeats heartbeats) {
        this.heartbeats = heartbeats;
        this.decoder = decoder;
        this.store = store;
        this.handlers = handlers;
        this.worker = worker;
    }

    @Override
    public void onMessage(Message message, Channel channel) throws IOException {
        long tag = message.getMessageProperties().getDeliveryTag();
        try {
            execute(decoder.decode(message));
        } catch (DispatchMessage.Invalid ex) {
            log.atWarn().addKeyValue("workerId", worker.id()).log("Rejected invalid dispatch");
            channel.basicReject(tag, false);
            return;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            channel.basicNack(tag, false, true);
            return;
        } catch (RuntimeException ex) {
            log.atWarn().addKeyValue("workerId", worker.id()).addKeyValue("failure", ex.getClass().getSimpleName())
                    .log("Execution state uncertain, requeueing");
            try {
                Thread.sleep(1000);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            channel.basicNack(tag, false, true);
            return;
        }
        channel.basicAck(tag, false);
    }

    private void execute(JobExecutionRequested event) throws InterruptedException {
        var candidate = store.claim(event);
        if (candidate.isEmpty()) {
            fields(event).addKeyValue("executionStatus", "STALE_OR_DUPLICATE").log("Skipped dispatch");
            return;
        }
        var claim = candidate.get();
        fields(event).addKeyValue("attemptNumber", claim.number()).addKeyValue("maxAttempts", claim.maxAttempts())
                .addKeyValue("executionStatus", "RUNNING").log("Claim committed");

        var watch = heartbeats.start(claim);
        ExecutionOutcome outcome;
        try (watch) {
            outcome = ExecutionOutcome.execute(handlers.get(claim.type()), claim);
        }
        if (watch.lost()) {
            fields(event).addKeyValue("attemptNumber", claim.number())
                    .addKeyValue("executionStatus", "STALE_LEASE").log("Discarded stale result");
            return;
        }
        if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
        var completion = store.finish(claim, outcome);
        var entry = fields(event).addKeyValue("attemptNumber", claim.number())
                .addKeyValue("maxAttempts", claim.maxAttempts())
                .addKeyValue("failureClassification", outcome.classification());
        if (completion.isEmpty()) {
            entry.addKeyValue("executionStatus", "STALE_LEASE").log("Completion fenced");
        } else {
            entry.addKeyValue("executionStatus", completion.get().status())
                    .addKeyValue("retryDelayMs", completion.get().retryDelayMs())
                    .addKeyValue("nextRunAt", completion.get().nextRunAt())
                    .addKeyValue("durationMs", completion.get().durationMs()).log("Completion committed");
        }
    }

    private LoggingEventBuilder fields(JobExecutionRequested event) {
        return log.atInfo().addKeyValue("workerId", worker.id()).addKeyValue("jobId", event.jobId())
                .addKeyValue("eventId", event.eventId()).addKeyValue("dispatchVersion", event.dispatchVersion());
    }
}
