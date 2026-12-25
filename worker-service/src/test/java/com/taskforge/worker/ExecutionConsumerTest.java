package com.taskforge.worker;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.rabbitmq.client.Channel;
import com.taskforge.core.JobExecutionRequested;
import com.taskforge.core.JobType;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.dao.DataAccessResourceFailureException;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

class ExecutionConsumerTest {
    private final ExecutionStore store = mock(ExecutionStore.class);
    private final HandlerRegistry registry = mock(HandlerRegistry.class);
    private final DispatchMessage decoder = mock(DispatchMessage.class);
    private final Channel channel = mock(Channel.class);
    private final Message message = new Message(new byte[0]);
    private final Heartbeats heartbeats = mock(Heartbeats.class);
    private final Heartbeats.Watch watch = mock(Heartbeats.Watch.class);
    private final ExecutionConsumer consumer = new ExecutionConsumer(decoder, store, registry, new WorkerIdentity("test"), heartbeats);
    private final JobExecutionRequested event = JobExecutionRequested.create(UUID.randomUUID(), 1, Instant.now());
    private final ExecutionStore.Claim claim = new ExecutionStore.Claim(event, JobType.DEMO_TASK,
            JsonNodeFactory.instance.objectNode().put("durationMs", 0), 1, 3, UUID.randomUUID());

    ExecutionConsumerTest() {
        when(decoder.decode(message)).thenReturn(event);
        when(store.claim(event)).thenReturn(Optional.of(claim));
        when(heartbeats.start(claim)).thenReturn(watch);
        when(registry.get(JobType.DEMO_TASK)).thenReturn(new DemoTaskHandler());
    }

    @Test
    void completionFailureIsNotRecordedAsHandlerFailureOrAcknowledged() throws Exception {
        when(store.finish(eq(claim), any())).thenThrow(new DataAccessResourceFailureException("test"));
        consumer.onMessage(message, channel);
        verify(store).finish(eq(claim), argThat(o -> o.classification() == ExecutionOutcome.Classification.SUCCESS));
        verify(store, times(1)).finish(any(), any());
        verify(watch).close();
        verify(channel).basicNack(0, false, true);
        verifyNoMoreInteractions(channel);
    }

    @Test
    void transientRenewalFailureDoesNotOverrideDefinitiveRejection() {
        var beats = new Heartbeats(store, new WorkerIdentity("test"), new WorkerSettings(true, 1, 1, 30000, 5000));
        when(store.renew(claim)).thenThrow(new DataAccessResourceFailureException("test"))
                .thenReturn(Optional.of(java.time.OffsetDateTime.now())).thenReturn(Optional.empty());
        try (var active = beats.start(claim)) {
            active.tick();
            assertThat(active.lost()).isFalse();
            active.tick();
            assertThat(active.lost()).isFalse();
            active.tick();
            assertThat(active.lost()).isTrue();
            active.tick();
            verify(store, times(3)).renew(claim);
        } finally {
            beats.shutdown();
        }
    }

    @Test
    void lostOwnershipDiscardsFinishedResult() throws Exception {
        when(watch.lost()).thenReturn(true);
        consumer.onMessage(message, channel);
        verify(watch).close();
        verify(store, never()).finish(any(), any());
        verify(channel).basicAck(0, false);
    }

    @Test
    void stopsRenewingBeforeSuccessAndFailurePersistence() throws Exception {
        when(store.finish(eq(claim), any())).thenReturn(Optional.of(
                new ExecutionStore.Completion("SUCCEEDED", 1, 0, null)));
        consumer.onMessage(message, channel);
        var failing = mock(JobHandler.class);
        when(failing.execute(any(), anyInt())).thenThrow(new DemoTaskHandler.DemoFailure());
        when(registry.get(JobType.DEMO_TASK)).thenReturn(failing);
        consumer.onMessage(message, channel);
        var order = inOrder(watch, store);
        order.verify(watch).close();
        order.verify(store).finish(eq(claim), argThat(o -> o.classification() == ExecutionOutcome.Classification.SUCCESS));
        order.verify(watch).close();
        order.verify(store).finish(eq(claim), argThat(o -> o.classification() == ExecutionOutcome.Classification.RETRYABLE));
    }

    @Test
    void interruptionRestoresFlagWithoutRecordingFailure() throws Exception {
        Thread.currentThread().interrupt();
        try {
            consumer.onMessage(message, channel);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
        verify(store, never()).finish(any(), any());
        verify(watch).close();
        verify(channel).basicNack(0, false, true);
        verifyNoMoreInteractions(channel);
    }
}
