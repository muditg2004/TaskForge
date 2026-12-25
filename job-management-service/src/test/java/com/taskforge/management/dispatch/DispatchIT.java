package com.taskforge.management.dispatch;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.taskforge.core.JobExecutionRequested;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static com.taskforge.management.dispatch.DispatchConfiguration.*;
import static org.assertj.core.api.Assertions.*;

@Testcontainers
@SpringBootTest(properties = {"taskforge.scheduler.enabled=false", "taskforge.outbox.enabled=false",
        "taskforge.scheduler.batch-size=2", "taskforge.outbox.max-events=1"})
class DispatchIT {
    @Container
    static final PostgreSQLContainer<?> db = new PostgreSQLContainer<>("postgres:17.8");
    @Container
    static final RabbitMQContainer broker = new RabbitMQContainer("rabbitmq:4.1.8-management");

    @DynamicPropertySource
    static void connections(DynamicPropertyRegistry properties) {
        properties.add("spring.datasource.url", db::getJdbcUrl);
        properties.add("spring.datasource.username", db::getUsername);
        properties.add("spring.datasource.password", db::getPassword);
        properties.add("spring.rabbitmq.host", broker::getHost);
        properties.add("spring.rabbitmq.port", broker::getAmqpPort);
        properties.add("spring.rabbitmq.username", broker::getAdminUsername);
        properties.add("spring.rabbitmq.password", broker::getAdminPassword);
    }

    @Autowired JdbcTemplate jdbc;
    @Autowired TransactionTemplate transaction;
    @Autowired JobDispatcher dispatcher;
    @Autowired OutboxStore store;
    @Autowired EventPublisher publisher;
    @Autowired OutboxRelay relay;
    @Autowired AmqpAdmin admin;
    @Autowired RabbitTemplate rabbit;
    @Autowired CachingConnectionFactory connections;
    @Autowired ObjectMapper mapper;

    @BeforeEach
    void resetDisposableFixtures() throws Exception {
        try (var connection = jdbc.getDataSource().getConnection()) {
            assertThat(connection.getMetaData().getURL()).isEqualTo(db.getJdbcUrl());
        }
        assertThat(connections.getPort()).isEqualTo(broker.getAmqpPort());
        jdbc.execute("TRUNCATE jobs, job_execution_attempts, outbox_events");
        admin.purgeQueue(QUEUE, false);
    }

    private UUID job(int seconds) {
        return jdbc.queryForObject("""
                INSERT INTO jobs (id, job_type, payload, status, request_hash, scheduled_at,
                                  next_run_at, created_at, updated_at)
                SELECT gen_random_uuid(), 'DEMO_TASK', '{"durationMs":1}', 'PENDING', repeat('a',64),
                       due, due, now(), now() FROM (SELECT now() + ? * interval '1 second' AS due) t
                RETURNING id
                """, UUID.class, seconds);
    }

    private String status(UUID id) {
        return jdbc.queryForObject("SELECT status FROM jobs WHERE id=?", String.class, id);
    }

    private JobExecutionRequested dispatchOne() {
        job(0);
        return dispatcher.dispatch().getFirst();
    }

    private Map<String, Object> event() {
        return jdbc.queryForMap("SELECT * FROM outbox_events");
    }

    @Test
    void dispatchesOnlyDueEligibleJobsAndKeepsAttempts() {
        var immediate = job(0);
        var future = job(3600);
        var retry = job(-10);
        var spent = job(-20);
        var unscheduled = job(-30);
        jdbc.update("UPDATE jobs SET status='RETRY_WAIT', dispatch_version=4, attempt_count=2 WHERE id=?", retry);
        jdbc.update("UPDATE jobs SET attempt_count=max_attempts WHERE id=?", spent);
        jdbc.update("UPDATE jobs SET next_run_at=null WHERE id=?", unscheduled);
        var events = dispatcher.dispatch();
        assertThat(events).extracting(JobExecutionRequested::jobId).containsExactlyInAnyOrder(immediate, retry);
        assertThat(status(immediate)).isEqualTo("QUEUED");
        assertThat(status(future)).isEqualTo("PENDING");
        assertThat(jdbc.queryForMap("SELECT dispatch_version, attempt_count, next_run_at FROM jobs WHERE id=?", retry))
                .containsEntry("dispatch_version", 5L).containsEntry("attempt_count", 2).containsEntry("next_run_at", null);
        assertThat(dispatcher.dispatch()).isEmpty();
        jdbc.update("UPDATE jobs SET next_run_at = now() WHERE id=?", future);
        assertThat(dispatcher.dispatch()).extracting(JobExecutionRequested::jobId).containsExactly(future);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox_events", Integer.class)).isEqualTo(3);
    }

    @Test
    void retryWaitRequiresDatabaseDeadlineAndCreatesFreshDispatch() {
        var first = dispatchOne();
        jdbc.update("""
                UPDATE jobs SET status='RETRY_WAIT', attempt_count=1, next_run_at=now()+interval '1 hour'
                WHERE id=?
                """, first.jobId());
        assertThat(dispatcher.dispatch()).isEmpty();
        assertThat(event()).containsEntry("id", first.eventId());
        jdbc.update("UPDATE jobs SET next_run_at=now() WHERE id=?", first.jobId());
        var second = dispatcher.dispatch().getFirst();
        assertThat(second.jobId()).isEqualTo(first.jobId());
        assertThat(second.eventId()).isNotEqualTo(first.eventId());
        assertThat(second.dispatchVersion()).isEqualTo(first.dispatchVersion() + 1);
        assertThat(jdbc.queryForList("SELECT id FROM outbox_events WHERE job_id=? ORDER BY dispatch_version",
                UUID.class, first.jobId())).containsExactly(first.eventId(), second.eventId());
        assertThat(jdbc.queryForObject("SELECT attempt_count FROM jobs WHERE id=?", Integer.class, first.jobId()))
                .isOne();
    }

    @Test
    void limitsBatchesInDueOrder() {
        UUID last = job(0);
        job(-10);
        job(-20);
        assertThat(dispatcher.dispatch()).hasSize(2);
        assertThat(status(last)).isEqualTo("PENDING");
        assertThat(dispatcher.dispatch()).hasSize(1);
    }

    @Test
    void competingTransactionSkipsLockedJob() {
        job(0);
        transaction.executeWithoutResult(tx -> {
            assertThat(dispatcher.dispatch()).hasSize(1);
            assertThat(CompletableFuture.supplyAsync(dispatcher::dispatch)
                    .orTimeout(5, TimeUnit.SECONDS).join()).isEmpty();
        });
        assertThat(event()).containsEntry("dispatch_version", 1L).containsEntry("status", "PENDING")
                .containsEntry("publish_attempts", 0).containsEntry("claim_token", null)
                .containsEntry("claim_expires_at", null).containsEntry("published_at", null)
                .containsEntry("last_error", null);
    }

    @Test
    void conflictingInsertRollsBackEntireBatch() {
        UUID id = job(0);
        UUID other = job(-1);
        jdbc.update("""
                INSERT INTO outbox_events(id,job_id,dispatch_version,event_type,payload,status,next_publish_at,created_at)
                VALUES(gen_random_uuid(),?,1,'JOB_EXECUTION_REQUESTED','{}','PENDING',now(),now())
                """, id);
        assertThatThrownBy(dispatcher::dispatch).isInstanceOf(DataIntegrityViolationException.class);
        assertThat(status(id)).isEqualTo("PENDING");
        assertThat(status(other)).isEqualTo("PENDING");
        assertThat(jdbc.queryForObject("SELECT sum(dispatch_version) FROM jobs", Long.class)).isZero();
        assertThat(event()).containsEntry("job_id", id);
    }

    private void expire() {
        jdbc.update("UPDATE outbox_events SET claim_expires_at=now()-interval '1 second'");
    }

    @Test
    void competingClaimsAndStaleWritesAreFenced() {
        dispatchOne();
        var old = transaction.execute(tx -> {
            var claim = store.claim().orElseThrow();
            assertThat(CompletableFuture.supplyAsync(store::claim).orTimeout(5, TimeUnit.SECONDS).join()).isEmpty();
            return claim;
        });
        assertThat(store.claim()).isEmpty();
        expire();
        assertThat(store.complete(old)).isFalse();
        assertThat(store.retry(old, "TIMEOUT")).isFalse();
        var current = store.claim().orElseThrow();
        assertThat(current.token()).isNotEqualTo(old.token());
        assertThat(current.attempt()).isEqualTo(2);
        assertThat(store.complete(old)).isFalse();
        assertThat(store.retry(old, "NACK")).isFalse();
        assertThat(event()).containsEntry("claim_token", current.token()).containsEntry("status", "PUBLISHING");
    }

    private Message receive() {
        var message = rabbit.receive(QUEUE, 5000);
        assertThat(message).isNotNull();
        return message;
    }

    @Test
    void publishesPersistentJsonWithStableIdentifiers() throws Exception {
        var expected = dispatchOne();
        relay.drain();
        var message = receive();
        var props = message.getMessageProperties();
        assertThat(props.getMessageId()).isEqualTo(expected.eventId().toString());
        assertThat(props.getReceivedDeliveryMode()).isEqualTo(MessageDeliveryMode.PERSISTENT);
        assertThat(props.getContentType()).isEqualTo("application/json");
        assertThat(props.getHeaders()).doesNotContainKey("__TypeId__");
        var json = mapper.readTree(message.getBody());
        assertThat(json.size()).isEqualTo(6);
        assertThat(json.get("schemaVersion").asInt()).isEqualTo(1);
        assertThat(json.get("eventType").asText()).isEqualTo("JOB_EXECUTION_REQUESTED");
        assertThat(json.get("occurredAt").asText()).endsWith("Z");
        assertThat(mapper.treeToValue(json, JobExecutionRequested.class)).isEqualTo(expected);
        assertThat(event()).containsEntry("id", expected.eventId()).containsEntry("job_id", expected.jobId())
                .containsEntry("dispatch_version", 1L).containsEntry("status", "PUBLISHED")
                .containsEntry("claim_token", null).containsEntry("claim_expires_at", null)
                .containsEntry("publish_attempts", 1).containsEntry("last_error", null);
        assertThat(event().get("published_at")).isNotNull();
    }

    @Test
    void confirmedButUnrecordedPublicationCanRepeatWithIdenticalBody() {
        dispatchOne();
        var claim = store.claim().orElseThrow();
        assertThat(publisher.publish(claim)).isEqualTo(EventPublisher.Outcome.CONFIRMED);
        var first = receive();
        expire();
        relay.drain();
        var second = receive();
        assertThat(second.getBody()).isEqualTo(first.getBody());
        assertThat(second.getMessageProperties().getMessageId()).isEqualTo(claim.eventId().toString());
        assertThat(event()).containsEntry("status", "PUBLISHED").containsEntry("publish_attempts", 2);
    }

    @Test
    void mandatoryReturnOverridesPositiveConfirm() {
        dispatchOne();
        var binding = new Binding(QUEUE, Binding.DestinationType.QUEUE, EXCHANGE, ROUTE, null);
        admin.removeBinding(binding);
        try {
            relay.drain();
            assertThat(event()).containsEntry("status", "PENDING").containsEntry("last_error", "RETURNED")
                    .containsEntry("published_at", null).containsEntry("claim_token", null);
            assertThat(rabbit.receive(QUEUE)).isNull();
        } finally {
            admin.declareBinding(binding);
        }
    }

    @Test
    void brokerOutageKeepsEventAndRecoveryPublishesIt() throws Exception {
        var expected = dispatchOne();
        assertThat(broker.execInContainer("rabbitmqctl", "stop_app").getExitCode()).isZero();
        try {
            connections.resetConnection();
            relay.drain();
            assertThat(event()).containsEntry("status", "PENDING").containsEntry("publish_attempts", 1)
                    .containsEntry("last_error", "BROKER_FAILURE").containsEntry("claim_expires_at", null);
            assertThat(jdbc.queryForObject("""
                    SELECT next_publish_at >= created_at + interval '1 second' FROM outbox_events
                    """, Boolean.class)).isTrue();
        } finally {
            assertThat(broker.execInContainer("rabbitmqctl", "start_app").getExitCode()).isZero();
        }
        org.awaitility.Awaitility.await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> {
            relay.drain();
            assertThat(event()).containsEntry("status", "PUBLISHED").containsEntry("last_error", null);
        });
        assertThat(receive().getMessageProperties().getMessageId()).isEqualTo(expected.eventId().toString());
    }
}
