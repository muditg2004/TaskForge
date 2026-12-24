package com.taskforge.worker;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.taskforge.core.JobExecutionRequested;
import com.rabbitmq.client.Channel;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.ApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class WorkerApplicationIT {
    private static final String QUEUE = JobExecutionRequested.QUEUE;
    private static final String DLQ = "taskforge.jobs.dlq";

    @TestConfiguration(proxyBeanMethods = false)
    static class BrokerFixture {
        @Bean
        Declarables testTopology() {
            var exchange = new DirectExchange("taskforge.jobs.dlx");
            var dead = QueueBuilder.durable(DLQ).build();
            var queue = QueueBuilder.durable(QUEUE).deadLetterExchange(exchange.getName())
                    .deadLetterRoutingKey("job.rejected").build();
            return new Declarables(exchange, dead, queue,
                    BindingBuilder.bind(dead).to(exchange).with("job.rejected"));
        }
    }

    @Autowired JdbcTemplate sql;
    @Autowired ObjectMapper mapper;
    @Autowired RabbitTemplate rabbit;
    @Autowired ExecutionStore store;
    @Autowired ExecutionConsumer consumer;
    @Autowired TransactionTemplate tx;

    private JobExecutionRequested fixture(String type, String payload) throws Exception {
        UUID job = UUID.randomUUID();
        var event = JobExecutionRequested.create(job, 1, Instant.now().truncatedTo(ChronoUnit.MICROS));
        sql.update("""
                INSERT INTO jobs (id,job_type,payload,status,request_hash,scheduled_at,dispatch_version,created_at,updated_at)
                VALUES (?, ?, CAST(? AS jsonb), 'QUEUED', repeat('a',64), now(), 1, now(), now())
                """, job, type, payload);
        sql.update("""
                INSERT INTO outbox_events (id,job_id,dispatch_version,event_type,payload,status,next_publish_at,created_at)
                VALUES (?,?,1,?,CAST(? AS jsonb),'PUBLISHING',now(),now())
                """, event.eventId(), job, event.eventType(), mapper.writeValueAsString(event));
        return event;
    }

    private JobExecutionRequested demo(int ms) throws Exception {
        return fixture("DEMO_TASK", "{\"durationMs\":" + ms + "}");
    }

    private Message message(JobExecutionRequested event) throws Exception {
        var properties = new MessageProperties();
        properties.setMessageId(event.eventId().toString());
        properties.setContentType("application/json");
        return new Message(mapper.writeValueAsBytes(event), properties);
    }

    private String status(JobExecutionRequested event) {
        return sql.queryForObject("SELECT status FROM jobs WHERE id=?", String.class, event.jobId());
    }

    private void finished(JobExecutionRequested event, String state) {
        await().atMost(20, TimeUnit.SECONDS).untilAsserted(() -> assertThat(status(event)).isEqualTo(state));
        assertThat(sql.queryForObject("""
                SELECT count(*) FROM jobs j JOIN job_execution_attempts a ON a.job_id=j.id
                WHERE j.id=? AND j.attempt_count=1 AND a.attempt_number=1 AND a.status=j.status
                  AND a.duration_ms>=0 AND j.completed_at=a.finished_at AND j.lease_token IS NULL
                  AND j.lease_owner IS NULL AND j.lease_expires_at IS NULL
                """, Integer.class, event.jobId())).isEqualTo(1);
    }

    @Test
    void executesBeforePublicationFinalizationAndSkipsDuplicates() throws Exception {
        var event = demo(200);
        rabbit.send(QUEUE, message(event));
        rabbit.send(QUEUE, message(event));
        finished(event, "SUCCEEDED");
        assertThat(sql.queryForObject("SELECT result->>'attemptNumber' FROM jobs WHERE id=?",
                String.class, event.jobId())).isEqualTo("1");
        var channel = mock(Channel.class);
        consumer.onMessage(message(event), channel);
        verify(channel).basicAck(0, false);
        assertThat(sql.queryForObject("SELECT count(*) FROM job_execution_attempts WHERE job_id=?",
                Integer.class, event.jobId())).isOne();
    }

    @Test
    void concurrentTransactionsProduceOneClaim() throws Exception {
        var event = demo(0);
        var contender = tx.execute(ignored -> {
            var claim = store.claim(event).orElseThrow();
            assertThat(sql.queryForObject("""
                    SELECT count(*) FROM job_execution_attempts WHERE job_id=? AND lease_token=? AND status='RUNNING'
                    """, Integer.class, event.jobId(), claim.token())).isOne();
            return CompletableFuture.supplyAsync(() -> store.claim(event));
        });
        assertThat(contender.get(10, TimeUnit.SECONDS)).isEmpty();
        assertThat(status(event)).isEqualTo("RUNNING");
    }

    @Test
    void rollsBackClaimOnAttemptCollisionAndRequeuesWithoutAck() throws Exception {
        var event = demo(0);
        sql.update("""
                INSERT INTO job_execution_attempts(id,job_id,attempt_number,worker_id,lease_token,status,started_at)
                VALUES(gen_random_uuid(),?,1,'fixture',gen_random_uuid(),'RUNNING',now())
                """, event.jobId());
        assertThatThrownBy(() -> store.claim(event)).isInstanceOf(DataIntegrityViolationException.class);
        var channel = mock(Channel.class);
        consumer.onMessage(message(event), channel);
        verify(channel).basicNack(0, false, true);
        verifyNoMoreInteractions(channel);
        assertThat(status(event)).isEqualTo("QUEUED");
        assertThat(sql.queryForObject("SELECT attempt_count FROM jobs WHERE id=?", Integer.class, event.jobId())).isZero();
    }

    @Test
    void staleDispatchIsAcknowledgedWithoutClaim() throws Exception {
        var event = demo(0);
        sql.update("UPDATE jobs SET dispatch_version=2 WHERE id=?", event.jobId());
        var channel = mock(Channel.class);
        consumer.onMessage(message(event), channel);
        verify(channel).basicAck(0, false);
        assertThat(status(event)).isEqualTo("QUEUED");
    }

    @Test
    void refusesMismatchedAndExpiredLeasesAndRollsBackMissingAttempt() throws Exception {
        var event = demo(0);
        var claim = store.claim(event).orElseThrow();
        var wrong = new ExecutionStore.Claim(event, claim.type(), claim.payload(), 1, UUID.randomUUID());
        assertThat(store.finish(wrong, mapper.createObjectNode(), null)).isEmpty();
        sql.update("UPDATE job_execution_attempts SET lease_token=gen_random_uuid() WHERE job_id=?", event.jobId());
        assertThatThrownBy(() -> store.finish(claim, mapper.createObjectNode(), null))
                .isInstanceOf(IllegalStateException.class);
        assertThat(status(event)).isEqualTo("RUNNING");
        sql.update("UPDATE jobs SET lease_expires_at=now()-interval '1 second' WHERE id=?", event.jobId());
        assertThat(store.finish(claim, null, "failed")).isEmpty();
        assertThat(status(event)).isEqualTo("RUNNING");
    }

    @Test
    void handlesTerminalFailureAndBusinessFindings() throws Exception {
        var failure = fixture("DEMO_TASK", """
                {"durationMs":0,"failUntilAttempt":1}
                """);
        var report = fixture("REPORT_GENERATION", """
                {"records":[{"amount":0.1},{"amount":0.2}]}
                """);
        var validation = fixture("DATA_VALIDATION", """
                {"records":[{"id":" ","amount":-1}]}
                """);
        for (var event : java.util.List.of(failure, report, validation)) rabbit.send(QUEUE, message(event));
        finished(failure, "FAILED");
        finished(report, "SUCCEEDED");
        finished(validation, "SUCCEEDED");
        assertThat(sql.queryForObject("SELECT last_error FROM jobs WHERE id=?", String.class, failure.jobId()))
                .isEqualTo("DEMO_TASK configured failure");
        assertThat(sql.queryForObject("SELECT result->>'sum' FROM jobs WHERE id=?", String.class, report.jobId()))
                .isEqualTo("0.3");
        assertThat(sql.queryForObject("SELECT result->>'invalid' FROM jobs WHERE id=?", String.class, validation.jobId()))
                .isEqualTo("1");
    }

    @Test
    void malformedUnknownAndMismatchedMessagesReachDlq() throws Exception {
        var event = demo(0);
        var mismatch = message(event);
        mismatch.getMessageProperties().setMessageId(UUID.randomUUID().toString());
        var unknown = JobExecutionRequested.create(event.jobId(), 1, event.occurredAt());
        var unsupported = new JobExecutionRequested(2, event.eventId(), event.eventType(),
                event.jobId(), 1, event.occurredAt());
        for (var bad : java.util.List.of(new Message(new byte[]{1}), mismatch, message(unknown), message(unsupported))) {
            rabbit.send(QUEUE, bad);
            assertThat(rabbit.receive(DLQ, 10000)).isNotNull();
        }
        assertThat(status(event)).isEqualTo("QUEUED");
    }

    @Test
    void independentJobsOverlap() throws Exception {
        var first = demo(1500);
        var second = demo(1500);
        rabbit.send(QUEUE, message(first));
        rabbit.send(QUEUE, message(second));
        finished(first, "SUCCEEDED");
        finished(second, "SUCCEEDED");
        assertThat(sql.queryForObject("""
                SELECT max(started_at) < min(finished_at) FROM job_execution_attempts WHERE job_id IN (?,?)
                """, Boolean.class, first.jobId(), second.jobId())).isTrue();
    }

    @Container
    static final PostgreSQLContainer<?> db = new PostgreSQLContainer<>("postgres:17.8")
            .withInitScript("V1__create_taskforge_schema.sql");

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

    @Test
    void startsWithHealthyInfrastructure(@Autowired TestRestTemplate http,
                                         @Autowired JdbcTemplate jdbc,
                                         @Autowired ApplicationContext context) {
        assertThat(http.getForObject("/actuator/health", String.class)).contains("\"status\":\"UP\"");
        assertThat(context.containsBean("flyway")).isFalse();
        assertThat(jdbc.queryForObject(
                "select to_regclass('public.flyway_schema_history') is not null", Boolean.class))
                .isFalse();
        var identity = context.getBean(WorkerIdentity.class);
        assertThat(identity.id()).isNotBlank().isEqualTo(context.getEnvironment().getProperty("taskforge.worker-id"));
        assertThat(context.getBean(WorkerIdentity.class)).isSameAs(identity);
        assertThat(context.getBean(com.taskforge.core.JobRepository.class)).isNotNull();
        assertThat(context.getBean(jakarta.persistence.EntityManagerFactory.class)
                .getMetamodel().getEntities()).hasSize(3);
    }
}
