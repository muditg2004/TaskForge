package com.taskforge.management;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;
import org.springframework.http.*;

import java.util.ArrayList;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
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
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"taskforge.recovery.enabled=false", "taskforge.scheduler.enabled=false", "taskforge.outbox.enabled=false"})
class JobManagementApplicationIT {
    private static final String BASE = "/api/v1/jobs";
    private static final String DEMO = """
            {"type":"DEMO_TASK","payload":{"durationMs":2}}
            """;

    @Autowired TestRestTemplate client;
    @Autowired JdbcTemplate database;

    private ResponseEntity<JsonNode> post(String json, String key) {
        var headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        if (key != null) headers.set("Idempotency-Key", key);
        return client.postForEntity(BASE, new HttpEntity<>(json, headers), JsonNode.class);
    }

    @Test
    void createsIndependentImmediateJobsAndReadsHistory() {
        var response = post(DEMO, null);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        var job = response.getBody();
        String path = BASE + "/" + job.get("id").asText();
        assertThat(response.getHeaders().getLocation().toString()).isEqualTo(path);
        assertThat(job.path("status").asText()).isEqualTo("PENDING");
        assertThat(job.get("scheduledAt")).isEqualTo(job.get("createdAt")).isEqualTo(job.get("nextRunAt"));
        assertThat(job.get("attemptCount").intValue()).isZero();
        assertThat(job.get("maxAttempts").intValue()).isEqualTo(3);
        assertThat(job.size()).isEqualTo(13);
        assertThat(client.getForObject(path, JsonNode.class)).isEqualTo(job);
        assertThat(client.getForObject(path + "/attempts", String.class)).isEqualTo("[]");
        assertThat(post(DEMO, null).getBody().get("id")).isNotEqualTo(job.get("id"));
    }

    @Test
    void preservesDecimalAmountsAndAcceptsPastSchedules() {
        String body = """
                {"type":"REPORT_GENERATION","payload":{"records":[{"amount":12.34567890123456789}]},
                 "scheduledAt":"2020-01-01T00:00:00Z"}
                """;
        var headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        var response = client.postForEntity(BASE, new HttpEntity<>(body, headers), String.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(response.getBody()).contains("12.34567890123456789", "2020-01-01T00:00:00Z", "PENDING");
        assertThat(client.getForObject(response.getHeaders().getLocation().getPath(), String.class))
                .contains("12.34567890123456789");
    }

    @Test
    void normalizesEquivalentScheduledSubmissions() {
        String key = UUID.randomUUID().toString();
        var original = post("""
                {"type":"DATA_VALIDATION","payload":{"records":[{"id":"a","amount":10.00}]},
                 "scheduledAt":"2099-01-01T05:30:00+05:30"}
                """, key);
        assertThat(original.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(original.getBody().get("nextRunAt").asText()).isEqualTo("2099-01-01T00:00:00Z");
        var replay = post("""
                {"scheduledAt":"2099-01-01T00:00:00Z","maxAttempts":3,
                 "payload":{"records":[{"amount":10,"id":"a"}]},"type":"DATA_VALIDATION"}
                """, key);
        assertThat(replay.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(replay.getBody()).isEqualTo(original.getBody());
        var conflict = post(DEMO, key);
        assertThat(conflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(conflict.getBody().path("code").asText()).isEqualTo("IDEMPOTENCY_CONFLICT");
    }

    @Test
    void concurrentConflictingRequestsHaveOneWinner() throws Exception {
        var key = UUID.randomUUID().toString();
        var barrier = new CyclicBarrier(2);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var one = pool.submit(() -> {
                barrier.await(10, TimeUnit.SECONDS);
                return post(DEMO, key).getStatusCode().value();
            });
            var two = pool.submit(() -> {
                barrier.await(10, TimeUnit.SECONDS);
                return post(DEMO.replace("2", "3"), key).getStatusCode().value();
            });
            assertThat(java.util.List.of(one.get(30, TimeUnit.SECONDS), two.get(30, TimeUnit.SECONDS)))
                    .containsExactlyInAnyOrder(201, 409);
        }
        assertThat(database.queryForObject("SELECT count(*) FROM jobs WHERE idempotency_key=?", Long.class, key))
                .isEqualTo(1L);
    }

    @Test
    void expandedAmountsMustRoundTrip() {
        String expanded = database.queryForObject("SELECT '1e1001'::jsonb::text", String.class);
        assertThat(expanded).hasSize(1002);
        org.assertj.core.api.Assertions.assertThatThrownBy(
                () -> new com.fasterxml.jackson.databind.ObjectMapper().readTree(expanded))
                .isInstanceOf(com.fasterxml.jackson.core.exc.StreamConstraintsException.class);
        String template = """
                {"type":"REPORT_GENERATION","payload":{"records":[{"amount":%s}]}}
                """;
        for (String value : new String[]{"1e1001", "-1e-1001", "1e490", "1e-491", "null", "true"}) {
            assertThat(post(template.formatted(value), null).getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        }
        String exact = "9".repeat(490) + "." + "1".repeat(490);
        var response = post(template.formatted(exact), null);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(client.getForObject(response.getHeaders().getLocation().getPath(), String.class)).contains(exact);
    }

    @Test
    void recordAndCanonicalByteLimitsAreInclusive() {
        String record = "{\"amount\":1}";
        String template = """
                {"type":"REPORT_GENERATION","payload":{"records":[%s]}}
                """;
        for (int n : new int[]{1000, 1001}) {
            String records = (record + ",").repeat(n - 1) + record;
            assertThat(post(template.formatted(records), null).getStatusCode())
                    .isEqualTo(n == 1000 ? HttpStatus.CREATED : HttpStatus.BAD_REQUEST);
        }
        String payload = "{\"records\":[{\"amount\":1,\"id\":\"\"}]}";
        for (int bytes : new int[]{65536, 65537}) {
            String value = payload.replace("\"\"", "\"" + "a".repeat(bytes - payload.length()) + "\"");
            assertThat(post("{\"type\":\"DATA_VALIDATION\",\"payload\":" + value + "}", null).getStatusCode())
                    .isEqualTo(bytes == 65536 ? HttpStatus.CREATED : HttpStatus.BAD_REQUEST);
        }
    }

    @Test
    void concurrentRequestsShareOneRow() throws Exception {
        String key = UUID.randomUUID().toString();
        var barrier = new CyclicBarrier(8);
        var results = new ArrayList<ResponseEntity<JsonNode>>();
        try (var pool = Executors.newFixedThreadPool(8)) {
            var calls = new ArrayList<Future<ResponseEntity<JsonNode>>>();
            for (int i = 0; i < 8; i++) {
                calls.add(pool.submit(() -> {
                    barrier.await(15, TimeUnit.SECONDS);
                    return post(DEMO, key);
                }));
            }
            for (var call : calls) results.add(call.get(30, TimeUnit.SECONDS));
        }
        assertThat(results).filteredOn(r -> r.getStatusCode().value() == 201).hasSize(1);
        assertThat(results).filteredOn(r -> r.getStatusCode().value() == 200).hasSize(7);
        assertThat(results).extracting(r -> r.getBody().get("id")).containsOnly(results.getFirst().getBody().get("id"));
        assertThat(database.queryForObject("select count(*) from jobs where idempotency_key = ?", Long.class, key))
                .isEqualTo(1L);
    }

    @Test
    void listsPendingJobsInDatabaseOrder() {
        post(DEMO, null);
        post(DEMO, null);
        var page = client.getForObject(BASE + "?status=PENDING&page=1&size=1", JsonNode.class);
        var ids = database.queryForList("select id from jobs order by created_at desc, id desc", UUID.class);
        assertThat(page.at("/content/0/id").asText()).isEqualTo(ids.get(1).toString());
        assertThat(page.get("totalElements").intValue()).isEqualTo(ids.size());
        assertThat(page.get("totalPages").intValue()).isEqualTo(ids.size());
        assertThat(client.getForObject(BASE + "?status=RUNNING", JsonNode.class).get("totalElements").intValue()).isZero();
        assertThat(client.getForObject(BASE, JsonNode.class).get("size").intValue()).isEqualTo(20);
    }

    @Test
    void missingJobAndHistoryReturnProblems() {
        String path = BASE + "/" + UUID.randomUUID();
        for (String url : new String[]{path, path + "/attempts"}) {
            var response = client.getForEntity(url, JsonNode.class);
            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
            assertThat(response.getBody().path("code").asText()).isEqualTo("JOB_NOT_FOUND");
        }
    }

    @Test
    void rejectsInvalidInputs() {
        for (String body : new String[]{"{", DEMO.replace("DEMO_TASK","OTHER"), DEMO.replace("2","-1"),
                DEMO.replace("2","2.1"), DEMO.replace("DEMO_TASK","REPORT_GENERATION"),
                DEMO.replace("\"type\"", "\"maxAttempts\":11,\"type\"")}) {
            var result = post(body, null);
            assertThat(result.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
            assertThat(result.getBody().path("code").asText()).isEqualTo("INVALID_REQUEST");
        }
        for (String key : new String[]{" ", "a".repeat(129)}) {
            assertThat(post(DEMO, key).getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        }
        for (String query : new String[]{"page=-1","size=0","size=101","status=WRONG","page=x","status="}) {
            assertThat(client.getForEntity(BASE + "?" + query, String.class).getStatusCode())
                    .isEqualTo(HttpStatus.BAD_REQUEST);
        }
    }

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

    @Test
    void startsWithHealthyInfrastructure(@Autowired TestRestTemplate http,
                                         @Autowired JdbcTemplate jdbc,
                                         @Autowired ApplicationContext context) {
        assertThat(http.getForObject("/actuator/health", String.class)).contains("\"status\":\"UP\"");
        assertThat(context.containsBean("flyway")).isTrue();
        assertThat(jdbc.queryForObject(
                "select to_regclass('public.flyway_schema_history') is not null", Boolean.class))
                .isTrue();
        var docs = http.getForObject("/v3/api-docs", JsonNode.class);
        assertThat(docs.has("openapi")).isTrue();
        assertThat(docs.at("/components/schemas/SubmitJobRequest/properties/payload/type").asText())
                .isEqualTo("object");
        assertThat(docs.at("/paths/~1api~1v1~1jobs/post/responses/400/content")
                .has("application/problem+json")).isTrue();
    }
}
