package com.taskforge.worker;

import org.junit.jupiter.api.Test;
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
