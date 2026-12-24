package com.taskforge.management.dispatch;

import org.springframework.amqp.core.*;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
@EnableConfigurationProperties({SchedulerSettings.class, OutboxSettings.class})
class DispatchConfiguration {
    static final String EXCHANGE = "taskforge.jobs.exchange";
    static final String QUEUE = com.taskforge.core.JobExecutionRequested.QUEUE;
    static final String ROUTE = "job.execute";
    static final String DLX = "taskforge.jobs.dlx";
    static final String DLQ = "taskforge.jobs.dlq";
    static final String REJECTED = "job.rejected";

    @Bean
    Declarables jobTopology() {
        var main = new DirectExchange(EXCHANGE, true, false);
        var dead = new DirectExchange(DLX, true, false);
        var queue = QueueBuilder.durable(QUEUE).withArgument("x-queue-type", "classic")
                .deadLetterExchange(DLX).deadLetterRoutingKey(REJECTED).build();
        var rejected = QueueBuilder.durable(DLQ).withArgument("x-queue-type", "classic").build();
        return new Declarables(main, dead, queue, rejected,
                BindingBuilder.bind(queue).to(main).with(ROUTE),
                BindingBuilder.bind(rejected).to(dead).with(REJECTED));
    }
}
