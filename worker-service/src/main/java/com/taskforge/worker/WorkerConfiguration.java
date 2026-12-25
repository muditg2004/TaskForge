package com.taskforge.worker;

import com.taskforge.core.JobExecutionRequested;
import org.springframework.amqp.core.AcknowledgeMode;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties({WorkerSettings.class, RetryPolicy.class})
class WorkerConfiguration {
    @Bean
    SimpleMessageListenerContainer executionListener(ConnectionFactory connectionFactory,
                                                     WorkerSettings settings, ExecutionConsumer consumer) {
        var listener = new SimpleMessageListenerContainer(connectionFactory);
        listener.setQueueNames(JobExecutionRequested.QUEUE);
        listener.setAcknowledgeMode(AcknowledgeMode.MANUAL);
        listener.setConcurrentConsumers(settings.concurrency());
        listener.setMaxConcurrentConsumers(settings.concurrency());
        listener.setPrefetchCount(settings.prefetch());
        listener.setAutoStartup(settings.enabled());
        listener.setMissingQueuesFatal(false);
        listener.setShutdownTimeout(settings.leaseMs());
        listener.setMessageListener(consumer);
        return listener;
    }
}
