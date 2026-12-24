package com.taskforge.worker;

import java.util.Map;
import java.util.UUID;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.env.EnvironmentPostProcessor;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;

// Logging resolves properties before application beans are created.
public class WorkerIdentityDefaults implements EnvironmentPostProcessor {
    private static final String PROCESS_ID = UUID.randomUUID().toString();

    @Override
    public void postProcessEnvironment(ConfigurableEnvironment environment, SpringApplication application) {
        environment.getPropertySources().addLast(new MapPropertySource("workerDefaults",
                Map.of("taskforge.generated-id", PROCESS_ID)));
    }
}
