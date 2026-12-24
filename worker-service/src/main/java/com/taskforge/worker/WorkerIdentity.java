package com.taskforge.worker;

import org.springframework.stereotype.Component;
import org.springframework.beans.factory.annotation.Value;

@Component
public record WorkerIdentity(@Value("${taskforge.worker-id}") String id) {
    public WorkerIdentity {
        if (id.isBlank()) {
            throw new IllegalArgumentException("Worker identity must be nonblank");
        }
    }
}
