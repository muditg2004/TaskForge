package com.taskforge.worker;

import com.taskforge.core.JobType;
import org.springframework.stereotype.Component;

import java.util.EnumMap;
import java.util.List;

@Component
class HandlerRegistry {
    private final EnumMap<JobType, JobHandler> handlers = new EnumMap<>(JobType.class);

    HandlerRegistry(List<JobHandler> registered) {
        for (var handler : registered) {
            if (handlers.put(handler.type(), handler) != null) {
                throw new IllegalStateException("Duplicate handler for " + handler.type());
            }
        }
        if (handlers.size() != JobType.values().length) {
            throw new IllegalStateException("Missing job handler");
        }
    }

    JobHandler get(JobType type) {
        return handlers.get(type);
    }
}
