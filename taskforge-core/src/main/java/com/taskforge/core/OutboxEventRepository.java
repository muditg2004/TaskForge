package com.taskforge.core;

import org.springframework.data.repository.Repository;

import java.util.Optional;
import java.util.UUID;

public interface OutboxEventRepository extends Repository<OutboxEvent, UUID> {
    Optional<OutboxEvent> findById(UUID id);

}
