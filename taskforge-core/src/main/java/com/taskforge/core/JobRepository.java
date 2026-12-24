package com.taskforge.core;

import org.springframework.data.repository.Repository;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;

import java.util.Optional;
import java.util.UUID;

public interface JobRepository extends Repository<Job, UUID> {
    Optional<Job> findById(UUID id);
    boolean existsById(UUID id);
    Optional<Job> findByIdempotencyKey(String key);
    Page<Job> findAll(Pageable pageable);
    Page<Job> findByStatus(JobStatus status, Pageable pageable);
}
