package com.taskforge.core;

import org.springframework.data.repository.Repository;

import java.util.Optional;
import java.util.UUID;
import java.util.List;

public interface JobExecutionAttemptRepository extends Repository<JobExecutionAttempt, UUID> {
    Optional<JobExecutionAttempt> findById(UUID id);
    List<JobExecutionAttempt> findByJobIdOrderByAttemptNumberAsc(UUID jobId);
}
