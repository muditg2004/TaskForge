package com.taskforge.management;

import com.taskforge.core.JobStatus;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.net.URI;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/jobs")
class JobController {
    private final JobService service;

    JobController(JobService service) {
        this.service = service;
    }

    @PostMapping
    @Operation(summary = "Persist a pending job", description = "Optional nonblank Idempotency-Key up to 128 characters.")
    @ApiResponse(responseCode = "201", description = "Created with Location", useReturnTypeSchema = true)
    @ApiResponse(responseCode = "200", description = "Equivalent replay", useReturnTypeSchema = true)
    @ApiResponse(responseCode = "400", description = "Invalid submission")
    @ApiResponse(responseCode = "409", description = "Key already used with different input")
    ResponseEntity<JobResponse> submit(@RequestBody SubmitJobRequest body,
                                       @RequestHeader(value = "Idempotency-Key", required = false) String key) {
        var outcome = service.submit(body, key);
        if (!outcome.created()) return ResponseEntity.ok(outcome.job());
        return ResponseEntity.created(URI.create("/api/v1/jobs/" + outcome.job().id())).body(outcome.job());
    }

    @PostMapping("/{id}/cancel")
    @Operation(summary = "Cancel a waiting job", description = "Idempotent for CANCELLED. Running jobs are never interrupted.")
    @ApiResponse(responseCode = "200", description = "Cancelled job", useReturnTypeSchema = true)
    @ApiResponse(responseCode = "404", description = "Job not found")
    @ApiResponse(responseCode = "409", description = "Already running or completed")
    JobResponse cancel(@PathVariable UUID id) {
        return service.cancel(id);
    }

    @GetMapping("/{id}")
    @Operation(summary = "Retrieve a job by UUID")
    @ApiResponse(responseCode = "404", description = "Job not found")
    @ApiResponse(responseCode = "200", useReturnTypeSchema = true)
    JobResponse get(@PathVariable UUID id) {
        return service.get(id);
    }

    @GetMapping
    @Operation(summary = "List newest jobs first", description = "Zero-based page (default 0), size 1..100 (default 20).")
    JobPage list(@RequestParam(required = false) String status,
                 @RequestParam(required = false) String page,
                 @RequestParam(required = false) String size) {
        JobStatus filter;
        int index;
        int limit;
        try {
            filter = status == null ? null : JobStatus.valueOf(status);
            index = page == null ? 0 : Integer.parseInt(page);
            limit = size == null ? 20 : Integer.parseInt(size);
        } catch (IllegalArgumentException ex) {
            throw new InvalidRequest("Invalid job status or pagination parameter.");
        }
        return service.list(filter, index, limit);
    }

    @GetMapping("/{id}/attempts")
    @Operation(summary = "List execution attempts in ascending attempt number order")
    @ApiResponse(responseCode = "404", description = "Job not found")
    @ApiResponse(responseCode = "200", useReturnTypeSchema = true)
    List<AttemptResponse> attempts(@PathVariable UUID id) {
        return service.attempts(id);
    }
}
