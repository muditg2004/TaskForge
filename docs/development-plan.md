# Development plan

1. **Project foundation** (approved). Build, configuration, health, container orchestration and startup checks.
2. **Persistence and REST APIs** (current). V1 schema, validated idempotent submissions, job retrieval, filtering, pagination and empty history. Jobs remain PENDING.
3. **Scheduler and transactional outbox**. Select due jobs and publish durable dispatch records.
4. **Worker execution engine**. Claim work atomically and invoke predefined handlers.
5. **Retries and execution idempotency**. Persist backoff and handle duplicate delivery.
6. **Leases, recovery and cancellation**. Fence stale workers and reclaim interrupted work.
7. **Integration and failure testing**. Exercise races, crashes and redelivery across processes.
8. **Documentation and final verification**. Validate operational procedures and publish measured results.

Milestones 3 through 8 require further approval.
