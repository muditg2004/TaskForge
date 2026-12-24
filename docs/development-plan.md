# Development plan

1. **Project foundation** (approved). Build, configuration, health, container orchestration and startup checks.
2. **Persistence and REST APIs** (approved). V1 schema, validated idempotent submissions, job retrieval, filtering, pagination and empty history.
3. **Scheduler and transactional outbox** (approved). Dispatch due jobs atomically, publish with confirms and mandatory returns, retry failures and reclaim expired publisher claims.
4. **Worker execution engine** (current). Consume verified dispatches, atomically record claims and attempts, execute predefined handlers concurrently and persist fenced terminal outcomes with manual acknowledgements.
5. **Retries and execution idempotency**. Persist backoff and handle duplicate delivery.
6. **Leases, recovery and cancellation**. Fence stale workers and reclaim interrupted work.
7. **Integration and failure testing**. Exercise races, crashes and redelivery across processes.
8. **Documentation and final verification**. Validate operational procedures and publish measured results.

Milestones 5 through 8 require further approval.
