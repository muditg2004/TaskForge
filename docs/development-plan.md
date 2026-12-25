# Development plan

1. **Project foundation** (approved). Build, configuration, health, container orchestration and startup checks.
2. **Persistence and REST APIs** (approved). V1 schema, validated idempotent submissions, job retrieval, filtering, pagination and empty history.
3. **Scheduler and transactional outbox** (approved). Dispatch due jobs atomically, publish with confirms and mandatory returns, retry failures and reclaim expired publisher claims.
4. **Worker execution engine** (approved). Consume verified dispatches, atomically record claims and attempts, execute predefined handlers concurrently and persist fenced outcomes with manual acknowledgements.
5. **Retries and execution idempotency** (approved). Classify execution failures, persist capped backoff and attempt history, redispatch due jobs and fence duplicate or obsolete deliveries.
6. **Leases, recovery and cancellation** (approved). Renew live claims, recover abandoned attempts and cancel waiting jobs without interrupting handlers.
7. **Integration and failure testing** (current). Exercise races, crashes and redelivery across processes.
8. **Documentation and final verification**. Validate operational procedures and publish measured results.

Milestone 8 requires further approval.
