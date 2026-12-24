# TaskForge engineering rules

- Implement only the requested milestone. Stop for explicit approval before proceeding to another.
- PostgreSQL is authoritative. RabbitMQ transports messages. Delivery is at least once. Never claim exactly-once execution.
- Use a transactional outbox for dispatch and atomic database state transitions.
- Reject stale messages by dispatch version and stale worker updates by lease token.
- Run long-lived handlers outside database transactions. Allow predefined handlers only, never arbitrary user code.
- Persist retries in PostgreSQL. Acknowledge messages only after the appropriate durable state changes.
- No Redis, Kubernetes, additional microservices or frontend frameworks.
- Test integrations against real, isolated PostgreSQL and RabbitMQ instances. Never invent test results or performance metrics.
- Update documentation whenever contracts change.
