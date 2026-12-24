package com.taskforge.management.dispatch;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
class OutboxRelay {
    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);
    private final OutboxStore store;
    private final EventPublisher publisher;
    private final OutboxSettings settings;

    OutboxRelay(OutboxStore store, EventPublisher publisher, OutboxSettings settings) {
        this.store = store;
        this.publisher = publisher;
        this.settings = settings;
    }

    void drain() {
        for (int i = 0; i < settings.maxEvents() && !Thread.currentThread().isInterrupted(); i++) {
            var candidate = store.claim();
            if (candidate.isEmpty()) return;
            var claim = candidate.get();
            var outcome = publisher.publish(claim);
            // A failed database write must propagate. Never reset an uncertain completion.
            boolean confirmed = outcome == EventPublisher.Outcome.CONFIRMED;
            boolean owned = confirmed ? store.complete(claim) : store.retry(claim, outcome.name());
            var entry = confirmed && owned ? log.atInfo() : log.atWarn();
            entry.addKeyValue("jobId", claim.jobId()).addKeyValue("eventId", claim.eventId())
                    .addKeyValue("dispatchVersion", claim.dispatchVersion())
                    .addKeyValue("publishAttempt", claim.attempt()).addKeyValue("outcome", outcome)
                    .addKeyValue("stale", !owned).log("Outbox publication");
        }
    }
}
