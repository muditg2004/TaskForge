package com.taskforge.management.dispatch;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
class DispatchPolling {
    private static final Logger log = LoggerFactory.getLogger(DispatchPolling.class);
    private final SchedulerSettings scheduler;
    private final OutboxSettings outbox;
    private final JobDispatcher dispatcher;
    private final OutboxRelay relay;

    DispatchPolling(SchedulerSettings scheduler, OutboxSettings outbox, JobDispatcher dispatcher, OutboxRelay relay) {
        this.scheduler = scheduler;
        this.outbox = outbox;
        this.dispatcher = dispatcher;
        this.relay = relay;
    }

    @Scheduled(fixedDelayString = "${taskforge.scheduler.interval-ms}")
    void schedule() {
        if (!scheduler.enabled()) return;
        try {
            var events = dispatcher.dispatch();
            if (!events.isEmpty()) {
                log.atInfo().addKeyValue("processed", events.size()).log("Committed job dispatches");
            }
        } catch (RuntimeException ex) {
            log.atError().addKeyValue("failure", ex.getClass().getSimpleName()).log("Dispatch poll failed");
        }
    }

    @Scheduled(fixedDelayString = "${taskforge.outbox.interval-ms}")
    void publish() {
        if (!outbox.enabled()) return;
        try {
            relay.drain();
        } catch (RuntimeException ex) {
            log.atError().addKeyValue("failure", ex.getClass().getSimpleName()).log("Outbox poll failed");
        }
    }
}
