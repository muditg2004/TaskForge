package com.taskforge.worker;

import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.spi.LoggingEventBuilder;
import org.springframework.stereotype.Component;

import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

@Component
class Heartbeats {
    private static final Logger log = LoggerFactory.getLogger(Heartbeats.class);
    private final ScheduledThreadPoolExecutor pool;
    private final ExecutionStore store;
    private final WorkerIdentity worker;
    private final int interval;

    Heartbeats(ExecutionStore store, WorkerIdentity worker, WorkerSettings settings) {
        this.store = store;
        this.worker = worker;
        interval = settings.heartbeatMs();
        pool = new ScheduledThreadPoolExecutor(Math.min(4, settings.concurrency()),
                Thread.ofPlatform().daemon().name("lease-heartbeat-", 0).factory());
        pool.setRemoveOnCancelPolicy(true);
        pool.setContinueExistingPeriodicTasksAfterShutdownPolicy(false);
    }

    Watch start(ExecutionStore.Claim claim) {
        return new Watch(claim);
    }

    @PreDestroy
    void shutdown() {
        pool.shutdown();
    }

    final class Watch implements AutoCloseable {
        private final ExecutionStore.Claim claim;
        private final ScheduledFuture<?> task;
        private boolean lost;
        private boolean stopped;

        private Watch(ExecutionStore.Claim claim) {
            this.claim = claim;
            synchronized (this) {
                task = pool.scheduleWithFixedDelay(this::tick, interval, interval, TimeUnit.MILLISECONDS);
            }
        }

        // Serialize cleanup with any in-flight renewal. Never interrupt a listener thread.
        synchronized void tick() {
            if (stopped) return;
            try {
                var expiry = store.renew(claim);
                if (expiry.isEmpty()) {
                    lost = true;
                    close();
                    fields(log.atWarn()).log("Lease renewal rejected");
                } else {
                    fields(log.atDebug()).addKeyValue("leaseExpiry", expiry.get()).log("Lease renewed");
                }
            } catch (RuntimeException ex) {
                // An unavailable database is not evidence of ownership. Every later write
                // checks expiry under the lock, including the next periodic renewal.
                fields(log.atWarn()).addKeyValue("failure", ex.getClass().getSimpleName())
                        .log("Lease renewal uncertain");
            }
        }

        synchronized boolean lost() {
            return lost;
        }

        @Override
        public synchronized void close() {
            stopped = true;
            task.cancel(false);
        }

        private LoggingEventBuilder fields(LoggingEventBuilder entry) {
            return entry.addKeyValue("jobId", claim.event().jobId()).addKeyValue("workerId", worker.id())
                    .addKeyValue("attemptNumber", claim.number())
                    .addKeyValue("dispatchVersion", claim.event().dispatchVersion());
        }
    }
}
