package com.taskforge.management.dispatch;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "taskforge.recovery.enabled", havingValue = "true")
class RecoveryPolling {
    private static final Logger log = LoggerFactory.getLogger(RecoveryPolling.class);
    private final LeaseRecovery recovery;

    RecoveryPolling(LeaseRecovery recovery) {
        this.recovery = recovery;
    }

    @Scheduled(fixedDelayString = "${taskforge.recovery.interval-ms}")
    void poll() {
        try {
            for (var result : recovery.recover()) {
                var claim = result.claim();
                log.atWarn().addKeyValue("jobId", claim.jobId()).addKeyValue("workerId", claim.workerId())
                        .addKeyValue("attemptNumber", claim.number()).addKeyValue("dispatchVersion", claim.version())
                        .addKeyValue("leaseExpiry", claim.expiry()).addKeyValue("attemptStatus", "ABANDONED")
                        .addKeyValue("status", result.status()).addKeyValue("nextRunAt", result.deadline())
                        .log(result.deadline() == null ? "Expired lease recovered, attempt budget exhausted"
                                : "Expired lease recovered, retry scheduled");
            }
        } catch (RuntimeException ex) {
            log.atError().addKeyValue("failure", ex.getClass().getSimpleName()).log("Lease recovery scan failed");
        }
    }
}
