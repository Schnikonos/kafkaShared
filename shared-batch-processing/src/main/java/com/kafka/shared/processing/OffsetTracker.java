package com.kafka.shared.processing;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.support.Acknowledgment;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages offset commits for a partition to prevent duplicate message processing.
 *
 * <p>
 * <strong>HOW IT WORKS:</strong>
 * </p>
 *
 * <p>
 * When processing messages in parallel (1, 2, 3, 4) within a batch:
 * - Message 1: ✓ success → mark as processed
 * - Message 4: ✓ success → mark as processed
 * - Message 2: ✗ failed → mark as failed
 * - Message 3: ✗ failed → mark as failed
 *
 * Instead of committing offset 4 immediately (which would skip 2,3), this tracker:
 * - Finds highest CONSECUTIVE successful offset: only offset 1 (gap at 2)
 * - Commits only up to offset 1
 * - On restart: offsets 2, 3, 4 are reprocessed
 * - With idempotent processing, duplicate 4 is detected and skipped
 * </p>
 *
 * <p>
 * <strong>LIMITATIONS:</strong>
 * - Single instance only (in-memory state)
 * - Lost on restart (can't recover which offsets succeeded)
 * - For cross-instance durability: Need persistent offset state store
 * </p>
 *
 * <p>
 * <strong>REQUIRED: Idempotent Processing</strong>
 * Without idempotency, message 4 will be duplicated on every restart.
 * All processor functions must be marked @Idempotent if using parallel batch processing.
 * </p>
 */
@Slf4j
public class OffsetTracker {

    private final String partitionKey;
    private long lastCommittedOffset = -1;
    private final Map<Long, OffsetStatus> offsetStatuses = new ConcurrentHashMap<>();

    public enum OffsetStatus {
        PENDING,       // Not yet processed
        IN_PROGRESS,   // Currently being processed
        SUCCEEDED,     // Successfully processed
        FAILED         // Failed, will be retried
    }

    public OffsetTracker(int partition) {
        this.partitionKey = "partition-" + partition;
    }

    /**
     * Mark an offset as in progress
     */
    public void markInProgress(long offset) {
        offsetStatuses.put(offset, OffsetStatus.IN_PROGRESS);
        log.debug("[{}] Offset {} marked IN_PROGRESS", partitionKey, offset);
    }

    /**
     * Mark an offset as successfully processed
     */
    public void markSucceeded(long offset) {
        offsetStatuses.put(offset, OffsetStatus.SUCCEEDED);
        log.debug("[{}] Offset {} marked SUCCEEDED", partitionKey, offset);
    }

    /**
     * Mark an offset as failed (will be retried)
     */
    public void markFailed(long offset) {
        offsetStatuses.put(offset, OffsetStatus.FAILED);
        log.debug("[{}] Offset {} marked FAILED", partitionKey, offset);
    }

    /**
     * Get highest CONSECUTIVE successfully-processed offset
     * Example: Offsets 1(✓), 2(✗), 3(✗), 4(✓) → returns 1
     *
     * @return Highest consecutive offset that can be committed, or -1 if none
     */
    public long getHighestCommittableOffset() {
        long current = lastCommittedOffset + 1;

        while (offsetStatuses.containsKey(current)) {
            if (offsetStatuses.get(current) == OffsetStatus.SUCCEEDED) {
                current++;
            } else {
                // Hit a gap (failed or pending) - stop here
                break;
            }
        }

        long result = current - 1;
        if (result > lastCommittedOffset) {
            log.debug("[{}] Highest committable offset: {} (from {})", partitionKey, result, lastCommittedOffset + 1);
        }
        return result;
    }

    /**
     * Commit offset if there's progress and acknowledgment available
     * Only commits consecutive successful offsets
     */
    public void commitIfReady(Acknowledgment acknowledgment) {
        long highestCommittable = getHighestCommittableOffset();

        if (highestCommittable > lastCommittedOffset) {
            if (acknowledgment != null) {
                try {
                    acknowledgment.acknowledge();
                    lastCommittedOffset = highestCommittable;
                    log.info("[{}] Committed offset: {}", partitionKey, highestCommittable);

                    // Clean up old entries to prevent memory leak
                    cleanupOldOffsets();
                } catch (Exception e) {
                    log.error("[{}] Failed to commit offset {}", partitionKey, highestCommittable, e);
                }
            }
        }
    }

    /**
     * Clean up offsets that are well before the last committed offset
     * Prevents unbounded memory growth
     */
    private void cleanupOldOffsets() {
        // Keep a window of 1000 offsets for tracking
        if (offsetStatuses.size() > 1000) {
            long cutoff = lastCommittedOffset - 100;
            offsetStatuses.entrySet().removeIf(e -> e.getKey() < cutoff);
            log.debug("[{}] Cleaned up old offset entries, size now: {}", partitionKey, offsetStatuses.size());
        }
    }

    /**
     * Reset tracker (for testing or partition reassignment)
     */
    public void reset() {
        offsetStatuses.clear();
        lastCommittedOffset = -1;
        log.info("[{}] Offset tracker reset", partitionKey);
    }

    /**
     * Get summary of current state
     */
    public String getSummary() {
        long succeeded = offsetStatuses.values().stream()
                .filter(s -> s == OffsetStatus.SUCCEEDED).count();
        long failed = offsetStatuses.values().stream()
                .filter(s -> s == OffsetStatus.FAILED).count();
        long pending = offsetStatuses.values().stream()
                .filter(s -> s == OffsetStatus.PENDING).count();

        return String.format(
                "[%s] lastCommitted=%d, tracked=%d, succeeded=%d, failed=%d, pending=%d",
                partitionKey, lastCommittedOffset, offsetStatuses.size(), succeeded, failed, pending
        );
    }
}





