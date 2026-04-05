package com.kafka.shared.reinjection.engine;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Status of a replay job
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ReplayJobStatus {
    private String jobId;
    private String sourceTopic;
    private String targetTopic;
    private String status; // STARTED, IN_PROGRESS, COMPLETED, FAILED
    private long startTime;
    private long endTime;
    private long totalEvents;
    private long replayedEvents;
    private long failedEvents;
    private String errorMessage;
}

