package com.kafka.shared.reinjection.actuator;

import com.kafka.shared.reinjection.engine.EventReplayEngine;
import com.kafka.shared.reinjection.engine.ReplayJobStatus;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.actuate.endpoint.web.annotation.RestControllerEndpoint;
import org.springframework.stereotype.Component;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;

import java.util.HashMap;
import java.util.Map;

/**
 * Actuator endpoint for triggering event replays
 * Endpoint: /actuator/kafka/replay
 */
@Slf4j
@Component
@RestControllerEndpoint(id = "kafka-replay")
public class KafkaReplayActuatorEndpoint {

    private final EventReplayEngine replayEngine;

    public KafkaReplayActuatorEndpoint(EventReplayEngine replayEngine) {
        this.replayEngine = replayEngine;
    }

    /**
     * Trigger replay from DLQ to original topic
     * POST /actuator/kafka/replay
     * ?dlqTopic=topic.dlq&originalTopic=topic&batchSize=100
     */
    @PostMapping
    public Map<String, Object> triggerReplay(
            @RequestParam String dlqTopic,
            @RequestParam String originalTopic,
            @RequestParam(defaultValue = "100") int batchSize) {

        log.info("Triggering replay: dlqTopic={}, originalTopic={}, batchSize={}",
                dlqTopic, originalTopic, batchSize);

        ReplayJobStatus jobStatus = replayEngine.replayFromDLQ(dlqTopic, originalTopic, batchSize);

        Map<String, Object> response = new HashMap<>();
        response.put("jobId", jobStatus.getJobId());
        response.put("sourceTopic", jobStatus.getSourceTopic());
        response.put("targetTopic", jobStatus.getTargetTopic());
        response.put("status", jobStatus.getStatus());
        response.put("startTime", jobStatus.getStartTime());

        return response;
    }

    /**
     * Get replay job status
     * GET /actuator/kafka/replay?jobId=xyz
     */
    @GetMapping
    public Map<String, Object> getReplayStatus(@RequestParam String jobId) {
        log.info("Fetching replay status: jobId={}", jobId);

        ReplayJobStatus jobStatus = replayEngine.getReplayJobStatus(jobId);

        Map<String, Object> response = new HashMap<>();
        response.put("jobId", jobStatus.getJobId());
        response.put("status", jobStatus.getStatus());
        response.put("sourceTopic", jobStatus.getSourceTopic());
        response.put("targetTopic", jobStatus.getTargetTopic());
        response.put("totalEvents", jobStatus.getTotalEvents());
        response.put("replayedEvents", jobStatus.getReplayedEvents());
        response.put("failedEvents", jobStatus.getFailedEvents());
        response.put("startTime", jobStatus.getStartTime());
        response.put("endTime", jobStatus.getEndTime());
        if (jobStatus.getErrorMessage() != null) {
            response.put("errorMessage", jobStatus.getErrorMessage());
        }

        return response;
    }
}

