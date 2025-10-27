package com.playground.kafka_fiddler.consumer;

import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/consumer")
public class ConsumerController {
    private final ConsumerService consumerService;

    public ConsumerController (ConsumerService consumerService) {

        this.consumerService = consumerService;
    }

    @GetMapping("/stats")
    public ResponseEntity<Map<String, Object>> getConsumerStats() {
        Map<String, Object> stats = new HashMap<>();
        stats.put("totalMessagesReceived", consumerService.getMessageReceivedCount());
        stats.put("totalMessagesConsumed", consumerService.getMessageCount());
        stats.put("averageProcessingTimeMs", consumerService.getAverageProcessingTime());
        return ResponseEntity.ok(stats);
    }

    @PostMapping("/reset")
    public ResponseEntity<Map<String, Object>> resetStats() {
        consumerService.resetStats();
        Map<String, Object> response = new HashMap<>();
        response.put("status", "consumer_stats_reset");
        return ResponseEntity.ok(response);
    }
}