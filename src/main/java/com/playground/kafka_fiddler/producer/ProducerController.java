package com.playground.kafka_fiddler.producer;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.support.SendResult;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
@RestController
@RequestMapping("/api/producer")
@RequiredArgsConstructor
public class ProducerController {

    private final ProducerService producerService;

    @PostMapping("/single")
    public ResponseEntity<Map<String, Object>> sendSingleMessage(
            @RequestParam String topic,
            @RequestParam(defaultValue = "1000") int messageSize) {

        String message = producerService.generateMessage(messageSize);
        String key = String.valueOf(System.currentTimeMillis());

        long startTime = System.currentTimeMillis();
        CompletableFuture<SendResult<String, String>> future =
                producerService.sendMessage(topic, key, message);

        Map<String, Object> response = new HashMap<>();

        future.whenComplete((result, ex) -> {
            long latency = System.currentTimeMillis() - startTime;
            response.put("status", ex == null ? "success" : "error");
            response.put("topic", topic);
            response.put("partition", result != null ? result.getRecordMetadata().partition() : -1);
            response.put("offset", result != null ? result.getRecordMetadata().offset() : -1);
            response.put("latencyMs", latency);
            response.put("messageSize", messageSize);
            if (ex != null) {
                response.put("error", ex.getMessage());
            }
        }).join();

        return ResponseEntity.ok(response);
    }

    @PostMapping("/bulk")
    public ResponseEntity<Map<String, Object>> sendBulkMessages(
            @RequestParam String topic,
            @RequestParam int messageCount,
            @RequestParam(defaultValue = "1000") int messageSize,
            @RequestParam(defaultValue = "1") int threads) {

        producerService.resetStats();
        long startTime = System.currentTimeMillis();
        AtomicInteger completed = new AtomicInteger(0);

        int messagesPerThread = messageCount / threads;

        for (int t = 0; t < threads; t++) {
            final int threadId = t;
            new Thread(() -> {
                for (int i = 0; i < messagesPerThread; i++) {
                    String message = producerService.generateMessage(messageSize);
                    String key = threadId + "-" + i + "-" + System.currentTimeMillis();

                    producerService.sendMessage(topic, key, message);

                    // Small delay to prevent overwhelming the system
                    try {
                        Thread.sleep(1);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
                completed.incrementAndGet();
            }).start();
        }

        // Wait for completion (simplified - in production use CountDownLatch)
        while (completed.get() < threads) {
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }

        long totalTime = System.currentTimeMillis() - startTime;

        Map<String, Object> response = new HashMap<>();
        response.put("status", "completed");
        response.put("topic", topic);
        response.put("messagesSent", producerService.getMessageCount());
        response.put("totalTimeMs", totalTime);
        response.put("throughputMsgPerSec", (producerService.getMessageCount() / (totalTime / 1000.0)));
        response.put("averageLatencyMs", producerService.getAverageLatency());
        response.put("threads", threads);
        response.put("messageSize", messageSize);

        return ResponseEntity.ok(response);
    }

    @GetMapping("/stats")
    public ResponseEntity<Map<String, Object>> getProducerStats() {
        Map<String, Object> stats = new HashMap<>();
        stats.put("totalMessages", producerService.getMessageCount());
        stats.put("averageLatencyMs", producerService.getAverageLatency());
        return ResponseEntity.ok(stats);
    }

    @PostMapping("/reset")
    public ResponseEntity<Map<String, Object>> resetStats() {
        producerService.resetStats();
        Map<String, Object> response = new HashMap<>();
        response.put("status", "stats_reset");
        return ResponseEntity.ok(response);
    }
}
