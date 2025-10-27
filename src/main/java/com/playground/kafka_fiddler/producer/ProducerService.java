package com.playground.kafka_fiddler.producer;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

@Slf4j
@Service
@RequiredArgsConstructor
public class ProducerService {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final AtomicLong messageCounter = new AtomicLong(0);
    private final AtomicLong totalLatency = new AtomicLong(0);

    public CompletableFuture<SendResult<String, String>> sendMessage(String topic, String key, String message) {
        long startTime = System.currentTimeMillis();

        CompletableFuture<SendResult<String, String>> future =
                kafkaTemplate.send(topic, key, message);

        future.whenComplete((result, ex) -> {
            long latency = System.currentTimeMillis() - startTime;
            totalLatency.addAndGet(latency);
            long count = messageCounter.incrementAndGet();

            if (ex == null) {
                if (count % 1000 == 0) {
                    log.info("Sent {} messages, average latency: {}ms",
                            count, totalLatency.get() / count);
                }
            } else {
                log.error("Failed to send message: {}", ex.getMessage());
            }
        });

        return future;
    }

    public String generateMessage(int size) {
        return "x".repeat(Math.max(0, size));
    }

    public void resetStats() {
        messageCounter.set(0);
        totalLatency.set(0);
    }

    public long getMessageCount() {
        return messageCounter.get();
    }

    public double getAverageLatency() {
        long count = messageCounter.get();
        return count > 0 ? (double) totalLatency.get() / count : 0.0;
    }
}