package com.playground.kafka_fiddler.consumer;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.stereotype.Service;

import java.util.concurrent.atomic.AtomicLong;

@Slf4j
@Service
public class ConsumerService {

    private final AtomicLong messageCounter = new AtomicLong(0);
    private final AtomicLong totalProcessingTime = new AtomicLong(0);
    private final AtomicLong lastBatchSize = new AtomicLong(0);
    private final AtomicLong lastBatchTime = new AtomicLong(0);
    private final AtomicLong totalReceived = new AtomicLong(0);
    private final ThreadPoolTaskExecutor processExecutor;

    public ConsumerService(ThreadPoolTaskExecutor processExecutor) {
        this.processExecutor = processExecutor;
    }

    @KafkaListener(id = "DotRecordListener", groupId = "playground.tpx", topics = "tpx", containerFactory = "manualAckContainerFactory")
    public void receiveData(ConsumerRecord<String, String> record, Acknowledgment ack) {
        log.info("[{}] Received record {}", record.partition(), record.key());
totalReceived.addAndGet(1);
        try {
            processExecutor.execute(() -> {
                try {
                    log.info("[{}] Starting process for {}", record.partition(), record.key());
                    // Simulate Camunda process start (slow operation)
                    processMessage(record, ack);
                    Thread.sleep(200); // 200 ms per process
//                    ack.acknowledge();
                    log.info("[{}] Process started OK for {}", record.partition(), record.key());
                } catch (Exception e) {
                    log.error("Error processing {}", record.key(), e);
                }
            });
        } catch (Exception ex) {
            log.error("Queue full, could not submit record {}", record.key(), ex);
        }
    }

    private void processMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        long startTime = System.currentTimeMillis();

        try {
            // Simulate message processing - adjust this for different processing times
            Thread.sleep(5); // 5ms processing time

            long count = messageCounter.incrementAndGet();
            long processingTime = System.currentTimeMillis() - startTime;
            totalProcessingTime.addAndGet(processingTime);

            if (count % 1000 == 0) {
                log.info("Consumed {} messages, average processing time: {}ms, " +
                                "last batch: {} messages in {}ms",
                        count, totalProcessingTime.get() / count,
                        lastBatchSize.get(), lastBatchTime.get());

                lastBatchSize.set(0);
                lastBatchTime.set(0);
            }

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("Message processing interrupted");
        } finally {
            ack.acknowledge(); // Manual acknowledgment
        }
    }

    public long getMessageReceivedCount() {
        return totalReceived.get();
    }

    public long getMessageCount() {
        return messageCounter.get();
    }

    public double getAverageProcessingTime() {
        long count = messageCounter.get();
        return count > 0 ? (double) totalProcessingTime.get() / count : 0.0;
    }

    public void resetStats() {
        messageCounter.set(0);
        totalProcessingTime.set(0);
        totalReceived.set(0);
    }
}