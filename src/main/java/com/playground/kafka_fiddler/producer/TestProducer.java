package com.playground.kafka_fiddler.producer;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.CommandLineRunner;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class TestProducer implements CommandLineRunner {
    @Override
    public void run(String... args) throws Exception {
        log.info("All ready to get messages published ✅");
    }
}
