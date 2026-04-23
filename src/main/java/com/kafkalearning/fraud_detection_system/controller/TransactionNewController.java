package com.kafkalearning.fraud_detection_system.controller;

import com.kafkalearning.fraud_detection_system.model.Item;
import com.kafkalearning.fraud_detection_system.model.Transaction;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@RestController
@RequiredArgsConstructor
@Slf4j
public class TransactionNewController {

    private final KafkaTemplate<String, Transaction> kafkaTemplate;

    private static final String TOPIC = "transactions";
    private final Random random = new Random();

    @GetMapping("/produceTransactions")
    public String produceTransactions() throws InterruptedException {

        log.info("🚀 Starting to publish random transactions...");

        List<String> users = Arrays.asList("U1", "U2", "U3");
        List<String> locations = Arrays.asList("India", "USA", "UK", "Australia");
        List<String> types = Arrays.asList("debit", "credit");

        for (int i = 0; i < 15; i++) {

            String user = users.get(random.nextInt(users.size()));

            Transaction tx = new Transaction(
                    UUID.randomUUID().toString(),
                    user,
                    1000 + random.nextInt(9000),
                    locations.get(random.nextInt(locations.size())),
                    types.get(random.nextInt(types.size())),
                    List.of(
                            new Item("I-" + random.nextInt(1000), "Product-1", 2000, 1),
                            new Item("I-" + random.nextInt(1000), "Product-2", 3000, 1)
                    )
            );

            kafkaTemplate.send(TOPIC, user, tx);

            log.info("📩 Sent transaction for {}: {}", user, tx);

            TimeUnit.SECONDS.sleep(1);
        }

        log.info("✅ Finished sending transactions!");

        return "Transactions published successfully!";
    }
}