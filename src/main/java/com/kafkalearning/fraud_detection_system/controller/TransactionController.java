package com.kafkalearning.fraud_detection_system.controller;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafkalearning.fraud_detection_system.model.Transaction;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.io.InputStream;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Random;

@RestController
@RequestMapping("/api/transactions")
public class TransactionController {
    //private final KafkaTemplate<String, String> kafkaTemplate;
    private final KafkaTemplate<String, Transaction> kafkaTemplate;

    private final ObjectMapper mapper = new ObjectMapper();

    public TransactionController(KafkaTemplate<String, Transaction> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @PostMapping
    public String sendTransaction() throws Exception {
        for(int i=0;i<50;i++) {
            String transactionId ="txn-" + System.currentTimeMillis() + "-" + i;
            double amount = 8000 + new Random().nextDouble() * (11000 - 8000);
            Transaction transaction = /*new Transaction(
                    transactionId,
                    amount,
                    LocalDateTime.now().toString());*/
                    null;
            //String txnJson = mapper.writeValueAsString(transaction);
            // kafkaTemplate.send("transactions",transactionId,txnJson);
            kafkaTemplate.send("transactions",transactionId,transaction);
        }
       return "Transaction Sent to Kafka!";
    }

    @PostMapping("/publish")
    public String publishTransaction() {

        List<Transaction> transactions = readTransactionsFromResource();

        for (Transaction txn : transactions) {
            kafkaTemplate.send("transactions", txn.getTransactionId(), txn);
        }

        return "✅ Published " + transactions.size() + " transactions to Kafka!";
    }

    private List<Transaction> readTransactionsFromResource() {
        try (InputStream is = getClass().getResourceAsStream("/transactions.json")) {

            if (is == null) {
                throw new RuntimeException("transactions.json not found in classpath");
            }

            return mapper.readValue(is, new TypeReference<List<Transaction>>() {});

        } catch (Exception e) {
            throw new RuntimeException("Failed to parse transactions.json", e);
        }
    }
}
