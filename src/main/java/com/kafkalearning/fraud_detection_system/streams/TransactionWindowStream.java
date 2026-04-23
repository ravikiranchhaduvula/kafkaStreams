package com.kafkalearning.fraud_detection_system.streams;

import com.kafkalearning.fraud_detection_system.model.Transaction;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.StreamsBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;

import java.time.Duration;

@Configuration
@EnableKafkaStreams
@Slf4j
public class TransactionWindowStream {

    @Bean
    public KStream<String, Transaction> windowedTransactionStream(StreamsBuilder builder) {

        KStream<String, Transaction> stream = builder.stream(
                "transactions",
                Consumed.with(Serdes.String(),
                        new org.springframework.kafka.support.serializer.JsonSerde<>(Transaction.class))
        );

        stream
                .peek((key, txn) -> log.info("Received txn: {}", txn))

                // Group by transactionId (since no userId in your POJO)
                .groupBy((key, txn) -> txn.getUserId(),
                        Grouped.with(Serdes.String(),
                                new org.springframework.kafka.support.serializer.JsonSerde<>(Transaction.class)))

                // 10-second window
                .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(10)))

                // Count transactions
                .count(Materialized.as("user-txn-count-window-store"))

                // Convert back to stream
                .toStream()

                // Log output
                .peek((windowedKey, count) -> {
                    String user = windowedKey.key();

                    log.info("User={} | Count={} | Window=[{} - {}]",
                            user,
                            count,
                            windowedKey.window().startTime(),
                            windowedKey.window().endTime());

                    if (count > 3) {
                        log.warn("🚨 FRAUD ALERT: User={} made {} transactions within 10 seconds",
                                user,
                                count);
                    }
                }).to("user-txn-counts",
                        Produced.with(
                                WindowedSerdes.timeWindowedSerdeFrom(String.class),
                                Serdes.Long()
                        )
                );

        return stream;
    }
}