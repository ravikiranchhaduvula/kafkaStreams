package com.kafkalearning.fraud_detection_system.streams;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafkalearning.fraud_detection_system.model.Transaction;
import com.kafkalearning.fraud_detection_system.serdes.TransactionDeserializer;
import com.kafkalearning.fraud_detection_system.serdes.TransactionSerde;
import com.kafkalearning.fraud_detection_system.serdes.TransactionSerializer;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.support.serializer.JsonSerde;

@Configuration
@EnableKafkaStreams
@Slf4j
public class FraudDetectionStream {
 //Create Bean
 //-> Read the topic
 //-> process filter
 //-> Write to destination
 @Bean
 public KStream<String,Transaction> fraudDetectStream(StreamsBuilder builder) {
 /* //Step-1 Read Message from the input topic
    KStream<String,String> transactionsStream = builder.stream("transactions");
  //Step-2 Filter out transactions to detect fraud transactions
    KStream<String,String> fraudTransactionsStream = transactionsStream.filter((key, value) -> isSuspicious(value))
            .peek((key,value) -> {
                log.warn("Fraud Alert - transactionId={}, value={}", key, value);
            });
    //Write detected fraudulent transactions to an output topic
    fraudTransactionsStream.to("fraud-alerts");*/

    //var transactionSerde = new JsonSerde<>(Transaction.class);
    KStream<String, Transaction> transactionsStream =
            builder.stream("transactions", Consumed.with(Serdes.String(), new TransactionSerde(new TransactionSerializer(), new TransactionDeserializer())));
     /*transactionsStream.filter((key,txn) -> txn.getAmount() > 25000)
             .peek((key,txn) -> log.warn("Fraud Alert - transaction={}",txn));
             //.to("fraud-alerts", Produced.with(Serdes.String(), new TransactionSerde(new TransactionSerializer(), new TransactionDeserializer())));
     transactionsStream.filterNot((key,txn) -> txn.getAmount() < 10000)
             .peek((key,txn) -> log.warn("Fraud Not Alert - transaction={}",txn));
     transactionsStream.map((key,txn) -> KeyValue.pair(txn.getTransactionId(), "Amount Spent:" + txn.getAmount()))
             .peek((key,txn) -> log.warn("Key{} - value={}",key, txn));*/
     transactionsStream.mapValues(Transaction::getTransactionId)
             .peek((key,txn) -> log.warn("Keys{} - values={}",key, txn));;
    return transactionsStream;

 }

 /*private boolean isSuspicious(String value) {
     try {
         Transaction transaction = new ObjectMapper().readValue(value, Transaction.class);
         return transaction.getAmount() > 10000; // Simple Fraud Rule
     } catch(Exception e) {
         return false;
     }
 }*/
}
