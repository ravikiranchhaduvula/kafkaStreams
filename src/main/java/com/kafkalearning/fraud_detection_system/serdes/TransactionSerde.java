package com.kafkalearning.fraud_detection_system.serdes;

import com.kafkalearning.fraud_detection_system.model.Transaction;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;

public class TransactionSerde extends Serdes.WrapperSerde<Transaction> {

    public TransactionSerde(Serializer<Transaction> serializer, Deserializer<Transaction> deserializer) {
        super(serializer, deserializer);
    }
}
