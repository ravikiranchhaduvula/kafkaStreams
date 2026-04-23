package com.kafkalearning.fraud_detection_system.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class Item {

    private String itemId;
    private String name;
    private double price;
    private int quantity;
}