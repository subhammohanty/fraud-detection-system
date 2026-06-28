package com.javalearner.api.event;

public record Transaction(
        String transactionId,
        String userId,
        double amount,
        String timestamp
) {
}
