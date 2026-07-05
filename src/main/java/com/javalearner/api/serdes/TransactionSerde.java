package com.javalearner.api.serdes;

import com.javalearner.api.event.Transaction;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;

public class TransactionSerde extends Serdes.WrapperSerde<Transaction> {

    public TransactionSerde() {
        super(new TransactionSerializer(), new TransactionDeserializer());
    }
}
