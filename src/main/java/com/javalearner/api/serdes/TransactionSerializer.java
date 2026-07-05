package com.javalearner.api.serdes;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.javalearner.api.event.Transaction;
import org.apache.commons.lang3.SerializationException;
import org.apache.kafka.common.serialization.Serializer;

public class TransactionSerializer implements Serializer<Transaction> {

    private final ObjectMapper mapper = new ObjectMapper();

    @Override
    public byte[] serialize(String s, Transaction transaction) {
        try{
            return mapper.writeValueAsBytes(transaction);
        }catch (Exception e){
            throw new SerializationException("Error serializing transaction", e);
        }
    }
}
