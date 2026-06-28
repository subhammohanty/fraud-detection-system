package com.javalearner.api.streams;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.javalearner.api.event.Transaction;
import org.apache.kafka.common.protocol.types.Field;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;


@Configuration
@EnableKafkaStreams
public class FraudDetectionStream {

    Logger log = LoggerFactory.getLogger(FraudDetectionStream.class);

    @Bean
    public KStream<String, String> fraudDetectionSystem(StreamsBuilder builder){
        KStream<String, String> transactionsStream = builder.stream("transactions");

        KStream<String, String> fraudTransactionStream = transactionsStream
                .filter((key, value) -> isSuspicious(value))
                .peek((key, value) -> {
                    log.warn("⚠️ FRAUD ALERT - transactionId={} , value={}", key, value);
                });
        fraudTransactionStream.to("fraud-alerts");

        return transactionsStream;
    }

    private boolean isSuspicious(String value){
        try{
            Transaction transaction = new ObjectMapper().readValue(value, Transaction.class);
            return transaction.amount() > 10000;
        }catch (Exception e){
            return false;
        }
    }
}
