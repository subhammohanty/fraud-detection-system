package com.javalearner.api.streams;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.javalearner.api.event.Transaction;
import com.javalearner.api.serdes.TransactionSerde;
import org.apache.kafka.common.protocol.types.Field;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.support.serializer.JsonSerde;


@Configuration
@EnableKafkaStreams
public class FraudDetectionStream {

    Logger log = LoggerFactory.getLogger(FraudDetectionStream.class);

    @Bean
    public KStream<String, Transaction> fraudDetectionSystem(StreamsBuilder builder){
//        KStream<String, String> transactionsStream = builder.stream("transactions");

//        var transactionSerde = new JsonSerde<>(Transaction.class);

        KStream<String, Transaction> stream = builder.stream("transactions", Consumed.with(Serdes.String(), new TransactionSerde()));

        stream
                .filter((key, tx) -> tx.amount() > 10000)
                .peek((key, tx) -> log.warn("⚠️ FRAUD ALERT for {}", tx))
                        .to("fraud-alerts", Produced.with(Serdes.String(), new TransactionSerde()));


//        KStream<String, String> fraudTransactionStream = transactionsStream
//                .filter((key, value) -> isSuspicious(value))
//                .peek((key, value) -> {
//                    log.warn("⚠️ FRAUD ALERT - transactionId={} , value={}", key, value);
//                });
//        fraudTransactionStream.to("fraud-alerts");
//
//        return transactionsStream;

        return stream;
    }

//    private boolean isSuspicious(String value){
//        try{
//            Transaction transaction = new ObjectMapper().readValue(value, Transaction.class);
//            return transaction.amount() > 10000;
//        }catch (Exception e){
//            return false;
//        }
//    }
}
