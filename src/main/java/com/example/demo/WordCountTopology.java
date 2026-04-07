package com.example.demo;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaStreamsDefaultConfiguration;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.stereotype.Component;

import java.util.Arrays;

@Component
public class WordCountTopology {

    public static final String INPUT_TOPIC  = "word-count-input";
    public static final String OUTPUT_TOPIC = "word-count-output";




    @Autowired
    public KStream<String, String> wordCountStream(StreamsBuilder streamsBuilder) throws Exception {
        KStream<String, String> input = streamsBuilder.stream(INPUT_TOPIC);

        KTable<String, Long> wordCounts = input
                .flatMapValues(value -> Arrays.asList(value.toLowerCase().split("\\s+")))
                .groupBy((key, word) -> word)
                .count(Materialized.as("word-count-store"));

        wordCounts
                .toStream()
                .mapValues(Object::toString)
                .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.String()));

        return input;
    }
}
