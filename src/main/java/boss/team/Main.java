package boss.team;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;


import java.util.List;
import java.util.Properties;

public class Main {
    static List<String> bannedWords = List.of("HACK","SPAM","XXX");
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "text-cleaner-app-v2");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());

        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, String> source = builder.stream(
                "text-input", Consumed.with(Serdes.String(), Serdes.String())
        );

        source.split().branch(
                (key, value) -> {
                    if (value == null || value.isBlank()) return false;
                    for (String bannedWord : bannedWords){
                        if (value.contains(bannedWord)) return false;
                    }
                    return value.length() <=100;
                },Branched.withConsumer(valid->valid.mapValues(s -> s.trim().replaceAll("\\s+"," ").toUpperCase()).to("text-clean"))
        ).defaultBranch(
                Branched.withConsumer(invalid->invalid.to("text-dead-letter"))
        );

//        KStream<String,String> filteredTextList = source.filter((key, value) -> {
//            for (String bannedWord : bannedWords){
//                if (value.contains(bannedWord)) return false;
//            }
//            return !value.matches("\\s+") && value.length() <=100;
//        });
//
//        KStream<String,String> cleanedText = filteredTextList .mapValues(s -> s.trim().replaceAll("\\s+"," ").toUpperCase());
//
//        cleanedText.to("text-clean");
        // Print incoming messages
        source.foreach((key, value) -> System.out.println("key=" + key + ", value=" + value));

        // Build and start the stream
        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        streams.start();

        // Add shutdown hook for clean exit
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));

        // Keep the application running
        try {
            Thread.sleep(Long.MAX_VALUE);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

    }
}