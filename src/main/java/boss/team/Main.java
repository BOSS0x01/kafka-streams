package boss.team;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;

import java.util.Properties;

public class Main {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "text-cleaner-app-v2");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
//        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.AT_LEAST_ONCE);

        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, String> source = builder.stream(
                "text-input", Consumed.with(Serdes.String(), Serdes.String())
        );

        KStream<String,String> cleanedText = source.mapValues(s -> s.trim().replaceAll("\\s+"," ").toUpperCase());


        // Print incoming messages
        cleanedText.foreach((key, value) -> System.out.println("key=" + key + ", value=" + value));

//        replacedSpaces.to("text-input");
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