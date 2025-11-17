package org.example.consumer;

import com.example.avro.Order;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class OrderConsumer {

    private static float total = 0;
    private static int count = 0;

    public static void main(String[] args) {

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");

        // ⭐ IMPORTANT: NEW GROUP ID — ENSURES YOU READ MESSAGES
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "order-consumer-group-v2");

        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.ByteArrayDeserializer.class.getName());

        // Read from beginning because this group is new
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(props);

        // Subscribe to topic
        consumer.subscribe(Collections.singletonList("orders"));

        System.out.println("✅ OrderConsumer started. Listening for messages...");

        while (true) {
            ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(500));

            for (ConsumerRecord<String, byte[]> rec : records) {
                try {
                    // Deserialize Avro bytes
                    ByteBuffer buffer = ByteBuffer.wrap(rec.value());
                    Order order = Order.fromByteBuffer(buffer);

                    // Calculate running average
                    total += order.getPrice();
                    count++;
                    float avg = total / count;

                    System.out.println("✔ Received: " + order +
                            " | Running Avg Price = " + avg);

                } catch (Exception e) {
                    System.out.println("❌ Error decoding message → Sending to DLQ");
                    sendToDLQ(rec.value());
                }
            }
        }
    }

    // Dead Letter Queue logic
    private static void sendToDLQ(byte[] data) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.ByteArraySerializer.class.getName());

        KafkaProducer<String, byte[]> dlqProducer = new KafkaProducer<>(props);
        dlqProducer.send(new ProducerRecord<>("orders_dlq", data));
        dlqProducer.close();
    }
}
