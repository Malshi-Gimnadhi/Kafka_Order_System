package org.example.producer;

import com.example.avro.Order;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.errors.TimeoutException;

import java.io.IOException;
import java.util.Properties;
import java.util.Random;

public class OrderProducer {

    public static void main(String[] args) throws IOException {

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.ByteArraySerializer.class.getName());

        KafkaProducer<CharSequence, byte[]> producer = new KafkaProducer<>(props);

        Random random = new Random();

        for (int i = 1; i <= 20; i++) {

            Order order = new Order(
                    "ID-" + i,
                    "Item" + random.nextInt(5),
                    random.nextFloat(1000)
            );

            byte[] avroBytes = order.toByteBuffer().array();

            ProducerRecord<CharSequence, byte[]> record =
                    new ProducerRecord<>("orders", order.getOrderId(), avroBytes);

            try {
                producer.send(record);
                System.out.println("Sent: " + order);
            } catch (TimeoutException e) {
                System.out.println("Temporary failure — sending to retry topic");
                producer.send(new ProducerRecord<>("orders_retry", avroBytes));
            }
        }

        producer.close();
    }
}
