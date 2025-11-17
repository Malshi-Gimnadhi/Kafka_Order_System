# Kafka Order Processing System

A simple **Apache Kafka producer–consumer system** built using **Java (IntelliJ), Maven, and Avro**, running on **Docker**.
This project demonstrates:

✔ Producing orders using Kafka
✔ Serializing data using **Avro**
✔ Consuming orders and calculating **running average price**
✔ Sending faulty messages to a **Dead Letter Topic (DLQ)**
✔ Running Kafka/Zookeeper using **Docker Compose**

---

#  Project Architecture

```
Java Producer → Kafka (orders topic) → Java Consumer → DLQ (if errors)
```

Kafka & Zookeeper run inside Docker containers.
Java applications run locally using IntelliJ.

---

##  Technologies Used

* **Java 17**
* **Apache Kafka 7.3.2**
* **Avro 1.11.3**
* **Docker & Docker Compose**
* **Maven**
* **IntelliJ IDEA**

---

# Step-by-Step Setup Guide

## 1️ Install Requirements

Before starting, make sure you have:

* **Java 17**
* **IntelliJ IDEA**
* **Docker Desktop**
* **Maven**

---

# 2️ Start Kafka Using Docker

Run inside the project folder:

```bash
docker compose up -d
```

Check containers:

```bash
docker ps
```

You should see:

* kafkaordersystem-kafka-1
* kafkaordersystem-zookeeper-1

---

#  3️ Generate Avro Classes

Your Avro schema lives in:

```
src/main/avro/Order.avsc
```

Run Maven:

```bash
mvn clean compile
```

This generates the Java class:

```
com.example.avro.Order
```

---

#  4️ Run the Kafka Producer

From IntelliJ:

```
Run → OrderProducer
```

It will output messages like:

```
Sent: {"orderId": "ID-1", "product": "Item2", "price": 345.23}
```

---

# 5️ Run the Kafka Consumer

In IntelliJ:

```
Run → OrderConsumer
```

Expected output:

```
Received: Order(orderId=ID-1, ...) | Running Avg Price = 345.23
Received: Order(orderId=ID-2, ...) | Running Avg Price = 456.78
```

Faulty messages automatically go to **orders_dlq**.

---

#  6️ Reset Consumer Offsets (GUI-Free Method)

Instead of the failing Windows scripts, do it inside Kafka container:

```bash
docker exec -it kafkaordersystem-kafka-1 bash
```

Then:

```bash
kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group order-consumer-group \
  --topic orders \
  --reset-offsets --to-earliest --execute
```

---

# 7️ View Messages Inside Kafka (Optional)

### List topics:

```bash
kafka-topics --bootstrap-server localhost:9092 --list
```

### Read all messages:

```bash
kafka-console-consumer --bootstrap-server localhost:9092 --topic orders --from-beginning
```

# Producer Code Example

```java
Order order = new Order(orderId, product, price);
byte[] data = order.toByteBuffer().array();
producer.send(new ProducerRecord<>("orders", data));
```

---

# Consumer Code Example

```java
ByteBuffer buffer = ByteBuffer.wrap(rec.value());
Order order = Order.fromByteBuffer(buffer);

total += order.getPrice();
count++;
float avg = total / count;
```

---

# DLQ Logic

If any message fails:

```java
producer.send(new ProducerRecord<>("orders_dlq", data));
```

---

# Final Result

After correct setup:

✔ Producer sends messages
✔ Kafka stores messages
✔ Consumer reads and calculates running average
✔ DLQ receives failed messages
✔ Entire system runs from IntelliJ + Docker

---
