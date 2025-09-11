#!/bin/bash

# Start Kafka container with Docker Compose
docker compose up -d

# Sleep for 5 seconds to allow Kafka to start
sleep 5

# Create "OrderReceived" topic with a 3 day retention
docker exec broker /opt/kafka/bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --topic OrderReceived --config retention.ms=259200000

# Verify topic creation
docker exec broker /opt/kafka/bin/kafka-topics.sh --describe --bootstrap-server localhost:9092 --topic OrderReceived

# Create "OrderConfirmed" topic with a 3 day retention
docker exec broker /opt/kafka/bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --topic OrderConfirmed --config retention.ms=259200000

# Verify topic creation
docker exec broker /opt/kafka/bin/kafka-topics.sh --describe --bootstrap-server localhost:9092 --topic OrderConfirmed

# Create DeadLetterQueue topic with a 3 day retention
docker exec broker /opt/kafka/bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --topic OrderReady --config retention.ms=259200000

# Verify topic creation
docker exec broker /opt/kafka/bin/kafka-topics.sh --describe --bootstrap-server localhost:9092 --topic OrderReady

# Create a notification topic with a 3 day retention
docker exec broker /opt/kafka/bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --topic Notification --config retention.ms=259200000

# Verify topic creation
docker exec broker /opt/kafka/bin/kafka-topics.sh --describe --bootstrap-server localhost:9092 --topic Notification

# Create an DeadLetterQueue topic with a 3 day retention
docker exec broker /opt/kafka/bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --topic DeadLetterQueue --config retention.ms=259200000

# Verify topic creation
docker exec broker /opt/kafka/bin/kafka-topics.sh --describe --bootstrap-server localhost:9092 --topic DeadLetterQueue
