#!/bin/bash

# Start Kafka container with Docker Compose
docker compose up -d

# Sleep for 5 seconds to allow Kafka to start
sleep 5

# Create "order-received" topic
docker exec broker /opt/kafka/bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --topic order-received

# Verify topic creation
docker exec broker /opt/kafka/bin/kafka-topics.sh --describe --bootstrap-server localhost:9092 --topic order-received

# Update order-received topic configuration and set retention to 3 days
docker exec broker /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092 --entity-type topics --entity-name order-received --alter --add-config retention.ms=259200000

# Create "order-confirmed" topic with a 3 day retention
docker exec broker /opt/kafka/bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --topic order-confirmed --config retention.ms=259200000

# Verify topic creation
docker exec broker /opt/kafka/bin/kafka-topics.sh --describe --bootstrap-server localhost:9092 --topic order-confirmed

# Create order-ready topic with a 3 day retention
docker exec broker /opt/kafka/bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --topic order-ready --config retention.ms=259200000

# Verify topic creation
docker exec broker /opt/kafka/bin/kafka-topics.sh --describe --bootstrap-server localhost:9092 --topic order-ready

# Create a notification topic with a 3 day retention
docker exec broker /opt/kafka/bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --topic notification --config retention.ms=259200000

# Verify topic creation
docker exec broker /opt/kafka/bin/kafka-topics.sh --describe --bootstrap-server localhost:9092 --topic notification

# Create an error topic with a 3 day retention
docker exec broker /opt/kafka/bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --topic error --config retention.ms=259200000

# Verify topic creation
docker exec broker /opt/kafka/bin/kafka-topics.sh --describe --bootstrap-server localhost:9092 --topic error
