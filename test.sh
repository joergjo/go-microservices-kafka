#!/bin/bash

# Send a valid order to the Order service (invalid orders will be rejected)
http :9000/order < testdata/order_test.json

# Send a valid order to the OrderReceived topic twice to test duplicate detection
# We cannot use the Order service since it will create a new order ID every time
cat testdata/order_test_dup.txt | docker exec -i broker /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic OrderReceived --property "parse.key=true" --property "key.separator=:"
cat testdata/order_test_dup.txt | docker exec -i broker /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic OrderReceived --property "parse.key=true" --property "key.separator=:"

# Directly drop an invalid order to the OrderReceived topic so we can test the error handling
cat testdata/order_test_invalid.txt | docker exec -i broker /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic OrderReceived --property "parse.key=true" --property "key.separator=:"
