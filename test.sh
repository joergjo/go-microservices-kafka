#!/bin/bash

# Produce a message to the "order-received" topic
cat testdata/order.received.txt | docker exec -i broker /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic order-received --property "parse.key=true" --property "key.separator=:"
# Consume a message from the "order-received" topic
docker exec broker /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic order-received --from-beginning --max-messages 1

# Procuce a message to the "order-confirmed" topic
cat testdata/order.confirmed.txt | docker exec -i broker /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic order-confirmed --property "parse.key=true" --property "key.separator=:"
# Consume a message from the "order-confirmed" topic
docker exec broker /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic order-confirmed --from-beginning --max-messages 1

# Produce a message to the "order-shipped" topic
cat testdata/order.ready_for_shipping.txt | docker exec -i broker /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic order-ready --property "parse.key=true" --property "key.separator=:"
# Consume a message from the "order-shipped" topic
docker exec broker /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic order-ready --from-beginning --max-messages 1

# Produce a message to the notification topic
cat testdata/notification.pending.txt | docker exec -i broker /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic notification --property "parse.key=true" --property "key.separator=:"
# Consume a message from the notification topic
docker exec broker /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic notification --from-beginning --max-messages 1

# Produce a message to the error topic
cat testdata/error.processing_message.txt | docker exec -i broker /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic error --property "parse.key=true" --property "key.separator=:"
# Consume a message from the error topic
docker exec broker /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic error --from-beginning --max-messages 1
