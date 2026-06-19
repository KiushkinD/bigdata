from kafka import KafkaConsumer
import json

TOPIC_NAME = "iot-aggregates"
KAFKA_BROKER = "127.0.0.1:9092"

consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers=[KAFKA_BROKER],
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda x: json.loads(x.decode("utf-8")),
)

print(f"Слушаем топик: {TOPIC_NAME}")
for message in consumer:
    print(message.value)
