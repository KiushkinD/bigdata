import json
import time
import random
from datetime import datetime, timezone
from kafka import KafkaProducer

TOPIC_NAME = "iot-events"
KAFKA_BROKER = "127.0.0.1:9092"


def serializer(value):
    return json.dumps(value).encode("utf-8")


producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=serializer,
)

print(f"Публикуем в топик {TOPIC_NAME} раз в секунду. Ctrl+C — остановить.")
try:
    while True:
        message = {
            "device_type_id": random.randint(1, 5),
            "temperature": round(random.uniform(15.0, 35.0), 2),
            "humidity": round(random.uniform(30.0, 80.0), 2),
            "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3],
        }
        producer.send(TOPIC_NAME, value=message)
        print("Sent:", message)
        time.sleep(1)
except KeyboardInterrupt:
    producer.flush()
    producer.close()
    print("\nОстановлено.")
