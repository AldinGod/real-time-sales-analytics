import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "sales_events"

# Useri i proizvodi koje ćemo koristiti u eventima
users = [1, 2, 3, 4, 5]
products = [101, 102, 103, 104, 105]

# Konfiguracija producer-a
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

def generate_event():
    user_id = random.choice(users)
    product_id = random.choice(products)
    amount = round(random.uniform(5.0, 100.0), 2)

    return {
        "order_id": f"ORD-{int(time.time() * 1000)}",
        "user_id": user_id,
        "product_id": product_id,
        "amount": amount,
        "event_time": datetime.utcnow().isoformat()
    }

def main():
    print(f"🚀 Sending fake sales events to Kafka topic: {TOPIC}")
    while True:
        event = generate_event()
        producer.send(TOPIC, event)
        print("Sent:", event)
        time.sleep(1)  # 1 event u sekundi

if __name__ == "__main__":
    main()
