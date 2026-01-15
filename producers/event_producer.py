from kafka import KafkaProducer
from faker import Faker
import json
import time
import random

fake = Faker()

producer = KafkaProducer(bootstrap_servers=['localhost:9092'], value_serializer=lambda v: json.dumps(v).encode('utf-8'))

EVENT_TYPES = ['page_view', 'click', 'add_to_cart', 'purchase']


def generate_event():
    return {
        'user_id': random.randint(1, 100),
        'event_type': random.choice(EVENT_TYPES),
        'product_id': random.randint(1, 500),
        'price': round(random.uniform(10, 500), 2),
        'timestamp': fake.iso8601()
    }

print("Starting producer... Press CTRL+C to exit")
try:
    while True:
        event = generate_event()
        producer.send('user-events', event)
        print(f"Sent: {event}")
        time.sleep(1)

except KeyboardInterrupt:
    print("Shutting down producer...")
finally:
    producer.close()