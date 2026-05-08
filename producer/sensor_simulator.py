import json
import time
import random
from kafka import KafkaProducer
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

junctions = ['J1', 'J2', 'J3', 'J4']

def generate_data():
    while True:
        for j in junctions:
            # Normal traffic
            avg_speed = random.randint(20, 60)
            
            # Mimic critical traffic occasionally (10% chance)
            if random.random() < 0.1:
                avg_speed = random.randint(0, 9)
                
            data = {
                "sensor_id": j,
                "timestamp": datetime.now().isoformat(),
                "vehicle_count": random.randint(5, 50),
                "avg_speed": avg_speed
            }
            producer.send('traffic-data', value=data)
            print(f"Sent: {data}")
        time.sleep(1) # Broadcast every second

if __name__ == "__main__":
    generate_data()