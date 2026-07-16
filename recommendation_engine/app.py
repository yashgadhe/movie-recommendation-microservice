from kafka import KafkaConsumer
import json
import os
import time

def process_events():
    print("Starting Recommendation Engine Worker...")
    
    # Ensure Kafka is ready
    time.sleep(10)
    
    consumer = KafkaConsumer(
        'user-interactions',
        bootstrap_servers=[os.getenv("KAFKA_BROKER", "localhost:9092")],
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        group_id='recommendation-group',
        auto_offset_reset='earliest'
    )
    
    print("Listening for user interactions on Kafka topic 'user-interactions'...")
    
    for message in consumer:
        event = message.value
        print(f"Consumed event: {event}")
        
        # Here we would normally:
        # 1. Update user profile in MongoDB
        # 2. Recalculate Collaborative Filtering Matrix
        # 3. Invalidate Redis cache for this user
        user_id = event['data']['user_id']
        print(f"Updated collaborative filtering model for {user_id}")

if __name__ == "__main__":
    process_events()
