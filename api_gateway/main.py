from fastapi import FastAPI, BackgroundTasks
from pydantic import BaseModel
import redis
import json
from kafka import KafkaProducer
import os

app = FastAPI(title="Movie Recommendation API Gateway")

# Initialize Redis Cache
redis_client = redis.Redis(
    host=os.getenv("REDIS_HOST", "localhost"), 
    port=6379, 
    decode_responses=True
)

# Initialize Kafka Producer
producer = KafkaProducer(
    bootstrap_servers=[os.getenv("KAFKA_BROKER", "localhost:9092")],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

class Event(BaseModel):
    user_id: str
    movie_id: str

@app.post("/events/watch")
async def log_watch_event(event: Event):
    # Asynchronously send event to Kafka topic to avoid blocking API
    producer.send('user-interactions', {'type': 'watch', 'data': event.dict()})
    return {"status": "Event logged for processing"}

@app.get("/recommendations/{user_id}")
async def get_recommendations(user_id: str):
    # 1. Check Redis Cache first (Multi-tier caching strategy)
    cached_recs = redis_client.get(f"recs:{user_id}")
    if cached_recs:
        return {"source": "cache", "recommendations": json.loads(cached_recs)}
    
    # 2. If cache miss, theoretically fetch from MongoDB/Engine
    # (Mock response for MVP)
    recommendations = ["movie_1", "movie_2", "movie_3"]
    
    # 3. Store in cache for future requests
    redis_client.setex(f"recs:{user_id}", 3600, json.dumps(recommendations))
    
    return {"source": "database", "recommendations": recommendations}
