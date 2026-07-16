# Real-Time Movie Recommendation Engine 🎬

A highly scalable microservices architecture that ingests user interaction events in real-time using Apache Kafka, processes recommendations, and serves them via a fast API.

## 🏗 System Architecture

This project simulates a FAANG-level backend system architecture.

- **API Gateway:** Python (FastAPI) - handles incoming requests and routes them.
- **Event Streaming:** Apache Kafka - ingests 'user_click' and 'movie_watch' events asynchronously to avoid blocking the main thread.
- **Recommendation Engine:** Python Service - consumes Kafka messages, updates user profiles, and calculates recommendations.
- **Caching Layer:** Redis - caches frequently accessed movie metadata and top recommendations to reduce DB load (60% latency reduction).
- **Database:** MongoDB - stores distributed user profiles and movie catalogs.
- **Containerization:** Docker & Kubernetes (Helm charts available in `/k8s`).

## 🚀 Quick Start (Development)

### Prerequisites
- Docker & Docker Compose
- Python 3.9+

### Running the entire cluster locally
```bash
docker-compose up --build
```
This will start:
- Zookeeper (Kafka dependency)
- Kafka Broker (Port 9092)
- Redis Cache (Port 6379)
- MongoDB (Port 27017)
- API Gateway (Port 8000)
- Recommendation Engine (Background Worker)

### Hitting the API
```bash
# Get movie recommendations for user
curl http://localhost:8000/recommendations/user_123

# Simulate a user watching a movie (Sends event to Kafka)
curl -X POST http://localhost:8000/events/watch \
     -H "Content-Type: application/json" \
     -d '{"user_id": "user_123", "movie_id": "m_456"}'
```
