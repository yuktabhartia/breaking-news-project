# Breaking News Notification Service

A real-time backend service that processes news notifications and identifies breaking news using ML classification.

---

## Architecture

```
┌─────────────────────────────────────────────────────┐
│  Your Mac (full RAM access)                         │
│  ┌─────────────────────┐                            │
│  │ Model Service       │  ← ML model runs here      │
│  │ localhost:8000      │                            │
│  └──────────┬──────────┘                            │
│             │ HTTP calls                            │
│  ┌──────────▼──────────────────────────────────┐    │
│  │ Docker                                      │    │
│  │  CSV → Producer → Kafka → Consumer → Redis  │    │
│  │                              ↓              │    │
│  │                           REST API (:8080)  │    │
│  └─────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────┘
```

## Main Files
### Producer Service
Reads one week of news data from the CSV file and streams each headline as a message to Kafka at a configurable rate (default: 100 messages/sec). Simulates a real-time news notification stream.
### Consumer Service
Consumes messages from Kafka, sends each headline to the Model Service for classification, and stores breaking news items in Redis with a 1-hour TTL. Tracks processing metrics and handles retries.
### Model Service
Loads a HuggingFace zero-shot classification model and exposes a REST API endpoint. Receives headlines from the Consumer, classifies them as "breaking news" or "regular news", and returns the result with a confidence score.RetryClaude can make mistakes. Please double-check responses.
### api/main.py
A FastAPI service that exposes real-time breaking news data stored in Redis.  
Provides endpoints for fetching, searching, and inspecting active breaking news events.  
Includes health checks, stats, and pagination for efficient API consumption.

## How to Run

### Prerequisites
- Python 3.9+
- Docker Desktop installed and running
- ~3GB disk space for ML model

### Step 1: Start Model Service (Terminal 1)

```bash
cd breaking-news-service

#create and activate virtual environment
python3 -m venv venv

source venv/bin/activate

# Install dependencies (first time only)
pip install fastapi uvicorn transformers torch

# Run model service
python model_service.py
```

Wait for: `Model loaded successfully!`

Keep this terminal running.

---

### Step 2: Start Docker Services (Terminal 2)

```bash
cd breaking-news-service

# Clean up any previous runs
docker-compose down -v --remove-orphans

# Start services
docker-compose up --build
```

Wait for:
- `consumer | Model service is ready!`
- `consumer | Processed: 10 | Breaking: X | Active: Y`

---

### Step 3: Query Breaking News

```bash
curl http://localhost:8080/breaking-news
```

---

### Step 4: Stop Everything

```bash
# Terminal 2: Stop Docker
docker-compose down -v

# Terminal 1: Stop model service
Ctrl+C
```

---

## API Endpoints

| Endpoint | Description |
|----------|-------------|
| `GET /breaking-news` | Get all active breaking news |
| `GET /breaking-news?limit=10` | Get limited results |
| `GET /stats` | Service statistics |
| `GET /health` | Health check |

### Example Response

```json
{
  "count": 25,
  "total_active": 150,
  "items": [
    {
      "id": "42305_a1b2c3d4",
      "title": "Bomb threats made against Trump cabinet nominees",
      "confidence": "0.72",
      "classified_at": "2024-12-04T10:15:30",
      ...
    }
  ]
}
```

---

## Assumptions

### What is "Breaking News"?

The system uses a **HuggingFace zero-shot classification model** (`typeform/distilbert-base-uncased-mnli`) to determine if news is breaking. The model classifies each headline into "breaking news" or "regular news" categories.

News is classified as breaking if confidence > 80%.

### What is "Currently Active"?

Breaking news stays active for **1 hour** (configurable). After that, it automatically expires from Redis.

### Data Scope

Processes **one week** of the most recent news from the dataset.

---

## Design Decisions

### Why Separate Model Service?

Running the ML model as a separate service outside Docker provides better scalability and separation of concerns:

Independent scaling: The model service can be scaled separately from the streaming infrastructure (e.g., deploy multiple model instances behind a load balancer)
Resource isolation: Model inference is CPU/memory intensive and shouldn't compete with Kafka/Redis for resources
Flexible deployment: The model service can be deployed on GPU-enabled machines while keeping the streaming services on cheaper compute
Easier upgrades: Update or swap the ML model without redeploying the entire pipeline (helps in A/B testing of models during production)

### Why Kafka?

1. **Decoupling**: Producer and consumer scale independently
2. **Buffering**: Handles traffic spikes by queuing messages
3. **Consumer groups**: Multiple consumers can share load

### Why Redis?

1. **TTL**: Automatic expiry of old breaking news
2. **Fast reads**: Sub-millisecond API response times
3. **Sorted sets**: Efficient time-ordered queries

### Why Zero-Shot Classification?

- No training data needed
- Understands context and semantics
- Returns confidence scores for threshold tuning

### Alternative Approaches 
#### Considered

- Simple keyword search classification logic 
- Calling external LLM APIs like OpenAI/Gemini and other huggingFace models (facebook/BART) (using zero-shot classification to determine if a title is "breaking news")

#### With More Time, I Would Explore:

- Fine-tuned BERT/DistilBERT: Train a binary classifier on labeled breaking news data for higher accuracy and faster inference than zero-shot   models
- Ensemble approach: Combine keyword matching (fast, high precision) with ML classification (better recall) - use keywords as first pass, ML for ambiguous cases
---

## Configuration

### Docker Services (docker-compose.yml)

| Variable | Default | Description |
|----------|---------|-------------|
| `NEWS_RATE_PER_SECOND` | 100 | Producer message rate |
| `BREAKING_NEWS_TTL_SECONDS` | 3600 | How long news stays active |
| `MODEL_SERVICE_URL` | http://host.docker.internal:8000 | Model service endpoint |

### Model Service (for future changes if model needs to be changed/ confidence score needs to be updated)

Edit `model_service.py` to change:
- Model (line with `model=`)
- Confidence threshold (line with `confidence > 0.8`)

---

## Project Structure

```
breaking-news-service/
├── docker-compose.yml       # Docker orchestration
├── model_service.py         # ML model (runs on Mac)
├── data.csv                 # News dataset
├── producer/
│   └── main.py              # Streams CSV to Kafka
├── consumer/
│   └── main.py              # Classifies and stores in Redis
└── api/
    └── main.py              # REST API endpoints
```

---

## Scalability Features

### Horizontal Scaling

```bash
# Scale consumers
docker-compose up --scale consumer=3
```

### Why This Scales

1. **Kafka consumer groups**: Load automatically distributed
2. **Stateless services**: Easy to replicate
3. **Redis for hot data**: Fast reads at any scale

---

## Future Improvements

1. **GPU support**: Run model on GPU for 10x faster inference
2. **Batch inference**: Process multiple headlines per API call
3. **Model caching**: Cache classifications for duplicate headlines
4. **WebSocket/SSE**: Push updates instead of polling
5. **Monitoring**: Prometheus metrics and Grafana dashboards

---

## Troubleshooting

### Model service won't start

```bash
# Check if port 8000 is in use
lsof -i :8000

# Install dependencies
pip install fastapi uvicorn transformers torch
```

### Consumer can't reach model service

Make sure model service shows `Model loaded successfully!` before starting Docker.

### No breaking news appearing

```bash
# Check consumer logs
docker-compose logs consumer

# Check Redis directly
docker exec -it redis redis-cli ZCARD breaking_news
```

### Out of disk space

```bash
# Clear Docker data
docker system prune -a --volumes

# Clear pip cache
pip cache purge
```

### Reset everything

```bash
docker-compose down -v --remove-orphans
docker-compose up --build
```
