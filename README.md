# Bulk Invoice Generator & Tracker

A full-stack mini-project demonstrating real-time task processing with:

- **FastAPI** — REST API backend
- **Vue.js 3** — Reactive frontend (no build step)
- **RabbitMQ** — Async task queue
- **Redis** — Real-time progress storage

## Architecture

```
[Vue.js UI] → POST /api/generate → [FastAPI] → [RabbitMQ queue]
                                                      ↓
[Vue.js UI] ← GET /api/progress  ← [Redis]  ← [Worker (pika)]
```

## Quick Start

```bash
# 1. Start Redis + RabbitMQ
docker-compose up -d

# 2. Install dependencies
pip install -r requirements.txt

# 3. Start FastAPI server
uvicorn main:app --reload --port 8000

# 4. Start worker (new terminal)
python worker.py

# 5. Open frontend/index.html in browser
```

## Project Structure

```
├── main.py              # FastAPI backend
├── worker.py            # RabbitMQ consumer
├── docker-compose.yml   # Redis + RabbitMQ
├── requirements.txt
└── frontend/
    └── index.html       # Vue.js UI
```
