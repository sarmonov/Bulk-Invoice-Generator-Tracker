import uuid
import json
import redis
import pika
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI(title="Bulk Invoice Generator & Tracker")

# Allow Vue.js frontend (served from file:// or localhost) to call this API
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ---------------------------------------------------------------------------
# Redis connection
# WHY Redis: we need a fast, shared key-value store so both the API (reader)
# and the worker (writer) can communicate the current progress in real time.
# The API reads `task_id → progress %` on every poll request from the frontend.
# ---------------------------------------------------------------------------
redis_client = redis.Redis(host="localhost", port=6379, decode_responses=True)

# ---------------------------------------------------------------------------
# RabbitMQ connection helper
# WHY RabbitMQ: the API must respond immediately to the frontend (< 50 ms).
# Heavy invoice generation (100 k items) is offloaded to a separate worker
# process via a queue so the API is never blocked.
# ---------------------------------------------------------------------------
def get_rabbitmq_channel():
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host="localhost", port=5672)
    )
    channel = connection.channel()
    # Declare the queue as durable so it survives RabbitMQ restarts
    channel.queue_declare(queue="invoice_queue", durable=True)
    return connection, channel


# ---------------------------------------------------------------------------
# POST /api/generate
# 1. Creates a unique task_id
# 2. Sets initial progress = 0 in Redis    ← Redis write
# 3. Publishes task message to RabbitMQ    ← RabbitMQ publish
# 4. Returns task_id to the frontend immediately
# ---------------------------------------------------------------------------
@app.post("/api/generate")
def generate_invoices():
    task_id = str(uuid.uuid4())

    # WHY Redis here: set the starting progress so the frontend can poll
    # immediately without waiting for the worker to touch Redis first
    redis_client.set(task_id, 0)

    # WHY RabbitMQ here: we publish the task and return instantly.
    # The worker picks it up asynchronously — the API thread is never blocked.
    payload = json.dumps({"task_id": task_id, "total_invoices": 100})

    connection, channel = get_rabbitmq_channel()
    channel.basic_publish(
        exchange="",
        routing_key="invoice_queue",
        body=payload,
        # Mark message as persistent so it survives a RabbitMQ broker restart
        properties=pika.BasicProperties(delivery_mode=2),
    )
    connection.close()

    return {"task_id": task_id, "status": "processing"}


# ---------------------------------------------------------------------------
# GET /api/progress/{task_id}
# Reads the current progress value from Redis and returns it to the frontend.
# WHY Redis here: Redis O(1) GET is extremely fast — safe to call every 500 ms
# from hundreds of concurrent browser clients without bottlenecking.
# ---------------------------------------------------------------------------
@app.get("/api/progress/{task_id}")
def get_progress(task_id: str):
    value = redis_client.get(task_id)
    if value is None:
        raise HTTPException(status_code=404, detail="Task not found")
    return {"progress": float(value)}
