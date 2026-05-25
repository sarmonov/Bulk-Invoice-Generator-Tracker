import json
import time
import redis
import pika

# ---------------------------------------------------------------------------
# Redis connection
# WHY Redis: the worker is the WRITER of progress data.
# After processing each invoice it updates the key so the FastAPI server
# (the reader) can return fresh data to the polling frontend.
# ---------------------------------------------------------------------------
redis_client = redis.Redis(host="localhost", port=6379, decode_responses=True)

# ---------------------------------------------------------------------------
# RabbitMQ connection
# WHY RabbitMQ: the worker runs as a completely separate process (even a
# separate machine/container). RabbitMQ decouples the API from the heavy
# work — the worker consumes messages at its own pace without blocking the API.
# ---------------------------------------------------------------------------
connection = pika.BlockingConnection(
    pika.ConnectionParameters(host="localhost", port=5672)
)
channel = connection.channel()

# Declare the same durable queue — safe to declare multiple times
channel.queue_declare(queue="invoice_queue", durable=True)

# Process only one message at a time (fair dispatch)
# WHY: prevents one slow worker from being overwhelmed while others sit idle
channel.basic_qos(prefetch_count=1)


def process_invoice_task(ch, method, properties, body):
    """
    Callback invoked by pika whenever a new message arrives on invoice_queue.
    """
    task = json.loads(body)
    task_id = task["task_id"]
    total_invoices = task["total_invoices"]

    print(f"[Worker] Received task {task_id} — generating {total_invoices} invoices")

    # -----------------------------------------------------------------------
    # Main processing loop
    # Simulates generating one invoice per iteration with a 100 ms delay.
    # After each invoice we update Redis so the frontend progress bar moves
    # smoothly — without Redis this real-time feedback would be impossible.
    # -----------------------------------------------------------------------
    for current in range(1, total_invoices + 1):
        # Simulate CPU / I/O work for one invoice
        time.sleep(0.1)

        # Calculate percentage complete
        percentage = round((current / total_invoices) * 100, 2)

        # WHY Redis write here: the API is polling this key every 500 ms.
        # Writing after every invoice gives sub-second granularity updates.
        redis_client.set(task_id, percentage)

        print(f"[Worker] Task {task_id}: {current}/{total_invoices} — {percentage}%")

    print(f"[Worker] Task {task_id} complete!")

    # -----------------------------------------------------------------------
    # Acknowledge the RabbitMQ message ONLY after 100% completion.
    # WHY: if the worker crashes mid-loop, RabbitMQ will re-queue the message
    # so another worker can restart the task — no lost jobs.
    # -----------------------------------------------------------------------
    ch.basic_ack(delivery_tag=method.delivery_tag)


# Register the callback and start consuming
channel.basic_consume(queue="invoice_queue", on_message_callback=process_invoice_task)

print("[Worker] Waiting for tasks on invoice_queue. Press CTRL+C to stop.")
channel.start_consuming()
