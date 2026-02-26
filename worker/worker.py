from kafka import KafkaConsumer
import redis
import json
import time

consumer = KafkaConsumer(
    "build_jobs",
    bootstrap_servers="localhost:9092",
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)

r = redis.Redis(host="localhost", port=6379, decode_responses=True)

print("Worker started...")

for message in consumer:
    job = message.value
    job_id = job["job_id"]

    print(f"Processing job {job_id}")

    r.hset(f"job:{job_id}", "status", "RUNNING")

    # Simulate work
    time.sleep(5)

    r.hset(f"job:{job_id}", "status", "SUCCESS")