from fastapi import FastAPI
from pydantic import BaseModel
from kafka import KafkaProducer
import redis
import json
import uuid

app = FastAPI()

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

r = redis.Redis(host="localhost", port=6379, decode_responses=True)

class JobRequest(BaseModel):
    repo_url: str
    commit_hash: str
    build_command: str
    test_command: str

@app.post("/submit")
def submit_job(job: JobRequest):
    job_id = str(uuid.uuid4())

    job_data = {
        "job_id": job_id,
        **job.dict()
    }

    # Store job status in Redis
    r.hset(f"job:{job_id}", mapping={
        "status": "QUEUED"
    })

    # Send to Kafka
    producer.send("build_jobs", job_data)

    return {"job_id": job_id}

@app.get("/status/{job_id}")
def get_status(job_id: str):
    status = r.hget(f"job:{job_id}", "status")
    return {"status": status}