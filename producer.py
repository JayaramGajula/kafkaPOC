from fastapi import FastAPI
from pydantic import BaseModel
from kafka import KafkaProducer
import json
import logging
from consumer2_websocker import app as websocket_app, start_kafka_listener
# Enable Logs
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
log = logging.getLogger(__name__)

app = FastAPI()
# app.include_router(websocket_app)

# Ensure Kafka listener for WebSocket consumer starts with API
start_kafka_listener()

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

class Location(BaseModel):
    deliveryBoyId: str
    lat: float
    long: float
    timestamp: float | None = None
print("helooo")
app.include_router(websocket_app)
print("hiiii")
@app.post("/location/update")
async def send_location(location: Location):
    message = location.dict()
    key = location.deliveryBoyId

    # Send message to Kafka
    future = producer.send(
        topic="location_updates",
        key=key,
        value=message
    )

    # Get partition & offset
    result = future.get(timeout=5)

    # LOG EVERYTHING HERE
    log.info(f"🔑 Key Used: {key}")
    log.info(f"📦 Value Sent: {message}")
    log.info(f"🧩 Topic: {result.topic}")
    log.info(f"📍 Partition: {result.partition}")
    log.info(f"📌 Offset: {result.offset}")

    return {
        "message": "Location event sent to Kafka",
        "event": message,
        "partition": result.partition,
        "offset": result.offset
    }
