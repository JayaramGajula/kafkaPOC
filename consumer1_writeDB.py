from kafka import KafkaConsumer
from pymongo import MongoClient
import json
import logging
import time

# -----------------------------------------------------
# LOGGING SETUP
# -----------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
log = logging.getLogger("DBWriter")

# -----------------------------------------------------
# MONGODB SETUP
# -----------------------------------------------------
mongo = MongoClient("mongodb://localhost:27017")
db = mongo["delivery_app"]
locations = db["delivery_locations"]

# -----------------------------------------------------
# KAFKA CONSUMER SETUP
# -----------------------------------------------------
consumer = KafkaConsumer(
    "location_updates",
    bootstrap_servers=["localhost:9092"],
    auto_offset_reset="latest",   # read only new messages
    enable_auto_commit=True,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    key_deserializer=lambda k: k.decode("utf-8") if k else None,
)

log.info("🚀 DB Writer Consumer started. Waiting for location events...")


# -----------------------------------------------------
# CONTINUOUS POLLING LOOP (NEVER STOPS)
# -----------------------------------------------------
while True:

    # poll every 1 second
    records = consumer.poll(timeout_ms=1000)

    if not records:
        log.info("⏳ Waiting for new location messages...")
        continue

    # Loop through partitions & messages
    for partition, messages in records.items():
        for message in messages:

            try:
                data = message.value
                key = message.key
                deliveryBoyId = data["deliveryBoyId"]

                log.info(f"📥 Message Received | Key={key} | Partition={message.partition} | Offset={message.offset}")
                log.info(f"📦 Data: {data}")

                # UPSERT latest location of the delivery boy
                locations.update_one(
                    {"deliveryBoyId": deliveryBoyId},
                    {"$set": data},
                    upsert=True
                )

                log.info(f"💾 Updated latest location for {deliveryBoyId} in MongoDB\n")

            except Exception as e:
                log.error(f"❌ Error processing message: {e}")

    # Small sleep (optional) to avoid CPU spikes
    time.sleep(0.2)
