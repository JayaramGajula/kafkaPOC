import asyncio
import json
import logging
import threading
from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from kafka import KafkaConsumer

log = logging.getLogger("WebSocketConsumer")

app = APIRouter()

HARDCODED_CUSTOMER_ID = "customer_123"
HARDCODED_DELIVERY_BOY_ID = "delivery_boy_001"

ORDER_MAPPING = {HARDCODED_DELIVERY_BOY_ID: HARDCODED_CUSTOMER_ID}

connected_clients = {}
clients_lock = threading.Lock()

MAIN_LOOP = None
_kafka_thread: threading.Thread | None = None
_kafka_thread_lock = threading.Lock()


@app.on_event("startup")
async def _router_startup():
    """Capture FastAPI's loop so the Kafka thread can safely dispatch.bfhjbhfhirhf rubwrfbrfbhgf rnfjhjhggvgvgvhg"""
    init(asyncio.get_running_loop())


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    global connected_clients
    customerId = HARDCODED_CUSTOMER_ID

    await ws.accept()

    with clients_lock:
        connected_clients[customerId] = ws

    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        with clients_lock:
            connected_clients.pop(customerId, None)


async def kafka_listener():
    consumer = KafkaConsumer(
        "location_updates",
        bootstrap_servers=["localhost:9092"],
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        auto_offset_reset="latest"
    )

    for message in consumer:
        data = message.value
        deliveryBoyId = data.get("deliveryBoyId")

        customerId = ORDER_MAPPING.get(deliveryBoyId)

        with clients_lock:
            ws = connected_clients.get(customerId)

        if not ws:
            continue

        loop = MAIN_LOOP
        if not loop:
            log.warning("MAIN_LOOP not set; dropping Kafka message.")
            continue

        asyncio.run_coroutine_threadsafe(
            ws.send_text(json.dumps(data)),
            loop
        )


def start_kafka_listener():
    global _kafka_thread

    with _kafka_thread_lock:
        if _kafka_thread and _kafka_thread.is_alive():
            return

        def _runner():
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            loop.run_until_complete(kafka_listener())

        _kafka_thread = threading.Thread(target=_runner, daemon=True)
        _kafka_thread.start()


# Call this after FastAPI event loop is ready
def init(loop):
    global MAIN_LOOP
    MAIN_LOOP = loop
    start_kafka_listener()
