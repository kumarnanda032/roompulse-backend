import os
import secrets

import time

from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Literal

import paho.mqtt.client as mqtt
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pymongo import MongoClient

BASE = "nanda/roompulse"
MONGO_URL = os.getenv("MONGO_URL", "mongodb://localhost:27017")
API_KEY = os.getenv("API_KEY")

db = MongoClient(MONGO_URL, tz_aware=True)["roompulse"]
status = {"light": "UNKNOWN", "fan": "UNKNOWN", "wokwi": "OFFLINE"}
last_seen = 0.0
client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)


def on_connect(c, userdata, flags, reason_code, properties):
    c.subscribe(f"{BASE}/+/status")


def on_message(c, userdata, msg):
    device = msg.topic.split("/")[2]
    state = msg.payload.decode()

    if device == "esp":
        global last_seen
        if state == "OFFLINE":
            last_seen = 0.0
        elif state == "ONLINE" and not msg.retain:  # ignore old saved messages
            last_seen = time.monotonic()
        return

    if device not in ("light", "fan") or state not in ("ON", "OFF"):
        return
    status[device] = state
    now = datetime.now(timezone.utc)
    result = db.devices.update_one(
        {"_id": device, "state": {"$ne": state}},
        {"$set": {"state": state, "updated_at": now}},
    )
    if result.modified_count:  # save history only when the state changes
        db.history.insert_one({"device": device, "state": state, "time": now})


client.on_connect = on_connect
client.on_message = on_message


def check_key(x_api_key: str = Header(default="")):
    # If API_KEY is not set (local testing), no key is required
    if API_KEY and not secrets.compare_digest(x_api_key.encode(), API_KEY.encode()):
        raise HTTPException(401, "Invalid API key")


@asynccontextmanager
async def lifespan(app: FastAPI):
    for name, pin in (("light", 18), ("fan", 19)):
        db.devices.update_one(
            {"_id": name},
            {"$setOnInsert": {"gpio": pin, "state": "UNKNOWN"}},
            upsert=True,
        )
    client.connect("broker.hivemq.com", 1883)
    client.loop_start()
    yield
    client.disconnect()
    client.loop_stop()


app = FastAPI(title="RoomPulse API", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"]
)


@app.get("/status")
def get_status():
    alive = last_seen > 0 and time.monotonic() - last_seen < 20
    return {**status, "wokwi": "ONLINE" if alive else "OFFLINE"}


@app.get("/history")
def get_history(limit: int = 20):
    limit = max(1, min(limit, 100))
    return list(db.history.find({}, {"_id": 0}).sort("time", -1).limit(limit))


@app.post("/devices/{device}/{state}", dependencies=[Depends(check_key)])
def control(device: Literal["light", "fan"], state: Literal["ON", "OFF"]):
    if not client.is_connected():
        raise HTTPException(503, "MQTT broker not connected")
    client.publish(f"{BASE}/{device}/set", state)
    return {"device": device, "requested": state}


@app.get("/health")
def health():
    where = "local" if "localhost" in MONGO_URL else "atlas/remote"
    try:
        db.command("ping")
        return {"mongodb": "connected", "using": where}
    except Exception as e:
        return {"mongodb": "not connected", "using": where, "error": type(e).__name__}