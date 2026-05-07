import json
import asyncio
import logging
from datetime import datetime
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
import redis

# --- LOGGING ---
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(message)s'
)
logger = logging.getLogger(__name__)

# --- FASTAPI APP ---
app = FastAPI(title="StadiumPulse API")

# --- CORS MIDDLEWARE ---
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# --- REDIS CONNECTION ---
redis_client = redis.Redis(
    host='localhost',
    port=6379,
    decode_responses=True
)

# --- SECTIONS LIST ---
SECTIONS = list(range(101, 149))

# --- STANDS LIST ---
STANDS = ["A1", "B2", "C1", "D3", "E2"]


# --- HEALTH ENDPOINT ---
@app.get("/health")
def health_check():
    try:
        redis_client.ping()
        redis_ok = True
    except Exception:
        redis_ok = False

    return {
        "status": "healthy" if redis_ok else "degraded",
        "redis": "up" if redis_ok else "down",
        "timestamp": datetime.now().isoformat()
    }


# --- GET ALL SECTIONS SNAPSHOT ---
@app.get("/sections")
def get_sections():
    sections = []
    for section_num in SECTIONS:
        key = f"section:{section_num}:live"
        data = redis_client.get(key)
        if data:
            sections.append(json.loads(data))
        else:
            sections.append({
                "section": section_num,
                "density_pct": 0,
                "current_count": 0,
                "capacity": 200,
                "timestamp": None
            })
    return {"sections": sections}


# --- GET ALL STANDS SNAPSHOT ---
@app.get("/stands")
def get_stands():
    stands = []
    for stand_id in STANDS:
        key = f"stand:{stand_id}:live"
        data = redis_client.get(key)
        if data:
            stands.append(json.loads(data))
        else:
            stands.append({
                "stand_id": stand_id,
                "total_sales": 0,
                "last_item": None,
                "last_timestamp": None
            })
    return {"stands": stands}


# --- GET PIPELINE HEALTH ---
@app.get("/pipeline")
def get_pipeline():
    return {
        "last_event": redis_client.get('pipeline:last_event'),
        "events_processed": redis_client.get('pipeline:events_processed'),
        "dlq_count": redis_client.get('pipeline:dlq_count') or 0,
        "lag_alert": redis_client.get('pipeline:lag_alert') or 'false'
    }


# --- WEBSOCKET ENDPOINT ---
@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    logger.info("WebSocket client connected")

    try:
        while True:
            sections = []
            for section_num in SECTIONS:
                key = f"section:{section_num}:live"
                data = redis_client.get(key)
                if data:
                    sections.append(json.loads(data))
                else:
                    sections.append({
                        "section": section_num,
                        "density_pct": 0,
                        "current_count": 0,
                        "capacity": 200,
                        "timestamp": None
                    })

            stands = []
            for stand_id in STANDS:
                key = f"stand:{stand_id}:live"
                data = redis_client.get(key)
                if data:
                    stands.append(json.loads(data))
                else:
                    stands.append({
                        "stand_id": stand_id,
                        "total_sales": 0,
                        "last_item": None,
                        "last_timestamp": None
                    })

            pipeline = {
                "last_event": redis_client.get('pipeline:last_event'),
                "events_processed": redis_client.get('pipeline:events_processed'),
                "dlq_count": redis_client.get('pipeline:dlq_count') or 0,
            }

            payload = {
                "timestamp": datetime.now().isoformat(),
                "sections": sections,
                "stands": stands,
                "pipeline": pipeline
            }

            await websocket.send_json(payload)
            logger.info(f"WebSocket pushed {len(sections)} sections "
                       f"and {len(stands)} stands to browser")

            await asyncio.sleep(10)

    except WebSocketDisconnect:
        logger.info("WebSocket client disconnected")
    except Exception as e:
        logger.error(f"WebSocket error: {e}")