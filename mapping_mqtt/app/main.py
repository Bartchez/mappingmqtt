import logging
import os
import time
from contextlib import asynccontextmanager
from typing import Any, Dict, List

from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles

from discovery import (
    build_broker_entity_discovery,
    build_ha_virtual_discovery,
    get_broker_topics,
    get_ha_virtual_topics,
)
from mapper import MappingEngine
from storage import Storage, normalize_mapping

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("MappingMQTTApp")

APP_VERSION = "1.1.0"
STARTED_AT = time.time()

settings = Storage.load_settings()
mappings = Storage.load_mappings()
engine = MappingEngine(settings, mappings)


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Uruchamianie silnika MappingMQTT v%s...", APP_VERSION)
    engine.start()
    yield
    logger.info("Zatrzymywanie silnika MappingMQTT...")
    engine.stop()


app = FastAPI(title="MappingMQTT", version=APP_VERSION, root_path_in_servers=False, lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(BASE_DIR, "static")
if os.path.isdir(STATIC_DIR):
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

HTML_FILE_PATH = os.path.join(BASE_DIR, "templates", "index.html")


def _enrich_mapping(m: Dict[str, Any]) -> Dict[str, Any]:
    is_virtual = m["ha"].get("source_mode", "virtual") == "virtual"
    ha_t = get_ha_virtual_topics(m)
    br_t = get_broker_topics(m)
    ha_disc_topic = ""
    if is_virtual:
        ha_disc_topic, _ = build_ha_virtual_discovery(m, settings.get("ha_discovery_prefix", "homeassistant"))
    br_disc_topic = ""
    if m["broker"].get("mode") == "broker_entity":
        br_disc_topic, _ = build_broker_entity_discovery(m, settings.get("target_discovery_prefix", "homeassistant"))

    runtime = engine.get_runtime_states().get(m["id"]) or {}
    return {
        **m,
        "computed": {
            "ha_state_topic": ha_t["state_topic"] if is_virtual else (m["ha"].get("entity_id") or ""),
            "ha_command_topic": ha_t["command_topic"] if is_virtual else (m["ha"].get("entity_id") or ""),
            "ha_discovery_topic": ha_disc_topic,
            "broker_state_topic": br_t["state_topic"],
            "broker_command_topic": br_t["command_topic"],
            "broker_discovery_topic": br_disc_topic,
        },
        "runtime": runtime,
    }


@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    if not os.path.exists(HTML_FILE_PATH):
        return HTMLResponse("<h1>Brak pliku index.html</h1>", status_code=500)
    with open(HTML_FILE_PATH, "r", encoding="utf-8") as f:
        return HTMLResponse(f.read())


@app.get("/api/status")
async def api_status():
    return {
        "version": APP_VERSION,
        "uptime_sec": int(time.time() - STARTED_AT),
        "mappings_total": len(mappings),
        "mappings_enabled": sum(1 for m in mappings if m.get("enabled", True)),
        "mqtt": engine.mqtt.status(),
        "ha_api": engine.ha_client.status(),
    }


@app.get("/api/ha/entities")
async def api_ha_entities(refresh: bool = False):
    entities = engine.ha_client.list_entities(force_refresh=refresh)
    return {
        "available": engine.ha_client.available,
        "status": engine.ha_client.status(),
        "entities": entities,
    }


@app.get("/api/broker/discovered")
async def api_broker_discovered():
    return {
        "entities": engine.mqtt.get_discovered_entities(),
        "topics": engine.mqtt.get_scanned_topics(),
    }


@app.post("/api/broker/scan")
async def api_broker_scan():
    import asyncio
    result = await asyncio.to_thread(engine.mqtt.scan_broker_topics, 3.5)
    return result


@app.get("/api/settings")
async def api_get_settings():
    return settings


@app.post("/api/settings")
async def api_save_settings(payload: Dict[str, Any]):
    global settings
    settings = Storage.save_settings(payload)
    engine.reload_settings(settings)
    return {"ok": True, "settings": settings, "mqtt": engine.mqtt.status()}


@app.get("/api/mappings")
async def api_list_mappings():
    return {"mappings": [_enrich_mapping(m) for m in mappings]}


@app.post("/api/mappings")
async def api_create_mapping(payload: Dict[str, Any]):
    global mappings
    item = normalize_mapping(payload)

    # Zapewnij unikalność unique_id po stronie HA
    existing_uids = {m["ha"]["unique_id"] for m in mappings}
    if item["ha"]["unique_id"] in existing_uids:
        item["ha"]["unique_id"] = f"{item['ha']['unique_id']}_{item['id'][:4]}"

    mappings.append(item)
    Storage.save_mappings(mappings)
    engine.set_mappings(mappings)
    if item.get("enabled", True):
        engine.publish_mapping_discovery(item)

    return {"ok": True, "mapping": _enrich_mapping(item)}


@app.put("/api/mappings/{mapping_id}")
async def api_update_mapping(mapping_id: str, payload: Dict[str, Any]):
    global mappings
    idx = next((i for i, m in enumerate(mappings) if m["id"] == mapping_id), None)
    if idx is None:
        raise HTTPException(status_code=404, detail="Nie znaleziono mapowania")

    old_item = mappings[idx]
    new_item = normalize_mapping(payload, existing_id=mapping_id)

    # Jeśli zmienił się typ/unique_id/tryb/profil, wyczyść stare discovery przed publikacją nowego
    if (
        old_item["ha"].get("source_mode", "virtual") != new_item["ha"].get("source_mode", "virtual")
        or old_item["ha"]["unique_id"] != new_item["ha"]["unique_id"]
        or old_item["ha"]["entity_type"] != new_item["ha"]["entity_type"]
        or old_item["broker"].get("mode") != new_item["broker"].get("mode")
        or old_item["broker"].get("entity_type") != new_item["broker"].get("entity_type")
        or old_item["broker"].get("entity_name") != new_item["broker"].get("entity_name")
        or old_item["broker"].get("discovery_profile") != new_item["broker"].get("discovery_profile")
        or not new_item.get("enabled", True)
    ):
        engine.remove_mapping_discovery(old_item)

    mappings[idx] = new_item
    Storage.save_mappings(mappings)
    engine.set_mappings(mappings)
    if new_item.get("enabled", True):
        engine.publish_mapping_discovery(new_item)

    return {"ok": True, "mapping": _enrich_mapping(new_item)}


@app.delete("/api/mappings/{mapping_id}")
async def api_delete_mapping(mapping_id: str):
    global mappings
    idx = next((i for i, m in enumerate(mappings) if m["id"] == mapping_id), None)
    if idx is None:
        raise HTTPException(status_code=404, detail="Nie znaleziono mapowania")

    removed = mappings.pop(idx)
    engine.remove_mapping_discovery(removed)
    Storage.save_mappings(mappings)
    engine.set_mappings(mappings)
    return {"ok": True, "deleted_id": mapping_id}


@app.post("/api/mappings/{mapping_id}/toggle")
async def api_toggle_mapping(mapping_id: str):
    global mappings
    idx = next((i for i, m in enumerate(mappings) if m["id"] == mapping_id), None)
    if idx is None:
        raise HTTPException(status_code=404, detail="Nie znaleziono mapowania")

    item = mappings[idx]
    item["enabled"] = not bool(item.get("enabled", True))
    Storage.save_mappings(mappings)
    engine.set_mappings(mappings)
    if item["enabled"]:
        engine.publish_mapping_discovery(item)
    else:
        engine.remove_mapping_discovery(item)

    return {"ok": True, "mapping": _enrich_mapping(item)}


@app.post("/api/mappings/{mapping_id}/test")
async def api_test_mapping(mapping_id: str, payload: Dict[str, Any]):
    item = next((m for m in mappings if m["id"] == mapping_id), None)
    if item is None:
        raise HTTPException(status_code=404, detail="Nie znaleziono mapowania")

    direction = str(payload.get("direction") or "ha_to_broker").strip().lower()
    value = str(payload.get("value") if payload.get("value") is not None else "")

    if direction == "broker_to_ha":
        res = engine.forward_broker_to_ha(item, value, source_topic="[TEST UI]")
    else:
        res = engine.forward_ha_to_broker(item, value, source_label="[TEST UI]")

    return {**res, "mapping": _enrich_mapping(item)}


@app.post("/api/discovery/republish")
async def api_republish_discovery():
    count = engine.publish_all_discovery("all")
    return {"ok": True, "published": count}


@app.get("/api/logs")
async def api_get_logs():
    return {"logs": engine.get_logs()}


@app.delete("/api/logs")
async def api_clear_logs():
    engine.clear_logs()
    return {"ok": True}


@app.get("/api/export")
async def api_export():
    return {
        "version": APP_VERSION,
        "mappings": mappings,
    }


@app.post("/api/import")
async def api_import(payload: Dict[str, Any]):
    global mappings
    incoming = payload.get("mappings")
    if not isinstance(incoming, list):
        raise HTTPException(status_code=400, detail="Brak listy 'mappings' w pliku importu")

    # Usuń stare discovery
    for old in mappings:
        engine.remove_mapping_discovery(old)

    mappings = [normalize_mapping(item) for item in incoming if isinstance(item, dict)]
    Storage.save_mappings(mappings)
    engine.set_mappings(mappings)
    engine.publish_all_discovery("all")
    return {"ok": True, "imported": len(mappings)}
