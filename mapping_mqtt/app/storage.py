import json
import os
import re
import uuid
import logging
from typing import Dict, Any, List, Optional

logger = logging.getLogger("Storage")

DATA_DIR = os.environ.get("DATA_DIR", os.path.join(os.path.dirname(os.path.abspath(__file__)), "data"))
HA_OPTIONS_FILE = "/data/options.json"

DEFAULT_SETTINGS: Dict[str, Any] = {
    "ha_mqtt_host": "core-mosquitto",
    "ha_mqtt_port": 1883,
    "ha_mqtt_user": "",
    "ha_mqtt_password": "",
    "ha_discovery_prefix": "homeassistant",
    "target_broker_enabled": False,
    "target_mqtt_host": "",
    "target_mqtt_port": 1883,
    "target_mqtt_user": "",
    "target_mqtt_password": "",
    "target_discovery_prefix": "homeassistant",
    "ha_api_url": "",
    "ha_api_token": "",
}

VALID_HA_SOURCE_MODES = ("virtual", "existing_ha")
VALID_ENTITY_TYPES = ("switch", "light", "sensor", "binary_sensor")
VALID_BROKER_MODES = ("raw_topic", "broker_entity")
VALID_PAYLOAD_TYPES = ("bool", "int", "float", "string", "json")
VALID_DIRECTIONS = ("bidirectional", "ha_to_broker", "broker_to_ha")
VALID_PROFILES = ("standard_ha", "fhome_switch")


def slugify(text: str, fallback: str = "entity") -> str:
    if not text:
        return fallback
    replacements = {
        "ą": "a", "ć": "c", "ę": "e", "ł": "l", "ń": "n",
        "ó": "o", "ś": "s", "ź": "z", "ż": "z",
        "Ą": "a", "Ć": "c", "Ę": "e", "Ł": "l", "Ń": "n",
        "Ó": "o", "Ś": "s", "Ź": "z", "Ż": "z",
    }
    s = "".join(replacements.get(ch, ch) for ch in str(text).strip().lower())
    s = re.sub(r"[^a-z0-9_]+", "_", s)
    s = re.sub(r"_+", "_", s).strip("_")
    return s or fallback


def normalize_mapping(raw: Dict[str, Any], existing_id: Optional[str] = None) -> Dict[str, Any]:
    mapping_id = existing_id or str(raw.get("id") or "").strip() or uuid.uuid4().hex[:10]
    ha_in = raw.get("ha") or {}
    br_in = raw.get("broker") or {}

    ha_source_mode = str(ha_in.get("source_mode") or "virtual").strip().lower()
    if ha_source_mode not in VALID_HA_SOURCE_MODES:
        ha_source_mode = "virtual"

    ha_entity_id = str(ha_in.get("entity_id") or "").strip()
    ha_name = str(ha_in.get("name") or "").strip() or ha_entity_id or f"Encja {mapping_id}"
    ha_type = str(ha_in.get("entity_type") or "switch").strip().lower()
    if ha_source_mode == "existing_ha" and "." in ha_entity_id:
        inferred_domain = ha_entity_id.split(".", 1)[0].lower()
        ha_type = inferred_domain
    elif ha_type not in VALID_ENTITY_TYPES:
        ha_type = "switch"

    ha_uid = slugify(str(ha_in.get("unique_id") or "").strip() or ha_entity_id or ha_name, fallback=f"ent_{mapping_id}")

    broker_mode = str(br_in.get("mode") or "raw_topic").strip().lower()
    if broker_mode not in VALID_BROKER_MODES:
        broker_mode = "raw_topic"

    payload_type = str(br_in.get("payload_type") or "bool").strip().lower()
    if payload_type not in VALID_PAYLOAD_TYPES:
        payload_type = "string"

    json_value_type = str(br_in.get("json_value_type") or "string").strip().lower()
    if json_value_type not in ("bool", "int", "float", "string"):
        json_value_type = "string"

    direction = str(br_in.get("direction") or "bidirectional").strip().lower()
    if direction not in VALID_DIRECTIONS:
        direction = "bidirectional"

    broker_entity_type = str(br_in.get("entity_type") or ha_type).strip().lower()
    if broker_entity_type not in VALID_ENTITY_TYPES:
        broker_entity_type = ha_type

    profile = str(br_in.get("discovery_profile") or "standard_ha").strip().lower()
    if profile not in VALID_PROFILES:
        profile = "standard_ha"

    def _to_float(val: Any, default: float) -> float:
        try:
            if val is None or str(val).strip() == "":
                return default
            return float(val)
        except (ValueError, TypeError):
            return default

    def _to_int(val: Any, default: int) -> int:
        try:
            if val is None or str(val).strip() == "":
                return default
            return int(val)
        except (ValueError, TypeError):
            return default

    on_val = str(br_in.get("on_value") if br_in.get("on_value") is not None else "1")
    off_val = str(br_in.get("off_value") if br_in.get("off_value") is not None else "0")

    return {
        "id": mapping_id,
        "enabled": bool(raw.get("enabled", True)),
        "ha": {
            "source_mode": ha_source_mode,
            "entity_id": ha_entity_id,
            "name": ha_name,
            "device_name": str(ha_in.get("device_name") or "").strip() or "MappingMQTT",
            "entity_type": ha_type,
            "unique_id": ha_uid,
            "device_class": str(ha_in.get("device_class") or "").strip(),
            "unit_of_measurement": str(ha_in.get("unit_of_measurement") or "").strip(),
            "icon": str(ha_in.get("icon") or "").strip(),
            "initial_state": str(ha_in.get("initial_state") or "").strip(),
        },
        "broker": {
            "mode": broker_mode,
            "state_topic": str(br_in.get("state_topic") or "").strip(),
            "command_topic": str(br_in.get("command_topic") or "").strip(),
            "payload_type": payload_type,
            "json_key": str(br_in.get("json_key") or "").strip(),
            "json_value_type": json_value_type,
            "on_value": on_val,
            "off_value": off_val,
            "scale": _to_float(br_in.get("scale"), 1.0),
            "offset": _to_float(br_in.get("offset"), 0.0),
            "decimals": max(0, min(6, _to_int(br_in.get("decimals"), 2))),
            "retain": bool(br_in.get("retain", True)),
            "direction": direction,
            "entity_name": str(br_in.get("entity_name") or "").strip() or ha_name,
            "device_name": str(br_in.get("device_name") or "").strip() or "MappingMQTT Bridge",
            "entity_type": broker_entity_type,
            "discovery_profile": profile,
        },
    }


class Storage:
    @staticmethod
    def _ensure_dir() -> str:
        os.makedirs(DATA_DIR, exist_ok=True)
        return DATA_DIR

    @staticmethod
    def _path(filename: str) -> str:
        return os.path.join(Storage._ensure_dir(), filename)

    @staticmethod
    def _atomic_write(filepath: str, data: Any) -> None:
        tmp_path = f"{filepath}.tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
        os.replace(tmp_path, filepath)

    @staticmethod
    def _read_json(filepath: str, default: Any) -> Any:
        if not os.path.exists(filepath):
            return default
        try:
            with open(filepath, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception as exc:
            logger.error("Błąd odczytu %s: %s", filepath, exc)
            return default

    @staticmethod
    def load_settings() -> Dict[str, Any]:
        settings = dict(DEFAULT_SETTINGS)

        # 1. Wczytaj opcje z Home Assistant Add-on (/data/options.json)
        if os.path.exists(HA_OPTIONS_FILE):
            ha_opts = Storage._read_json(HA_OPTIONS_FILE, {})
            if isinstance(ha_opts, dict):
                for key in DEFAULT_SETTINGS:
                    if key in ha_opts and ha_opts[key] is not None:
                        settings[key] = ha_opts[key]

        # 2. Nadpisz ustawieniami zapisanymi z panelu WWW (jeśli istnieją)
        ui_settings = Storage._read_json(Storage._path("settings.json"), {})
        if isinstance(ui_settings, dict):
            for key in DEFAULT_SETTINGS:
                if key in ui_settings and ui_settings[key] is not None:
                    settings[key] = ui_settings[key]

        # Normalizacja typów
        try:
            settings["ha_mqtt_port"] = int(settings.get("ha_mqtt_port") or 1883)
        except (ValueError, TypeError):
            settings["ha_mqtt_port"] = 1883
        try:
            settings["target_mqtt_port"] = int(settings.get("target_mqtt_port") or 1883)
        except (ValueError, TypeError):
            settings["target_mqtt_port"] = 1883

        settings["target_broker_enabled"] = bool(settings.get("target_broker_enabled", False))
        settings["ha_discovery_prefix"] = str(settings.get("ha_discovery_prefix") or "homeassistant").strip().strip("/") or "homeassistant"
        settings["target_discovery_prefix"] = str(settings.get("target_discovery_prefix") or "homeassistant").strip().strip("/") or "homeassistant"

        return settings

    @staticmethod
    def save_settings(new_settings: Dict[str, Any]) -> Dict[str, Any]:
        current = Storage.load_settings()
        for key in DEFAULT_SETTINGS:
            if key in new_settings:
                current[key] = new_settings[key]

        try:
            current["ha_mqtt_port"] = int(current.get("ha_mqtt_port") or 1883)
        except (ValueError, TypeError):
            current["ha_mqtt_port"] = 1883
        try:
            current["target_mqtt_port"] = int(current.get("target_mqtt_port") or 1883)
        except (ValueError, TypeError):
            current["target_mqtt_port"] = 1883

        current["target_broker_enabled"] = bool(current.get("target_broker_enabled", False))
        current["ha_discovery_prefix"] = str(current.get("ha_discovery_prefix") or "homeassistant").strip().strip("/") or "homeassistant"
        current["target_discovery_prefix"] = str(current.get("target_discovery_prefix") or "homeassistant").strip().strip("/") or "homeassistant"

        Storage._atomic_write(Storage._path("settings.json"), current)
        return current

    @staticmethod
    def load_mappings() -> List[Dict[str, Any]]:
        raw = Storage._read_json(Storage._path("mappings.json"), [])
        if not isinstance(raw, list):
            return []
        result = []
        for item in raw:
            if isinstance(item, dict):
                result.append(normalize_mapping(item, existing_id=item.get("id")))
        return result

    @staticmethod
    def save_mappings(mappings: List[Dict[str, Any]]) -> None:
        Storage._atomic_write(Storage._path("mappings.json"), mappings)
