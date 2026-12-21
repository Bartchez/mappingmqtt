import hashlib
from typing import Dict, Any, Tuple
from storage import slugify

LWT_TOPIC = "mapping_mqtt/status"
VIRTUAL_BASE_TOPIC = "mapping_mqtt/virtual"
BRIDGE_BASE_TOPIC = "mapping_mqtt/broker"


def get_ha_virtual_topics(mapping: Dict[str, Any]) -> Dict[str, str]:
    uid = mapping["ha"]["unique_id"]
    base = f"{VIRTUAL_BASE_TOPIC}/{uid}"
    return {
        "state_topic": f"{base}/state",
        "command_topic": f"{base}/set",
        "availability_topic": LWT_TOPIC,
    }


def get_broker_topics(mapping: Dict[str, Any]) -> Dict[str, str]:
    broker = mapping["broker"]
    mode = broker.get("mode", "raw_topic")
    custom_state = (broker.get("state_topic") or "").strip()
    custom_cmd = (broker.get("command_topic") or "").strip()

    if mode == "broker_entity":
        b_slug = slugify(broker.get("entity_name") or mapping["ha"]["unique_id"], fallback=mapping["id"])
        default_state = f"{BRIDGE_BASE_TOPIC}/{b_slug}/state"
        default_cmd = f"{BRIDGE_BASE_TOPIC}/{b_slug}/set"
        return {
            "state_topic": custom_state or default_state,
            "command_topic": custom_cmd or default_cmd,
        }

    # raw_topic mode
    state_topic = custom_state or f"mapping_mqtt/raw/{mapping['ha']['unique_id']}"
    command_topic = custom_cmd or state_topic
    return {
        "state_topic": state_topic,
        "command_topic": command_topic,
    }


def build_ha_virtual_discovery(mapping: Dict[str, Any], discovery_prefix: str = "homeassistant") -> Tuple[str, Dict[str, Any]]:
    ha = mapping["ha"]
    entity_type = ha["entity_type"]
    uid = f"mapping_mqtt_{ha['unique_id']}"
    prefix = (discovery_prefix or "homeassistant").strip().strip("/") or "homeassistant"
    discovery_topic = f"{prefix}/{entity_type}/{uid}/config"

    topics = get_ha_virtual_topics(mapping)
    dev_name = (ha.get("device_name") or "MappingMQTT").strip()
    dev_id = "mapping_mqtt_dev_" + hashlib.md5(dev_name.encode("utf-8")).hexdigest()[:10]

    config: Dict[str, Any] = {
        "name": ha["name"],
        "unique_id": uid,
        "object_id": ha["unique_id"],
        "state_topic": topics["state_topic"],
        "availability_topic": topics["availability_topic"],
        "payload_available": "online",
        "payload_not_available": "offline",
        "device": {
            "identifiers": [dev_id],
            "name": dev_name,
            "manufacturer": "MappingMQTT",
            "model": "Virtual Entity Bridge",
            "sw_version": "1.0.0",
        },
    }

    if ha.get("icon"):
        config["icon"] = ha["icon"]
    if ha.get("device_class"):
        config["device_class"] = ha["device_class"]

    if entity_type in ("switch", "light"):
        config["command_topic"] = topics["command_topic"]
        config["payload_on"] = "ON"
        config["payload_off"] = "OFF"
        config["state_on"] = "ON"
        config["state_off"] = "OFF"
        config["optimistic"] = False
    elif entity_type == "binary_sensor":
        config["payload_on"] = "ON"
        config["payload_off"] = "OFF"
    elif entity_type == "sensor":
        if ha.get("unit_of_measurement"):
            config["unit_of_measurement"] = ha["unit_of_measurement"]

    return discovery_topic, config


def build_broker_entity_discovery(
    mapping: Dict[str, Any],
    discovery_prefix: str = "homeassistant",
) -> Tuple[str, Dict[str, Any]]:
    """
    Buduje konfigurację MQTT Discovery po stronie brokera docelowego (tryb broker_entity).
    Obsługuje profil standard_ha oraz fhome_switch (F&Home r1s1_wp).
    """
    broker = mapping["broker"]
    ha = mapping["ha"]
    prefix = (discovery_prefix or "homeassistant").strip().strip("/") or "homeassistant"
    topics = get_broker_topics(mapping)

    b_name = (broker.get("entity_name") or ha["name"]).strip()
    b_dev_name = (broker.get("device_name") or "MappingMQTT Bridge").strip()
    b_type = broker.get("entity_type") or ha["entity_type"]
    profile = broker.get("discovery_profile") or "standard_ha"
    b_slug = slugify(b_name, fallback=mapping["id"])
    dev_hex_id = hashlib.md5(b_dev_name.encode("utf-8")).hexdigest()[:12].upper()

    if profile == "fhome_switch" and b_type == "switch":
        ch_num = str((int(hashlib.md5(mapping["id"].encode("utf-8")).hexdigest()[:4], 16) % 99) + 1)
        sw_uid = f"{dev_hex_id}_ch-{ch_num}"
        disc_topic = f"{prefix}/switch/{sw_uid}/config"
        cfg = {
            "device": {
                "name": b_dev_name,
                "mdl": "r1s1_wp",
                "ids": dev_hex_id,
                "mf": "F&F Filipowski Sp. k.",
                "hw": "0.1",
                "sw": "v1.18.23_dev",
            },
            "name": b_name,
            "uniq_id": sw_uid,
            "ret": bool(broker.get("retain", False)),
            "val_tpl": "{{value_json.RCH1|default('')}}",
            "stat_t": topics["state_topic"],
            "avty_t": LWT_TOPIC,
            "cmd_t": topics["command_topic"],
            "opt": False,
            "pl_on": "1",
            "pl_off": "0",
            "stat_on": "1",
            "stat_off": "0",
        }
        return disc_topic, cfg

    # Standardowy profil HA MQTT Discovery na brokerze docelowym
    uid = f"mapping_broker_{mapping['id']}_{b_slug}"
    disc_topic = f"{prefix}/{b_type}/{uid}/config"
    on_val = broker.get("on_value", "1")
    off_val = broker.get("off_value", "0")

    cfg: Dict[str, Any] = {
        "name": b_name,
        "unique_id": uid,
        "object_id": b_slug,
        "state_topic": topics["state_topic"],
        "availability_topic": LWT_TOPIC,
        "payload_available": "online",
        "payload_not_available": "offline",
        "device": {
            "identifiers": [f"mapping_broker_dev_{dev_hex_id}"],
            "name": b_dev_name,
            "manufacturer": "MappingMQTT",
            "model": "Mapped Broker Entity",
            "sw_version": "1.0.0",
        },
    }

    if broker.get("payload_type") == "json" and broker.get("json_key"):
        cfg["value_template"] = f"{{{{ value_json.{broker['json_key']} | default('') }}}}"

    if b_type in ("switch", "light"):
        cfg["command_topic"] = topics["command_topic"]
        cfg["payload_on"] = on_val
        cfg["payload_off"] = off_val
        cfg["state_on"] = on_val
        cfg["state_off"] = off_val
        cfg["optimistic"] = False
    elif b_type == "binary_sensor":
        cfg["payload_on"] = on_val
        cfg["payload_off"] = off_val
        if ha.get("device_class"):
            cfg["device_class"] = ha["device_class"]
    elif b_type == "sensor":
        if ha.get("device_class"):
            cfg["device_class"] = ha["device_class"]
        if ha.get("unit_of_measurement"):
            cfg["unit_of_measurement"] = ha["unit_of_measurement"]

    return disc_topic, cfg
