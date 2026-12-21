import json
import os
import sys
import tempfile

APP_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "mapping_mqtt", "app"))
sys.path.insert(0, APP_DIR)

# Użyj katalogu tymczasowego zamiast produkcyjnego /data
os.environ["DATA_DIR"] = tempfile.mkdtemp(prefix="mapping_mqtt_test_")

import storage
import discovery
import mapper


def test_raw_topic_bool():
    m = storage.normalize_mapping({
        "ha": {"name": "Lampa Taras", "entity_type": "light"},
        "broker": {
            "mode": "raw_topic",
            "state_topic": "dom/taras/lampa",
            "payload_type": "bool",
            "on_value": "1",
            "off_value": "0",
        },
    })
    assert mapper.ha_to_broker_payload("ON", m) == "1"
    assert mapper.ha_to_broker_payload("OFF", m) == "0"
    assert mapper.broker_to_ha_value("1", m) == "ON"
    assert mapper.broker_to_ha_value("0", m) == "OFF"

    disc_topic, cfg = discovery.build_ha_virtual_discovery(m)
    assert disc_topic == "homeassistant/light/mapping_mqtt_lampa_taras/config"
    assert cfg["name"] == "Lampa Taras"
    assert cfg["command_topic"] == "mapping_mqtt/virtual/lampa_taras/set"


def test_json_sensor_with_scale():
    m = storage.normalize_mapping({
        "ha": {"name": "Temp Salon", "entity_type": "sensor", "unit_of_measurement": "°C"},
        "broker": {
            "mode": "raw_topic",
            "state_topic": "dom/salon/temp",
            "payload_type": "json",
            "json_key": "t",
            "json_value_type": "float",
            "scale": 10,
            "offset": 0,
            "decimals": 1,
        },
    })
    assert mapper.broker_to_ha_value(json.dumps({"t": 215}), m) == "21.5"
    out = json.loads(mapper.ha_to_broker_payload("21.5", m))
    assert out == {"t": 215.0}


def test_broker_entity_fhome_switch():
    m = storage.normalize_mapping({
        "ha": {"name": "Gniazdo Biurko", "entity_type": "switch"},
        "broker": {
            "mode": "broker_entity",
            "entity_name": "Przekaznik Biurko",
            "device_name": "Rozdzielnia",
            "entity_type": "switch",
            "discovery_profile": "fhome_switch",
        },
    })
    disc_topic, cfg = discovery.build_broker_entity_discovery(m)
    assert disc_topic.startswith("homeassistant/switch/")
    assert cfg["device"]["mdl"] == "r1s1_wp"
    assert cfg["name"] == "Przekaznik Biurko"
    assert json.loads(mapper.ha_to_broker_payload("ON", m)) == {"RCH1": "1"}
    assert mapper.broker_to_ha_value(json.dumps({"RCH1": "0"}), m) == "OFF"
    assert mapper.broker_to_ha_value("1", m) == "ON"


def test_cross_type_mapping_light_to_broker_switch():
    m = storage.normalize_mapping({
        "ha": {"name": "Światło Ogród", "entity_type": "light"},
        "broker": {
            "mode": "broker_entity",
            "entity_name": "Wyjscie_Q1",
            "entity_type": "switch",
            "discovery_profile": "standard_ha",
            "payload_type": "bool",
            "on_value": "true",
            "off_value": "false",
        },
    })
    ha_topic, ha_cfg = discovery.build_ha_virtual_discovery(m)
    br_topic, br_cfg = discovery.build_broker_entity_discovery(m)
    assert "/light/" in ha_topic
    assert "/switch/" in br_topic
    assert ha_cfg["name"] == "Światło Ogród"
    assert br_cfg["name"] == "Wyjscie_Q1"
    assert mapper.ha_to_broker_payload("ON", m) == "true"
    assert mapper.broker_to_ha_value("false", m) == "OFF"


def test_storage_roundtrip():
    m = storage.normalize_mapping({"ha": {"name": "Test1", "entity_type": "binary_sensor"}})
    storage.Storage.save_mappings([m])
    loaded = storage.Storage.load_mappings()
    assert len(loaded) == 1
    assert loaded[0]["ha"]["name"] == "Test1"
    assert loaded[0]["ha"]["entity_type"] == "binary_sensor"


def test_existing_ha_entity_and_hints():
    import mqtt_manager
    m = storage.normalize_mapping({
        "ha": {"source_mode": "existing_ha", "entity_id": "light.salon", "name": "Światło Salon"},
        "broker": {
            "mode": "broker_entity",
            "entity_name": "Salon_SW",
            "entity_type": "switch",
            "discovery_profile": "fhome_switch",
        },
    })
    assert m["ha"]["source_mode"] == "existing_ha"
    assert m["ha"]["entity_id"] == "light.salon"
    assert m["ha"]["entity_type"] == "light"
    assert json.loads(mapper.ha_to_broker_payload("on", m)) == {"RCH1": "1"}
    assert mapper.broker_to_ha_value("0", m) == "OFF"

    assert mqtt_manager._extract_json_key_from_template("{{value_json.RCH1|default('')}}") == "RCH1"
    hint = mqtt_manager._detect_payload_hint('{"temp": 22.4}')
    assert hint["payload_type"] == "json" and hint["json_key"] == "temp"


if __name__ == "__main__":
    test_raw_topic_bool()
    test_json_sensor_with_scale()
    test_broker_entity_fhome_switch()
    test_cross_type_mapping_light_to_broker_switch()
    test_storage_roundtrip()
    test_existing_ha_entity_and_hints()
    print("ALL 6 TESTS PASSED")
