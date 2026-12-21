import json
import logging
import threading
import time
from collections import deque
from typing import Any, Deque, Dict, List, Optional, Set, Tuple

from discovery import (
    build_broker_entity_discovery,
    build_ha_virtual_discovery,
    get_broker_topics,
    get_ha_virtual_topics,
)
from ha_client import HomeAssistantClient
from mqtt_manager import DualMQTTManager

logger = logging.getLogger("MappingEngine")

BINARY_HA_DOMAINS = {"switch", "light", "binary_sensor", "input_boolean", "fan", "cover"}

TRUTHY_STRINGS = {"1", "on", "true", "yes", "open", "active", "high"}
FALSY_STRINGS = {"0", "off", "false", "no", "closed", "inactive", "low"}


def _parse_bool(raw: Any, on_val: str = "1", off_val: str = "0") -> Optional[bool]:
    if isinstance(raw, bool):
        return raw
    s = str(raw).strip()
    if s == on_val or s.lower() == on_val.lower():
        return True
    if s == off_val or s.lower() == off_val.lower():
        return False
    low = s.lower()
    if low in TRUTHY_STRINGS:
        return True
    if low in FALSY_STRINGS:
        return False
    try:
        return float(s) != 0.0
    except (ValueError, TypeError):
        return None


def _format_number(value: float, as_int: bool, decimals: int) -> str:
    if as_int:
        return str(int(round(value)))
    rounded = round(value, decimals)
    if rounded == int(rounded) and decimals == 0:
        return str(int(rounded))
    return f"{rounded:.{decimals}f}".rstrip("0").rstrip(".") if "." in f"{rounded:.{decimals}f}" else str(rounded)


def ha_to_broker_payload(ha_value: str, mapping: Dict[str, Any]) -> str:
    """Konwertuje wartość ze strony wirtualnej encji HA na payload dla brokera docelowego."""
    broker = mapping["broker"]
    ha_type = mapping["ha"]["entity_type"]
    mode = broker.get("mode", "raw_topic")
    profile = broker.get("discovery_profile", "standard_ha")
    broker_type = broker.get("entity_type", ha_type)

    on_val = broker.get("on_value", "1")
    off_val = broker.get("off_value", "0")
    payload_type = broker.get("payload_type", "string")
    scale = float(broker.get("scale", 1.0) or 1.0)
    offset = float(broker.get("offset", 0.0) or 0.0)
    decimals = int(broker.get("decimals", 2) or 0)

    # Specjalny profil F&Home switch: stan to JSON {"RCH1": "1"/"0"}
    if mode == "broker_entity" and profile == "fhome_switch" and broker_type == "switch":
        b_val = _parse_bool(ha_value, "ON", "OFF")
        return json.dumps({"RCH1": "1" if b_val else "0"})

    def _convert_scalar(val: str, target_type: str) -> Any:
        if target_type == "bool":
            b = _parse_bool(val, "ON", "OFF")
            if b is None:
                return val
            return on_val if b else off_val

        if target_type in ("int", "float"):
            try:
                num = float(val)
            except (ValueError, TypeError):
                b = _parse_bool(val, "ON", "OFF")
                if b is None:
                    return val
                num = 1.0 if b else 0.0
            transformed = (num * scale) + offset
            if target_type == "int":
                return int(round(transformed))
            return round(transformed, decimals)

        return str(val)

    if payload_type == "json":
        key = (broker.get("json_key") or "value").strip()
        inner_type = broker.get("json_value_type", "string")
        converted = _convert_scalar(ha_value, inner_type)
        return json.dumps({key: converted}, ensure_ascii=False)

    converted = _convert_scalar(ha_value, payload_type)
    if payload_type == "float" and isinstance(converted, (int, float)):
        return _format_number(float(converted), as_int=False, decimals=decimals)
    return str(converted)


def broker_to_ha_value(raw_payload: str, mapping: Dict[str, Any]) -> Optional[str]:
    """Konwertuje payload z brokera docelowego na wartość dla wirtualnej encji HA."""
    broker = mapping["broker"]
    ha_type = mapping["ha"]["entity_type"]
    mode = broker.get("mode", "raw_topic")
    profile = broker.get("discovery_profile", "standard_ha")
    broker_type = broker.get("entity_type", ha_type)

    on_val = broker.get("on_value", "1")
    off_val = broker.get("off_value", "0")
    payload_type = broker.get("payload_type", "string")
    scale = float(broker.get("scale", 1.0) or 1.0)
    offset = float(broker.get("offset", 0.0) or 0.0)
    decimals = int(broker.get("decimals", 2) or 0)

    extracted: Any = raw_payload.strip()

    # Profil F&Home switch obsługuje zarówno JSON {"RCH1":"1"} jak i komendę "1"/"0"
    if mode == "broker_entity" and profile == "fhome_switch" and broker_type == "switch":
        if extracted.startswith("{"):
            try:
                obj = json.loads(extracted)
                if isinstance(obj, dict) and "RCH1" in obj:
                    extracted = obj["RCH1"]
            except Exception:
                pass
        b = _parse_bool(extracted, "1", "0")
        if b is None:
            return None
        if ha_type in ("switch", "light", "binary_sensor"):
            return "ON" if b else "OFF"
        return "1" if b else "0"

    if payload_type == "json":
        key = (broker.get("json_key") or "").strip()
        try:
            obj = json.loads(extracted)
            if isinstance(obj, dict):
                if key:
                    if key not in obj:
                        return None
                    extracted = obj[key]
                elif len(obj) == 1:
                    extracted = next(iter(obj.values()))
        except Exception:
            # Jeśli payload nie jest poprawnym JSON-em (np. prosta komenda ON/OFF), spróbuj potraktować jako skalar
            pass

    effective_type = broker.get("json_value_type", "string") if payload_type == "json" else payload_type

    if ha_type in BINARY_HA_DOMAINS:
        b = _parse_bool(extracted, on_val, off_val)
        if b is None:
            return None
        return "ON" if b else "OFF"

    # ha_type == "sensor"
    if effective_type in ("int", "float"):
        try:
            num = float(extracted)
            inv = (num - offset) / scale if scale != 0 else num
            return _format_number(inv, as_int=(effective_type == "int"), decimals=decimals)
        except (ValueError, TypeError):
            return str(extracted)

    if effective_type == "bool":
        b = _parse_bool(extracted, on_val, off_val)
        if b is not None:
            return "ON" if b else "OFF"

    return str(extracted)


class MappingEngine:
    ANTI_LOOP_WINDOW_SEC = 0.6

    def __init__(self, settings: Dict[str, Any], mappings: List[Dict[str, Any]]):
        self._lock = threading.RLock()
        self.settings = settings
        self.mappings: List[Dict[str, Any]] = mappings
        self.runtime_states: Dict[str, Dict[str, Any]] = {}
        self.event_log: Deque[Dict[str, Any]] = deque(maxlen=200)
        self._recent_publishes: Dict[Tuple[str, str], Tuple[str, float]] = {}

        self.mqtt = DualMQTTManager(
            on_message_cb=self._on_mqtt_message,
            on_connect_cb=self._on_mqtt_connect,
        )
        self.ha_client = HomeAssistantClient(on_state_changed=self._on_ha_state_changed)

    def start(self) -> None:
        self.mqtt.configure(self.settings)
        self.ha_client.configure(self.settings)
        self.ha_client.start()
        self._rebuild_subscriptions()

    def stop(self) -> None:
        self.ha_client.stop()
        self.mqtt.shutdown()

    def reload_settings(self, new_settings: Dict[str, Any]) -> None:
        with self._lock:
            self.settings = new_settings
        self.mqtt.configure(new_settings)
        self.ha_client.configure(new_settings)
        self.ha_client.start()
        self._rebuild_subscriptions()

    def set_mappings(self, mappings: List[Dict[str, Any]]) -> None:
        with self._lock:
            self.mappings = mappings
        self._rebuild_subscriptions()

    def _log_event(
        self,
        mapping_id: str,
        mapping_name: str,
        direction: str,
        source_topic: str,
        source_payload: str,
        target_topic: str,
        target_payload: str,
        status: str = "ok",
    ) -> None:
        entry = {
            "ts": time.strftime("%H:%M:%S"),
            "timestamp": time.time(),
            "mapping_id": mapping_id,
            "mapping_name": mapping_name,
            "direction": direction,
            "source_topic": source_topic,
            "source_payload": source_payload,
            "target_topic": target_topic,
            "target_payload": target_payload,
            "status": status,
        }
        with self._lock:
            self.event_log.appendleft(entry)

    def _mark_outbound(self, broker_role: str, topic: str, payload: str) -> None:
        with self._lock:
            self._recent_publishes[(broker_role, topic)] = (str(payload), time.time())

    def _is_loop_echo(self, broker_role: str, topic: str, payload: str) -> bool:
        now = time.time()
        with self._lock:
            last = self._recent_publishes.get((broker_role, topic))
            if not last:
                return False
            last_payload, last_ts = last
            if last_payload == str(payload) and (now - last_ts) <= self.ANTI_LOOP_WINDOW_SEC:
                return True
        return False

    def _effective_broker_role(self) -> str:
        return "target" if self.mqtt.dual_mode else "ha"

    def _rebuild_subscriptions(self) -> None:
        ha_topics: Set[str] = set()
        broker_topics: Set[str] = set()

        with self._lock:
            active = [m for m in self.mappings if m.get("enabled", True)]

        for m in active:
            ha_t = get_ha_virtual_topics(m)
            br_t = get_broker_topics(m)
            direction = m["broker"].get("direction", "bidirectional")
            is_virtual = m["ha"].get("source_mode", "virtual") == "virtual"

            # Słuchaj komend z HA (tylko dla wirtualnych encji; istniejące obsługuje HA WebSocket)
            if is_virtual and direction in ("bidirectional", "ha_to_broker"):
                ha_topics.add(ha_t["command_topic"])

            # Słuchaj wiadomości z brokera docelowego
            if direction in ("bidirectional", "broker_to_ha"):
                broker_topics.add(br_t["state_topic"])
                if m["broker"].get("mode") == "broker_entity" and br_t["command_topic"] != br_t["state_topic"]:
                    broker_topics.add(br_t["command_topic"])

        self.mqtt.sync_subscriptions(ha_topics, broker_topics)

    def _on_mqtt_connect(self, role: str) -> None:
        if role == "ha":
            self.publish_all_discovery(only_role="ha" if self.mqtt.dual_mode else "all")
        elif role == "target":
            self.publish_all_discovery(only_role="target")

    def publish_mapping_discovery(self, mapping: Dict[str, Any], only_role: str = "all") -> None:
        if not mapping.get("enabled", True):
            return

        ha_prefix = self.settings.get("ha_discovery_prefix", "homeassistant")
        target_prefix = self.settings.get("target_discovery_prefix", "homeassistant")
        is_virtual = mapping["ha"].get("source_mode", "virtual") == "virtual"

        if is_virtual and only_role in ("all", "ha"):
            ha_disc_topic, ha_disc_cfg = build_ha_virtual_discovery(mapping, ha_prefix)
            self.mqtt.publish_ha(ha_disc_topic, ha_disc_cfg, retain=True, qos=1)

            # Opublikuj stan początkowy jeśli ustawiony i nie mamy jeszcze stanu w runtime
            init_state = (mapping["ha"].get("initial_state") or "").strip()
            if init_state and mapping["id"] not in self.runtime_states:
                ha_topics = get_ha_virtual_topics(mapping)
                self._mark_outbound("ha", ha_topics["state_topic"], init_state)
                self.mqtt.publish_ha(ha_topics["state_topic"], init_state, retain=True)
                with self._lock:
                    self.runtime_states[mapping["id"]] = {
                        "ha_state": init_state,
                        "broker_state": "",
                        "last_direction": "init",
                        "last_updated": time.strftime("%H:%M:%S"),
                        "count": 0,
                    }

        if only_role in ("all", "target") or (only_role == "ha" and not self.mqtt.dual_mode):
            if mapping["broker"].get("mode") == "broker_entity":
                br_disc_topic, br_disc_cfg = build_broker_entity_discovery(mapping, target_prefix)
                self.mqtt.publish_broker(br_disc_topic, br_disc_cfg, retain=True, qos=1)

    def remove_mapping_discovery(self, mapping: Dict[str, Any]) -> None:
        ha_prefix = self.settings.get("ha_discovery_prefix", "homeassistant")
        target_prefix = self.settings.get("target_discovery_prefix", "homeassistant")

        if mapping["ha"].get("source_mode", "virtual") == "virtual":
            ha_disc_topic, _ = build_ha_virtual_discovery(mapping, ha_prefix)
            self.mqtt.publish_ha(ha_disc_topic, "", retain=True, qos=1)

        if mapping["broker"].get("mode") == "broker_entity":
            br_disc_topic, _ = build_broker_entity_discovery(mapping, target_prefix)
            self.mqtt.publish_broker(br_disc_topic, "", retain=True, qos=1)

    def publish_all_discovery(self, only_role: str = "all") -> int:
        with self._lock:
            active = [m for m in self.mappings if m.get("enabled", True)]
        for m in active:
            self.publish_mapping_discovery(m, only_role=only_role)
        return len(active)

    def _update_runtime(self, mapping_id: str, ha_state: str, broker_state: str, direction: str) -> None:
        with self._lock:
            prev = self.runtime_states.get(mapping_id) or {"count": 0}
            self.runtime_states[mapping_id] = {
                "ha_state": ha_state,
                "broker_state": broker_state,
                "last_direction": direction,
                "last_updated": time.strftime("%H:%M:%S"),
                "count": int(prev.get("count", 0)) + 1,
            }

    def forward_ha_to_broker(self, mapping: Dict[str, Any], ha_value: str, source_label: str = "") -> Dict[str, Any]:
        ha_topics = get_ha_virtual_topics(mapping)
        br_topics = get_broker_topics(mapping)
        retain = bool(mapping["broker"].get("retain", True))
        is_virtual = mapping["ha"].get("source_mode", "virtual") == "virtual"

        # Znormalizuj wartość po stronie HA dla typów binarnych
        ha_type = mapping["ha"]["entity_type"]
        if ha_type in BINARY_HA_DOMAINS:
            b = _parse_bool(ha_value, "ON", "OFF")
            norm_ha = "ON" if b else "OFF" if b is not None else str(ha_value)
        else:
            norm_ha = str(ha_value)

        if is_virtual:
            # Zaktualizuj stan wirtualnej encji w HA
            self._mark_outbound("ha", ha_topics["state_topic"], norm_ha)
            self.mqtt.publish_ha(ha_topics["state_topic"], norm_ha, retain=True)
            default_src = ha_topics["command_topic"]
        else:
            default_src = mapping["ha"].get("entity_id") or "ha_entity"

        # Przelicz i wyślij na broker docelowy
        broker_payload = ha_to_broker_payload(norm_ha, mapping)
        mode = mapping["broker"].get("mode", "raw_topic")
        target_topic = br_topics["state_topic"] if mode == "broker_entity" else br_topics["command_topic"]

        self._mark_outbound(self._effective_broker_role(), target_topic, broker_payload)
        sent = self.mqtt.publish_broker(target_topic, broker_payload, retain=retain)

        self._update_runtime(mapping["id"], norm_ha, broker_payload, "HA → Broker")
        self._log_event(
            mapping_id=mapping["id"],
            mapping_name=mapping["ha"]["name"],
            direction="HA → Broker",
            source_topic=source_label or default_src,
            source_payload=norm_ha,
            target_topic=target_topic,
            target_payload=broker_payload,
            status="ok" if sent else "offline",
        )
        return {
            "ok": sent,
            "ha_state": norm_ha,
            "broker_topic": target_topic,
            "broker_payload": broker_payload,
        }

    def forward_broker_to_ha(self, mapping: Dict[str, Any], raw_payload: str, source_topic: str = "") -> Dict[str, Any]:
        ha_topics = get_ha_virtual_topics(mapping)
        br_topics = get_broker_topics(mapping)
        is_virtual = mapping["ha"].get("source_mode", "virtual") == "virtual"

        ha_value = broker_to_ha_value(raw_payload, mapping)
        if ha_value is None:
            return {"ok": False, "error": "Nie udało się zinterpretować payloadu"}

        if is_virtual:
            self._mark_outbound("ha", ha_topics["state_topic"], ha_value)
            sent = self.mqtt.publish_ha(ha_topics["state_topic"], ha_value, retain=True)
            ha_target_label = ha_topics["state_topic"]
        else:
            eid = mapping["ha"].get("entity_id") or ""
            self._mark_outbound("ha_api", eid, ha_value.lower())
            sent = self.ha_client.set_entity_value(eid, ha_value)
            ha_target_label = eid

        # Jeśli to komenda przyszła na command_topic encji na brokerze, zaktualizuj też state_topic na brokerze
        if (
            mapping["broker"].get("mode") == "broker_entity"
            and source_topic == br_topics["command_topic"]
            and br_topics["state_topic"] != br_topics["command_topic"]
        ):
            echo_state = ha_to_broker_payload(ha_value, mapping)
            self._mark_outbound(self._effective_broker_role(), br_topics["state_topic"], echo_state)
            self.mqtt.publish_broker(
                br_topics["state_topic"],
                echo_state,
                retain=bool(mapping["broker"].get("retain", True)),
            )

        self._update_runtime(mapping["id"], ha_value, raw_payload, "Broker → HA")
        self._log_event(
            mapping_id=mapping["id"],
            mapping_name=mapping["ha"]["name"],
            direction="Broker → HA",
            source_topic=source_topic or br_topics["state_topic"],
            source_payload=raw_payload,
            target_topic=ha_target_label,
            target_payload=ha_value,
            status="ok" if sent else "offline",
        )
        return {
            "ok": sent,
            "ha_topic": ha_target_label,
            "ha_state": ha_value,
            "broker_payload": raw_payload,
        }

    def _on_ha_state_changed(self, entity_id: str, new_state: str, attrs: Dict[str, Any]) -> None:
        if new_state in ("unavailable", "unknown"):
            return
        if self._is_loop_echo("ha_api", entity_id, new_state.lower()):
            return

        with self._lock:
            active = [
                m for m in self.mappings
                if m.get("enabled", True)
                and m["ha"].get("source_mode") == "existing_ha"
                and m["ha"].get("entity_id") == entity_id
            ]

        for m in active:
            direction = m["broker"].get("direction", "bidirectional")
            if direction in ("bidirectional", "ha_to_broker"):
                self.forward_ha_to_broker(m, new_state, source_label=entity_id)

    def _on_mqtt_message(self, role: str, topic: str, payload: str) -> None:
        if self._is_loop_echo(role, topic, payload):
            return

        with self._lock:
            active = [m for m in self.mappings if m.get("enabled", True)]

        expected_broker_role = self._effective_broker_role()

        for m in active:
            direction = m["broker"].get("direction", "bidirectional")
            ha_t = get_ha_virtual_topics(m)
            br_t = get_broker_topics(m)

            # 1. Wiadomość z Home Assistant (komenda na wirtualną encję)
            if role == "ha" and m["ha"].get("source_mode", "virtual") == "virtual" and topic == ha_t["command_topic"]:
                if direction in ("bidirectional", "ha_to_broker"):
                    self.forward_ha_to_broker(m, payload, source_label=topic)
                continue

            # 2. Wiadomość z Brokera docelowego
            if role == expected_broker_role and direction in ("bidirectional", "broker_to_ha"):
                is_broker_state = topic == br_t["state_topic"]
                is_broker_cmd = (
                    m["broker"].get("mode") == "broker_entity"
                    and topic == br_t["command_topic"]
                )
                if is_broker_state or is_broker_cmd:
                    self.forward_broker_to_ha(m, payload, source_topic=topic)

    def get_runtime_states(self) -> Dict[str, Dict[str, Any]]:
        with self._lock:
            return dict(self.runtime_states)

    def get_logs(self) -> List[Dict[str, Any]]:
        with self._lock:
            return list(self.event_log)

    def clear_logs(self) -> None:
        with self._lock:
            self.event_log.clear()
