import json
import logging
import re
import threading
import time
from typing import Callable, Dict, Any, List, Optional, Set
import paho.mqtt.client as mqtt

from discovery import LWT_TOPIC

logger = logging.getLogger("MQTTManager")


def _detect_payload_hint(payload: str) -> Dict[str, Any]:
    s = (payload or "").strip()
    if s.startswith("{") and s.endswith("}"):
        try:
            obj = json.loads(s)
            if isinstance(obj, dict) and obj:
                first_key = next(iter(obj.keys()))
                return {"payload_type": "json", "json_key": str(first_key), "json_keys": list(obj.keys())[:10]}
        except Exception:
            pass
    low = s.lower()
    if low in ("on", "off"):
        return {"payload_type": "bool", "on_value": "ON", "off_value": "OFF"}
    if low in ("true", "false"):
        return {"payload_type": "bool", "on_value": "true", "off_value": "false"}
    if s in ("0", "1"):
        return {"payload_type": "bool", "on_value": "1", "off_value": "0"}
    try:
        int(s)
        return {"payload_type": "int"}
    except ValueError:
        pass
    try:
        float(s)
        return {"payload_type": "float"}
    except ValueError:
        pass
    return {"payload_type": "string"}


def _extract_json_key_from_template(tpl: str) -> str:
    if not tpl:
        return ""
    m = re.search(r"value_json\.([A-Za-z0-9_]+)", tpl)
    if m:
        return m.group(1)
    m2 = re.search(r"value_json\[['\"]([^'\"]+)['\"]\]", tpl)
    if m2:
        return m2.group(1)
    return ""


class SingleMQTTClient:
    def __init__(
        self,
        role: str,
        on_message_cb: Callable[[str, str, str], None],
        on_connect_cb: Callable[[str], None],
    ):
        self.role = role  # "ha" | "target"
        self.on_message_cb = on_message_cb
        self.on_connect_cb = on_connect_cb

        self.host = ""
        self.port = 1883
        self.user = ""
        self.password = ""
        self.enabled = False

        self.connected = False
        self.last_error = ""
        self.last_connected_at = 0.0

        self._lock = threading.Lock()
        self._client: Optional[mqtt.Client] = None
        self._subscriptions: Set[str] = set()
        self._extra_subscriptions: Set[str] = set()

    def configure_and_connect(
        self,
        host: str,
        port: int,
        user: str = "",
        password: str = "",
        enabled: bool = True,
    ) -> None:
        self.disconnect()

        self.host = (host or "").strip()
        self.port = int(port or 1883)
        self.user = (user or "").strip()
        self.password = password or ""
        self.enabled = bool(enabled and self.host)
        self.last_error = ""

        if not self.enabled:
            logger.info("[%s] Broker wyłączony lub brak hosta.", self.role)
            return

        client_id = f"mapping_mqtt_{self.role}_{int(time.time()) % 100000}"
        client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=client_id,
            protocol=mqtt.MQTTv311,
        )
        if self.user:
            client.username_pw_set(self.user, self.password)

        client.will_set(LWT_TOPIC, payload="offline", qos=1, retain=True)
        client.reconnect_delay_set(min_delay=1, max_delay=30)

        def _on_connect(cl, userdata, flags, reason_code, properties):
            if reason_code == 0 or str(reason_code) == "Success":
                self.connected = True
                self.last_error = ""
                self.last_connected_at = time.time()
                logger.info("[%s] Połączono z brokerem MQTT %s:%s", self.role, self.host, self.port)
                try:
                    cl.publish(LWT_TOPIC, "online", qos=1, retain=True)
                except Exception as exc:
                    logger.warning("[%s] Nie udało się opublikować LWT online: %s", self.role, exc)

                with self._lock:
                    topics = list(self._subscriptions | self._extra_subscriptions)
                for topic in topics:
                    try:
                        cl.subscribe(topic)
                    except Exception as exc:
                        logger.warning("[%s] Błąd subskrypcji %s: %s", self.role, topic, exc)

                try:
                    self.on_connect_cb(self.role)
                except Exception as exc:
                    logger.error("[%s] Błąd callbacka on_connect: %s", self.role, exc)
            else:
                self.connected = False
                self.last_error = f"Kod błędu MQTT: {reason_code}"
                logger.error("[%s] Odrzucono połączenie z brokerem: %s", self.role, reason_code)

        def _on_disconnect(cl, userdata, disconnect_flags, reason_code, properties):
            self.connected = False
            if reason_code != 0:
                self.last_error = f"Rozłączono ({reason_code})"
            logger.warning("[%s] Rozłączono z brokerem MQTT (%s)", self.role, reason_code)

        def _on_message(cl, userdata, msg):
            try:
                payload = msg.payload.decode("utf-8", errors="replace")
            except Exception:
                payload = str(msg.payload)
            try:
                self.on_message_cb(self.role, msg.topic, payload)
            except Exception as exc:
                logger.error("[%s] Błąd obsługi wiadomości %s: %s", self.role, msg.topic, exc)

        client.on_connect = _on_connect
        client.on_disconnect = _on_disconnect
        client.on_message = _on_message

        with self._lock:
            self._client = client

        try:
            client.connect_async(self.host, self.port, keepalive=60)
            client.loop_start()
        except Exception as exc:
            self.connected = False
            self.last_error = str(exc)
            logger.error("[%s] Błąd startu klienta MQTT %s:%s -> %s", self.role, self.host, self.port, exc)

    def disconnect(self) -> None:
        with self._lock:
            client = self._client
            self._client = None
        if client is not None:
            try:
                if self.connected:
                    client.publish(LWT_TOPIC, "offline", qos=1, retain=True)
            except Exception:
                pass
            try:
                client.loop_stop()
            except Exception:
                pass
            try:
                client.disconnect()
            except Exception:
                pass
        self.connected = False

    def set_subscriptions(self, topics: Set[str]) -> None:
        clean = {t.strip() for t in topics if t and t.strip()}
        with self._lock:
            old_all = self._subscriptions | self._extra_subscriptions
            self._subscriptions = clean
            new_all = self._subscriptions | self._extra_subscriptions
            client = self._client

        if client is not None and self.connected:
            for t in old_all - new_all:
                try:
                    client.unsubscribe(t)
                except Exception:
                    pass
            for t in new_all - old_all:
                try:
                    client.subscribe(t)
                except Exception:
                    pass

    def set_extra_subscriptions(self, topics: Set[str]) -> None:
        clean = {t.strip() for t in topics if t and t.strip()}
        with self._lock:
            old_all = self._subscriptions | self._extra_subscriptions
            self._extra_subscriptions = clean
            new_all = self._subscriptions | self._extra_subscriptions
            client = self._client

        if client is not None and self.connected:
            for t in old_all - new_all:
                try:
                    client.unsubscribe(t)
                except Exception:
                    pass
            for t in new_all - old_all:
                try:
                    client.subscribe(t)
                except Exception:
                    pass

    def subscribe_temp(self, topic: str) -> None:
        with self._lock:
            client = self._client
        if client is not None and self.connected:
            try:
                client.subscribe(topic)
            except Exception:
                pass

    def unsubscribe_temp(self, topic: str) -> None:
        with self._lock:
            client = self._client
            keep = topic in self._subscriptions or topic in self._extra_subscriptions
        if client is not None and self.connected and not keep:
            try:
                client.unsubscribe(topic)
            except Exception:
                pass

    def publish(self, topic: str, payload: Any, retain: bool = False, qos: int = 0) -> bool:
        if not topic:
            return False
        with self._lock:
            client = self._client
        if client is None or not self.connected:
            return False

        if isinstance(payload, (dict, list)):
            data = json.dumps(payload, ensure_ascii=False)
        else:
            data = str(payload)

        try:
            info = client.publish(topic, data, qos=qos, retain=retain)
            return info.rc == mqtt.MQTT_ERR_SUCCESS
        except Exception as exc:
            logger.error("[%s] Błąd publikacji na %s: %s", self.role, topic, exc)
            return False

    def status(self) -> Dict[str, Any]:
        return {
            "role": self.role,
            "enabled": self.enabled,
            "connected": self.connected,
            "host": self.host,
            "port": self.port,
            "last_error": self.last_error,
            "last_connected_at": self.last_connected_at,
            "subscriptions_count": len(self._subscriptions),
        }


class DualMQTTManager:
    """
    Zarządza jednym (HA) lub dwoma brokerami MQTT (HA + opcjonalny broker docelowy)
    oraz katalogiem wykrytych encji MQTT Discovery i skanerem tematów na żywo.
    """

    def __init__(
        self,
        on_message_cb: Callable[[str, str, str], None],
        on_connect_cb: Callable[[str], None],
    ):
        self._user_on_message = on_message_cb
        self._user_on_connect = on_connect_cb

        self.ha = SingleMQTTClient("ha", self._dispatch_message, self._dispatch_connect)
        self.target = SingleMQTTClient("target", self._dispatch_message, self._dispatch_connect)
        self.dual_mode = False
        self.discovery_prefix = "homeassistant"

        self._cat_lock = threading.Lock()
        self._discovered_entities: Dict[str, Dict[str, Any]] = {}
        self._scanned_topics: Dict[str, Dict[str, Any]] = {}
        self._scanning = False

    def _effective_broker_role(self) -> str:
        return "target" if self.dual_mode else "ha"

    def _effective_broker_client(self) -> SingleMQTTClient:
        return self.target if self.dual_mode else self.ha

    def _dispatch_connect(self, role: str) -> None:
        self._user_on_connect(role)

    def _dispatch_message(self, role: str, topic: str, payload: str) -> None:
        if role == self._effective_broker_role():
            # 1. Pasywne zbieranie istniejących encji MQTT Discovery na brokerze
            if topic.startswith(f"{self.discovery_prefix}/") and topic.endswith("/config"):
                self._handle_discovery_catalog_msg(topic, payload)
            # 2. Aktywne skanowanie tematów (gdy użytkownik kliknął Skanuj)
            elif self._scanning and not topic.startswith("mapping_mqtt/virtual/"):
                self._record_scanned_topic(topic, payload)

        self._user_on_message(role, topic, payload)

    def _handle_discovery_catalog_msg(self, topic: str, payload: str) -> None:
        parts = topic.split("/")
        if len(parts) < 4:
            return
        component = parts[1]

        if not payload.strip():
            with self._cat_lock:
                self._discovered_entities.pop(topic, None)
            return

        try:
            cfg = json.loads(payload)
            if not isinstance(cfg, dict):
                return
        except Exception:
            return

        uid = str(cfg.get("unique_id") or cfg.get("uniq_id") or "")
        # Pomiń nasze własne wirtualne encje HA, aby uniknąć pętli
        if uid.startswith("mapping_mqtt_"):
            return

        dev = cfg.get("device") or cfg.get("dev") or {}
        if not isinstance(dev, dict):
            dev = {}

        state_topic = str(cfg.get("state_topic") or cfg.get("stat_t") or "")
        command_topic = str(cfg.get("command_topic") or cfg.get("cmd_t") or "")
        val_tpl = str(cfg.get("value_template") or cfg.get("val_tpl") or "")
        pl_on = str(cfg.get("payload_on") or cfg.get("pl_on") or "ON")
        pl_off = str(cfg.get("payload_off") or cfg.get("pl_off") or "OFF")

        json_key = _extract_json_key_from_template(val_tpl)
        if json_key:
            payload_type = "json"
        elif component in ("switch", "light", "binary_sensor"):
            payload_type = "bool"
        else:
            payload_type = "string"

        entry = {
            "discovery_topic": topic,
            "component": component,
            "unique_id": uid,
            "name": str(cfg.get("name") or uid or parts[-2]),
            "device_name": str(dev.get("name") or ""),
            "manufacturer": str(dev.get("manufacturer") or dev.get("mf") or ""),
            "model": str(dev.get("model") or dev.get("mdl") or ""),
            "state_topic": state_topic,
            "command_topic": command_topic,
            "payload_on": pl_on,
            "payload_off": pl_off,
            "value_template": val_tpl,
            "json_key": json_key,
            "payload_type": payload_type,
            "unit_of_measurement": str(cfg.get("unit_of_measurement") or cfg.get("unit_of_meas") or ""),
            "device_class": str(cfg.get("device_class") or cfg.get("dev_cla") or ""),
        }

        with self._cat_lock:
            self._discovered_entities[topic] = entry

    def _record_scanned_topic(self, topic: str, payload: str) -> None:
        with self._cat_lock:
            if len(self._scanned_topics) >= 600 and topic not in self._scanned_topics:
                return
            hint = _detect_payload_hint(payload)
            self._scanned_topics[topic] = {
                "topic": topic,
                "payload": payload[:200],
                "ts": time.strftime("%H:%M:%S"),
                **hint,
            }

    def configure(self, settings: Dict[str, Any]) -> None:
        self.dual_mode = bool(settings.get("target_broker_enabled") and str(settings.get("target_mqtt_host") or "").strip())
        self.discovery_prefix = (
            str(settings.get("target_discovery_prefix" if self.dual_mode else "ha_discovery_prefix") or "homeassistant")
            .strip()
            .strip("/")
            or "homeassistant"
        )

        with self._cat_lock:
            self._discovered_entities.clear()
            self._scanned_topics.clear()

        disc_subs = {
            f"{self.discovery_prefix}/+/+/config",
            f"{self.discovery_prefix}/+/+/+/config",
        }

        if self.dual_mode:
            self.ha.set_extra_subscriptions(set())
            self.target.set_extra_subscriptions(disc_subs)
        else:
            self.ha.set_extra_subscriptions(disc_subs)
            self.target.set_extra_subscriptions(set())

        self.ha.configure_and_connect(
            host=settings.get("ha_mqtt_host", "core-mosquitto"),
            port=settings.get("ha_mqtt_port", 1883),
            user=settings.get("ha_mqtt_user", ""),
            password=settings.get("ha_mqtt_password", ""),
            enabled=True,
        )

        if self.dual_mode:
            self.target.configure_and_connect(
                host=settings.get("target_mqtt_host", ""),
                port=settings.get("target_mqtt_port", 1883),
                user=settings.get("target_mqtt_user", ""),
                password=settings.get("target_mqtt_password", ""),
                enabled=True,
            )
        else:
            self.target.disconnect()
            self.target.enabled = False
            self.target.host = ""

    def shutdown(self) -> None:
        self.ha.disconnect()
        self.target.disconnect()

    def scan_broker_topics(self, duration_sec: float = 3.5) -> Dict[str, Any]:
        client = self._effective_broker_client()
        if not client.connected:
            return {"ok": False, "error": "Broker MQTT nie jest połączony", "entities": self.get_discovered_entities(), "topics": []}

        with self._cat_lock:
            self._scanned_topics.clear()
            self._scanning = True

        client.subscribe_temp("#")
        try:
            time.sleep(max(1.0, min(8.0, duration_sec)))
        finally:
            self._scanning = False
            client.unsubscribe_temp("#")

        return {
            "ok": True,
            "entities": self.get_discovered_entities(),
            "topics": self.get_scanned_topics(),
        }

    def get_discovered_entities(self) -> List[Dict[str, Any]]:
        with self._cat_lock:
            items = list(self._discovered_entities.values())
        items.sort(key=lambda x: (x.get("component", ""), x.get("device_name", "").lower(), x.get("name", "").lower()))
        return items

    def get_scanned_topics(self) -> List[Dict[str, Any]]:
        with self._cat_lock:
            items = list(self._scanned_topics.values())
        items.sort(key=lambda x: x.get("topic", ""))
        return items

    def publish_ha(self, topic: str, payload: Any, retain: bool = False, qos: int = 0) -> bool:
        return self.ha.publish(topic, payload, retain=retain, qos=qos)

    def publish_broker(self, topic: str, payload: Any, retain: bool = False, qos: int = 0) -> bool:
        if self.dual_mode:
            return self.target.publish(topic, payload, retain=retain, qos=qos)
        return self.ha.publish(topic, payload, retain=retain, qos=qos)

    def sync_subscriptions(self, ha_topics: Set[str], broker_topics: Set[str]) -> None:
        if self.dual_mode:
            self.ha.set_subscriptions(ha_topics)
            self.target.set_subscriptions(broker_topics)
        else:
            self.ha.set_subscriptions(ha_topics | broker_topics)
            self.target.set_subscriptions(set())

    def status(self) -> Dict[str, Any]:
        return {
            "dual_mode": self.dual_mode,
            "ha": self.ha.status(),
            "target": self.target.status(),
            "discovered_entities_count": len(self._discovered_entities),
            "scanned_topics_count": len(self._scanned_topics),
        }
