import json
import logging
import threading
import time
from typing import Callable, Dict, Any, Optional, Set
import paho.mqtt.client as mqtt

from discovery import LWT_TOPIC

logger = logging.getLogger("MQTTManager")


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
                    topics = list(self._subscriptions)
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
            old = set(self._subscriptions)
            self._subscriptions = clean
            client = self._client

        if client is not None and self.connected:
            for t in old - clean:
                try:
                    client.unsubscribe(t)
                except Exception:
                    pass
            for t in clean - old:
                try:
                    client.subscribe(t)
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
    Zarządza jednym (HA) lub dwoma brokerami MQTT (HA + opcjonalny broker docelowy).
    Gdy drugi broker jest wyłączony, wszystkie operacje 'target' przechodzą przez broker HA.
    """

    def __init__(
        self,
        on_message_cb: Callable[[str, str, str], None],
        on_connect_cb: Callable[[str], None],
    ):
        self.ha = SingleMQTTClient("ha", on_message_cb, on_connect_cb)
        self.target = SingleMQTTClient("target", on_message_cb, on_connect_cb)
        self.dual_mode = False

    def configure(self, settings: Dict[str, Any]) -> None:
        self.dual_mode = bool(settings.get("target_broker_enabled") and str(settings.get("target_mqtt_host") or "").strip())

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
        }
