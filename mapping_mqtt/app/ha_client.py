import json
import logging
import os
import threading
import time
from typing import Any, Callable, Dict, List, Optional

import requests
import websocket

logger = logging.getLogger("HAClient")


class HomeAssistantClient:
    """
    Łączy się z Home Assistant Core przez Supervisor API (SUPERVISOR_TOKEN)
    lub opcjonalny ręczny URL + Long-Lived Access Token.
    - Pobiera listę istniejących encji (/api/states)
    - Wywołuje usługi HA (/api/services/<domain>/<service>)
    - Nasłuchuje na zdarzenia state_changed w czasie rzeczywistym przez WebSocket
    """

    def __init__(self, on_state_changed: Callable[[str, str, Dict[str, Any]], None]):
        self.on_state_changed = on_state_changed
        self.supervisor_token = os.environ.get("SUPERVISOR_TOKEN", "").strip()
        self.base_url = "http://supervisor/core"
        self.ws_url = "ws://supervisor/core/websocket"
        self.token = self.supervisor_token

        self.connected = False
        self.last_error = ""
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._ws: Optional[websocket.WebSocketApp] = None
        self._lock = threading.Lock()
        self._entities_cache: List[Dict[str, Any]] = []
        self._cache_ts = 0.0

    def configure(self, settings: Dict[str, Any]) -> None:
        custom_url = str(settings.get("ha_api_url") or "").strip().rstrip("/")
        custom_token = str(settings.get("ha_api_token") or "").strip()

        if custom_url and custom_token:
            self.base_url = custom_url
            self.token = custom_token
            if custom_url.startswith("https://"):
                self.ws_url = "wss://" + custom_url[len("https://"):] + "/api/websocket"
            elif custom_url.startswith("http://"):
                self.ws_url = "ws://" + custom_url[len("http://"):] + "/api/websocket"
            else:
                self.ws_url = f"ws://{custom_url}/api/websocket"
        else:
            self.base_url = "http://supervisor/core"
            self.ws_url = "ws://supervisor/core/websocket"
            self.token = self.supervisor_token

    @property
    def available(self) -> bool:
        return bool(self.token)

    def _headers(self) -> Dict[str, str]:
        return {
            "Authorization": f"Bearer {self.token}",
            "Content-Type": "application/json",
        }

    def start(self) -> None:
        self.stop()
        if not self.available:
            self.last_error = "Brak SUPERVISOR_TOKEN (uruchom jako dodatek HA lub podaj token w ustawieniach)"
            logger.info("HA API nieaktywne: %s", self.last_error)
            return

        self._stop_event.clear()
        self._thread = threading.Thread(target=self._ws_loop, name="HAWebSocket", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        with self._lock:
            ws = self._ws
            self._ws = None
        if ws is not None:
            try:
                ws.close()
            except Exception:
                pass
        self.connected = False

    def _ws_loop(self) -> None:
        while not self._stop_event.is_set():
            if not self.available:
                time.sleep(5)
                continue

            def _on_message(ws, message):
                try:
                    data = json.loads(message)
                except Exception:
                    return
                msg_type = data.get("type")
                if msg_type == "auth_required":
                    ws.send(json.dumps({"type": "auth", "access_token": self.token}))
                elif msg_type == "auth_ok":
                    self.connected = True
                    self.last_error = ""
                    logger.info("Połączono z Home Assistant WebSocket (%s)", self.ws_url)
                    ws.send(json.dumps({
                        "id": 1,
                        "type": "subscribe_events",
                        "event_type": "state_changed",
                    }))
                elif msg_type == "auth_invalid":
                    self.connected = False
                    self.last_error = data.get("message", "Błąd autoryzacji HA WebSocket")
                    logger.error("Błąd autoryzacji HA WebSocket: %s", self.last_error)
                    ws.close()
                elif msg_type == "event":
                    ev = data.get("event") or {}
                    ev_data = ev.get("data") or {}
                    entity_id = ev_data.get("entity_id")
                    new_state = ev_data.get("new_state") or {}
                    if entity_id and "state" in new_state:
                        state_val = str(new_state.get("state", ""))
                        attrs = new_state.get("attributes") or {}
                        try:
                            self.on_state_changed(entity_id, state_val, attrs)
                        except Exception as exc:
                            logger.error("Błąd callbacka HA state_changed (%s): %s", entity_id, exc)

            def _on_error(ws, error):
                self.connected = False
                self.last_error = str(error)

            def _on_close(ws, close_status_code, close_msg):
                self.connected = False

            ws_app = websocket.WebSocketApp(
                self.ws_url,
                on_message=_on_message,
                on_error=_on_error,
                on_close=_on_close,
            )
            with self._lock:
                self._ws = ws_app

            try:
                ws_app.run_forever(ping_interval=30, ping_timeout=10)
            except Exception as exc:
                self.connected = False
                self.last_error = str(exc)

            if not self._stop_event.is_set():
                time.sleep(5)

    def list_entities(self, force_refresh: bool = False) -> List[Dict[str, Any]]:
        if not self.available:
            return []
        now = time.time()
        if not force_refresh and self._entities_cache and (now - self._cache_ts) < 10:
            return self._entities_cache

        try:
            resp = requests.get(f"{self.base_url}/api/states", headers=self._headers(), timeout=8)
            resp.raise_for_status()
            raw_states = resp.json()
            entities = []
            for item in raw_states:
                eid = item.get("entity_id", "")
                if not eid or "." not in eid:
                    continue
                domain = eid.split(".", 1)[0]
                attrs = item.get("attributes") or {}
                entities.append({
                    "entity_id": eid,
                    "domain": domain,
                    "name": attrs.get("friendly_name") or eid,
                    "state": str(item.get("state", "")),
                    "unit_of_measurement": attrs.get("unit_of_measurement") or "",
                    "device_class": attrs.get("device_class") or "",
                    "icon": attrs.get("icon") or "",
                })
            entities.sort(key=lambda x: (x["domain"], x["name"].lower()))
            self._entities_cache = entities
            self._cache_ts = now
            self.last_error = ""
            return entities
        except Exception as exc:
            self.last_error = str(exc)
            logger.error("Nie udało się pobrać listy encji HA: %s", exc)
            return self._entities_cache

    def get_entity_state(self, entity_id: str) -> Optional[str]:
        if not self.available or not entity_id:
            return None
        try:
            resp = requests.get(f"{self.base_url}/api/states/{entity_id}", headers=self._headers(), timeout=5)
            if resp.status_code == 200:
                return str(resp.json().get("state", ""))
        except Exception as exc:
            logger.warning("Błąd odczytu stanu %s: %s", entity_id, exc)
        return None

    def set_entity_value(self, entity_id: str, value: str) -> bool:
        """
        Steruje istniejącą encją w Home Assistancie na podstawie wartości przychodzącej z brokera MQTT.
        """
        if not self.available or not entity_id or "." not in entity_id:
            return False

        domain = entity_id.split(".", 1)[0]
        val_str = str(value).strip()
        val_upper = val_str.upper()

        try:
            if domain in ("switch", "light", "input_boolean", "fan", "automation", "script"):
                service = "turn_on" if val_upper in ("ON", "1", "TRUE", "YES") else "turn_off"
                resp = requests.post(
                    f"{self.base_url}/api/services/{domain}/{service}",
                    headers=self._headers(),
                    json={"entity_id": entity_id},
                    timeout=6,
                )
                return resp.status_code < 300

            if domain == "cover":
                service = "open_cover" if val_upper in ("ON", "OPEN", "1", "TRUE") else "close_cover"
                resp = requests.post(
                    f"{self.base_url}/api/services/cover/{service}",
                    headers=self._headers(),
                    json={"entity_id": entity_id},
                    timeout=6,
                )
                return resp.status_code < 300

            if domain in ("input_number", "number"):
                resp = requests.post(
                    f"{self.base_url}/api/services/{domain}/set_value",
                    headers=self._headers(),
                    json={"entity_id": entity_id, "value": float(val_str)},
                    timeout=6,
                )
                return resp.status_code < 300

            if domain in ("input_text", "text"):
                resp = requests.post(
                    f"{self.base_url}/api/services/{domain}/set_value",
                    headers=self._headers(),
                    json={"entity_id": entity_id, "value": val_str},
                    timeout=6,
                )
                return resp.status_code < 300

            if domain in ("input_select", "select"):
                resp = requests.post(
                    f"{self.base_url}/api/services/{domain}/select_option",
                    headers=self._headers(),
                    json={"entity_id": entity_id, "option": val_str},
                    timeout=6,
                )
                return resp.status_code < 300

            if domain in ("button", "input_button"):
                resp = requests.post(
                    f"{self.base_url}/api/services/{domain}/press",
                    headers=self._headers(),
                    json={"entity_id": entity_id},
                    timeout=6,
                )
                return resp.status_code < 300

            # Fallback dla sensor/binary_sensor lub innych domen: aktualizacja stanu przez REST /api/states
            resp = requests.post(
                f"{self.base_url}/api/states/{entity_id}",
                headers=self._headers(),
                json={"state": val_str},
                timeout=6,
            )
            return resp.status_code < 300
        except Exception as exc:
            logger.error("Błąd ustawiania encji HA %s=%s: %s", entity_id, val_str, exc)
            return False

    def status(self) -> Dict[str, Any]:
        return {
            "available": self.available,
            "connected": self.connected,
            "using_supervisor": bool(self.supervisor_token and self.token == self.supervisor_token),
            "cached_entities": len(self._entities_cache),
            "last_error": self.last_error,
        }
