from __future__ import annotations
import json
import logging
import re
import time
from typing import Any

import paho.mqtt.client as mqtt

from .config import settings

_LOG = logging.getLogger(__name__)

def slug(value: Any) -> str:
    value = re.sub(r"[^a-zA-Z0-9_-]+", "_", str(value or "unknown")).strip("_")
    return value.lower() or "unknown"

def json_safe(value: Any, depth: int = 0):
    if depth > 9:
        return str(value)
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, dict):
        return {
            str(k): json_safe(v, depth + 1)
            for k, v in value.items()
            if not any(word in str(k).lower() for word in ("password", "token", "secret", "authorization"))
        }
    if isinstance(value, (list, tuple, set)):
        return [json_safe(v, depth + 1) for v in value]
    if hasattr(value, "__dict__"):
        return json_safe(vars(value), depth + 1)
    return str(value)

def scalars(value: Any, prefix: str = ""):
    if isinstance(value, dict):
        for key, child in value.items():
            path = f"{prefix}.{key}" if prefix else str(key)
            yield from scalars(child, path)
    elif isinstance(value, (str, int, float, bool)) or value is None:
        if prefix:
            yield prefix, value

def alarm_bool(key: str, value: Any) -> bool | None:
    name = key.lower().replace("_", "")
    alarmish = any(token in name for token in (
        "alarm", "activate", "trigger", "leak", "smoke", "fire", "tamper",
        "emergency", "sos", "gas", "coevent", "waterdetected",
    ))
    if not alarmish:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and value in (0, 1):
        return bool(value)
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in {"1", "true", "on", "active", "detected", "triggered", "alarm", "yes", "fire", "smoke"}:
            return True
        if normalized in {"0", "false", "off", "inactive", "cleared", "normal", "no", "none", ""}:
            return False
    return None

class MqttPublisher:
    """Publishes normalized X-Sense state to the user's MQTT broker."""
    def __init__(self):
        self.client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=settings.mqtt_client_id,
            protocol=mqtt.MQTTv311,
        )
        if settings.mqtt_username:
            self.client.username_pw_set(settings.mqtt_username, settings.mqtt_password or None)
        if settings.mqtt_tls:
            self.client.tls_set()
        self.client.reconnect_delay_set(2, 60)
        self.connected = False
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self._alarm_state: dict[str, bool] = {}
        # Last state observed per entity, used to avoid repeating unchanged
        # values during periodic cloud-shadow polling.
        self._debug_entity_state: dict[str, dict[str, Any]] = {}
        self._debug_online_state: dict[str, bool | None] = {}

    def _topic(self, suffix: str) -> str:
        return f"{settings.mqtt_prefix}/{suffix.lstrip('/')}"

    def _on_connect(self, client, userdata, flags, reason_code, properties):
        self.connected = reason_code == 0
        if self.connected:
            _LOG.info("Connected to output MQTT broker %s:%s", settings.mqtt_host, settings.mqtt_port)
            self.publish("status", {"online": True}, retain=True)

    def _on_disconnect(self, client, userdata, disconnect_flags, reason_code, properties):
        self.connected = False
        _LOG.warning("Output MQTT disconnected: %s", reason_code)

    def start(self):
        self.client.connect(settings.mqtt_host, settings.mqtt_port, keepalive=60)
        self.client.loop_start()

    def stop(self):
        try:
            self.publish("status", {"online": False}, retain=True)
            self.client.loop_stop()
            self.client.disconnect()
        except Exception:
            _LOG.exception("Error stopping output MQTT")

    def publish(self, suffix: str, payload: Any, retain: bool = False):
        body = payload if isinstance(payload, str) else json.dumps(
            json_safe(payload), ensure_ascii=False, separators=(",", ":"), default=str
        )
        info = self.client.publish(self._topic(suffix), body, qos=1, retain=retain)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            _LOG.debug("MQTT publish returned rc=%s for %s", info.rc, self._topic(suffix))

    def publish_entity(self, house_id: str, station, entity, kind: str):
        serial = getattr(entity, "sn", None) or getattr(entity, "entity_id", None) or "unknown"
        entity_id = slug(serial)
        base = f"houses/{slug(house_id)}/devices/{entity_id}"
        data = json_safe(getattr(entity, "data", {}) or {})
        online = getattr(entity, "online", None)
        debug_key = f"{house_id}:{kind}:{serial}"
        previous_online = self._debug_online_state.get(debug_key)
        if settings.debug and online is not None and online != previous_online:
            if online:
                _LOG.debug("X-Sense device ONLINE: %s (%s, %s)", getattr(entity, "name", None) or serial, serial, getattr(entity, "type", None))
            else:
                _LOG.debug("X-Sense device OFFLINE: %s (%s, %s)", getattr(entity, "name", None) or serial, serial, getattr(entity, "type", None))
        if online is not None:
            self._debug_online_state[debug_key] = online

        previous_data = self._debug_entity_state.get(debug_key, {})
        if settings.debug and online is True:
            for field, value in scalars(data):
                if field not in previous_data or previous_data[field] != value:
                    _LOG.debug(
                        "X-Sense update: %s (%s) %s = %r",
                        getattr(entity, "name", None) or serial, serial, field, value,
                    )
        self._debug_entity_state[debug_key] = dict(scalars(data))

        record = {
            "id": str(getattr(entity, "entity_id", "") or serial),
            "serial": str(serial),
            "name": getattr(entity, "name", None),
            "model": getattr(entity, "type", None),
            "kind": kind,
            "online": online,
            "state": data,
        }
        self.publish(f"{base}/availability", "online" if online is not False else "offline", retain=True)
        self.publish(f"{base}/state", record, retain=True)

        for key, value in scalars(data):
            self.publish(f"{base}/sensors/{slug(key.replace('.', '_'))}", {
                "value": value, "field": key, "device": record["name"],
                "serial": str(serial), "model": record["model"],
            }, retain=True)

            active = alarm_bool(key, value)
            if active is None:
                continue
            alarm_key = f"{house_id}:{serial}:{key}"
            previous = self._alarm_state.get(alarm_key)
            self._alarm_state[alarm_key] = active
            self.publish(f"{base}/alarms/{slug(key)}", {
                "active": active, "field": key, "timestamp": int(time.time())
            }, retain=True)
            if active and previous is not True:
                self.publish("events/alarm", {
                    "house_id": house_id, "device_id": str(serial),
                    "device": record["name"], "model": record["model"],
                    "alarm": key, "active": True, "timestamp": int(time.time()),
                    "state": data,
                }, retain=False)

    def publish_alarm_event(self, house_id: str | None, topic: str, payload: dict):
        self.publish("events/alarm", {
            "house_id": house_id,
            "source_topic": topic,
            "timestamp": int(time.time()),
            "event": json_safe(payload),
        }, retain=False)
