from __future__ import annotations
import asyncio
import json
import logging
from typing import Any

from .config import settings
from .publisher import MqttPublisher, json_safe
from .python_xsense import AsyncXSense
from .python_xsense.event_parser import (
    apply_apk_event_aliases,
    is_presence_topic,
    mqtt_identifier_candidates,
    mqtt_reported_data,
    mqtt_topic_kind,
    normalize_self_test_report,
)

_LOG = logging.getLogger(__name__)

class XSenseBridge:
    def __init__(self, output: MqttPublisher):
        self.output = output
        self.xsense: AsyncXSense | None = None
        self._mqtt_helpers = {}
        self._mqtt_connected = {}
        self._mqtt_tasks = {}
        self._stopping = False

    async def start_client(self):
        if not settings.xsense_username or not settings.xsense_password:
            raise RuntimeError("XSENSE_USERNAME and XSENSE_PASSWORD must be set")
        self.xsense = AsyncXSense()
        await self.xsense.init()
        await self.xsense.login(settings.xsense_username, settings.xsense_password)
        await self.xsense.load_all()
        _LOG.info("X-Sense login successful; discovered %d house(s)", len(self.xsense.houses))
        for house in self.xsense.houses.values():
            _LOG.info("House %s: discovered %d station(s)", house.house_id, len(house.stations))
            await self._connect_house_mqtt(house)
        await self.refresh_states()

    async def _connect_house_mqtt(self, house):
        helper = house.mqtt
        helper.set_message_callback(
            lambda topic, payload, h=house: self._on_xsense_message(h, topic, payload)
        )
        client = helper.client
        self._mqtt_helpers[house.house_id] = helper
        self._mqtt_connected[house.house_id] = asyncio.Event()
        loop = asyncio.get_running_loop()

        def on_connect(_client, _userdata, _flags, reason_code, _properties):
            if reason_code == 0:
                _LOG.info("Connected to X-Sense AWS MQTT for house %s", house.house_id)
                helper.subscribe_live_updates()
                loop.call_soon_threadsafe(self._mqtt_connected[house.house_id].set)
            else:
                _LOG.warning("X-Sense MQTT connect rejected for house %s: %s", house.house_id, reason_code)

        def on_disconnect(_client, _userdata, _flags, reason_code, _properties):
            loop.call_soon_threadsafe(self._mqtt_connected[house.house_id].clear)
            _LOG.warning("X-Sense MQTT disconnected for house %s: %s", house.house_id, reason_code)

        client.on_connect = on_connect
        client.on_disconnect = on_disconnect

        signer = await self.xsense.get_mqtt_signer()
        helper.prepare_connection(signer)
        result = await asyncio.to_thread(helper.connect)
        if result != 0:
            raise RuntimeError(f"X-Sense MQTT connect failed for house {house.house_id}: {result}")
        helper.loop_start()
        self._mqtt_tasks[house.house_id] = asyncio.create_task(
            self._mqtt_watchdog(house), name=f"xsense-mqtt-{house.house_id}"
        )

    async def _mqtt_watchdog(self, house):
        """Renew signed websocket URL and AWS credentials after a broken connection."""
        helper = self._mqtt_helpers[house.house_id]
        while not self._stopping:
            await asyncio.sleep(10)
            if helper.client.is_connected():
                continue
            _LOG.warning("X-Sense MQTT offline for house %s; renewing connection", house.house_id)
            try:
                await asyncio.to_thread(helper.loop_stop)
                try:
                    await asyncio.to_thread(helper.disconnect)
                except Exception:
                    pass
                signer = await self.xsense.get_mqtt_signer(force_refresh=True)
                helper.prepare_connection(signer)
                result = await asyncio.to_thread(helper.connect)
                if result == 0:
                    helper.loop_start()
                else:
                    _LOG.warning("X-Sense MQTT reconnect returned %s for house %s", result, house.house_id)
            except asyncio.CancelledError:
                raise
            except Exception:
                _LOG.exception("X-Sense MQTT reconnect failed for house %s", house.house_id)
                await asyncio.sleep(15)

    def _station_for_message(self, house, topic: str, payload: dict, data: Any):
        # Thing-shadow topic: $aws/things/<thing-name>/shadow/name/...
        if topic.startswith("$aws/things/"):
            parts = topic.split("/")
            if len(parts) > 3:
                station = self.xsense.station_by_shadow_name(parts[2])
                if station:
                    return station
        for candidate in mqtt_identifier_candidates(data, payload):
            station = self.xsense.station_by_device_sn(candidate)
            if station:
                return station
        if topic.startswith("@xsense/events/"):
            # House events carry the house ID in the final topic segment.
            topic_house = topic.rsplit("/", 1)[-1]
            if topic_house == str(house.house_id) and len(house.stations) == 1:
                return next(iter(house.stations.values()))
        return None

    def _on_xsense_message(self, house, topic: str, payload: dict):
        if not isinstance(payload, dict):
            return
        if is_presence_topic(topic):
            self.output.publish(
                f"houses/{house.house_id}/presence",
                {"topic": topic, "payload": json_safe(payload)},
                retain=False,
            )
            return

        station_data = mqtt_reported_data(payload)
        station = self._station_for_message(house, topic, payload, station_data)
        if station is None:
            _LOG.debug("Could not associate X-Sense MQTT message topic=%s", topic)
            return

        if isinstance(station_data, dict) and station_data:
            station_data = dict(station_data)
            apply_apk_event_aliases(station_data)
            if any(marker in topic for marker in ("_testup/update", "alarmtestup/update", "selftestup")):
                normalize_self_test_report(station_data)
            try:
                self.xsense.parse_get_state(station, station_data)
            except Exception:
                _LOG.exception("Could not apply X-Sense report for station %s", station.sn)

        self._publish_station(house, station)

        event_topic = topic.startswith("@xsense/events/")
        topic_kind = mqtt_topic_kind(topic)
        event_type = str(payload.get("eventType") or "").lower()
        if event_topic and (
            "alarm" in topic.lower()
            or "alarm" in event_type
            or topic_kind == "house_event"
        ):
            self.output.publish_alarm_event(house.house_id, topic, payload)

    def _publish_station(self, house, station):
        self.output.publish_entity(house.house_id, station, station, "station")
        for device in getattr(station, "devices", {}).values():
            self.output.publish_entity(house.house_id, station, device, "device")

    async def refresh_states(self):
        if not self.xsense:
            return
        for house in self.xsense.houses.values():
            try:
                await self.xsense.get_house_state(house)
            except Exception:
                _LOG.debug("House shadow refresh failed for %s", house.house_id, exc_info=True)
            for station in house.stations.values():
                try:
                    await self.xsense.get_state(station)
                except Exception:
                    _LOG.warning("State refresh failed for station %s", station.sn, exc_info=True)
                try:
                    await self.xsense.get_alarm_state(station)
                except Exception:
                    _LOG.debug("Alarm shadow refresh failed for station %s", station.sn, exc_info=True)
                self._publish_station(house, station)

    async def run(self):
        await self.start_client()
        while not self._stopping:
            await asyncio.sleep(settings.poll_interval)
            await self.refresh_states()

    async def stop(self):
        self._stopping = True
        for task in self._mqtt_tasks.values():
            task.cancel()
        if self._mqtt_tasks:
            await asyncio.gather(*self._mqtt_tasks.values(), return_exceptions=True)
        for helper in self._mqtt_helpers.values():
            try:
                await asyncio.to_thread(helper.loop_stop)
                await asyncio.to_thread(helper.disconnect)
            except Exception:
                _LOG.exception("Error closing X-Sense MQTT helper")
        if self.xsense:
            await self.xsense.close()
            self.xsense = None