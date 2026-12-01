import os
from dataclasses import dataclass


def _int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


def _bool(name: str, default: bool = False) -> bool:
    return os.getenv(name, str(default)).strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    xsense_username: str = os.getenv("XSENSE_USERNAME", "")
    xsense_password: str = os.getenv("XSENSE_PASSWORD", "")
    mqtt_host: str = os.getenv("MQTT_HOST", "127.0.0.1")
    mqtt_port: int = _int("MQTT_PORT", 1883)
    mqtt_username: str = os.getenv("MQTT_USERNAME", "")
    mqtt_password: str = os.getenv("MQTT_PASSWORD", "")
    mqtt_tls: bool = _bool("MQTT_TLS")
    mqtt_prefix: str = os.getenv("MQTT_TOPIC_PREFIX", "xsense").strip("/")
    mqtt_client_id: str = os.getenv("MQTT_CLIENT_ID", "xsense-docker")
    poll_interval: int = max(60, _int("POLL_INTERVAL", 300))
    log_level: str = os.getenv("LOG_LEVEL", "INFO").upper()
    debug: bool = _bool("DEBUG")


settings = Settings()
