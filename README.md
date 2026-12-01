# X-Sense MQTT Docker bridge — source v1.6.7

This project is built from the `xsense/python_xsense/` package in the uploaded
repository archive. It retains the repository's AWS SigV4 signer, Cognito
authentication, house/station/device models, shadow parser, event parser and
X-Sense MQTT helper. Home Assistant entity/config-flow/frontend code is not
included.

## What it does

- Logs in to X-Sense using the bundled `AsyncXSense` client.
- Discovers houses, stations and child devices.
- Opens the X-Sense AWS IoT MQTT-over-WebSockets connection per house using
  the repository's signed URL helper.
- Subscribes to the bundled helper's live-update topics (house events,
  house shadow wildcard, station shadow wildcards and presence).
- Applies incoming shadow reports with the bundled `parse_get_state` model
  parser.
- Publishes retained station/device state and scalar sensor values to your
  own MQTT broker.
- Publishes retained alarm flags and non-retained alarm transition events.
- Refreshes cloud shadows periodically to recover missed state.

This bridge uses the v1.6.7 library's `MQTTHelper` directly. The large
Home-Assistant-specific MQTT socket/event-loop adapter (`xsense/mqtt.py`) is
not carried over; it is replaced with Paho's normal threaded loop and
reconnection supervisor. The actual X-Sense signing, WebSocket path creation,
topics, message parsing and station/device parsing remain from v1.6.7.

## Requirements

- Docker Engine + Docker Compose plugin
- X-Sense account with devices
- A separate MQTT broker reachable from the container

The container does not start Mosquitto. Point it at your existing broker.

## Install

```sh
unzip xsense-docker-1.6.7.zip
cd xsense-docker-1.6.7
cp .env.example .env
# Edit XSENSE_USERNAME, XSENSE_PASSWORD and MQTT_* values
docker compose up -d --build
docker compose logs -f xsense
```

## Output topics

Default prefix is `xsense`.

| Topic | Description |
|---|---|
| `xsense/status` | Bridge online JSON (retained) |
| `xsense/houses/<house>/devices/<serial>/availability` | online/offline |
| `xsense/houses/<house>/devices/<serial>/state` | complete normalized station/device state |
| `xsense/houses/<house>/devices/<serial>/sensors/<field>` | scalar values as JSON |
| `xsense/houses/<house>/devices/<serial>/alarms/<field>` | retained active/inactive flag |
| `xsense/events/alarm` | non-retained alarm transition or X-Sense alarm event |

State values are JSON to preserve value types and include device metadata.
The bridge intentionally publishes all scalar fields under `sensors/`; the
`alarms/` namespace is an additional view of fields whose names indicate alarm,
activation, trigger, leak, smoke, fire, tamper, emergency, SOS or gas state.

# X-Sense account
XSENSE_USERNAME=your_xsense_email@example.com
XSENSE_PASSWORD=replace_with_password

# Output MQTT broker (Mosquitto / EMQX / etc.)
MQTT_HOST=192.168.1.10
MQTT_PORT=1883
MQTT_USERNAME=
MQTT_PASSWORD=
MQTT_TLS=false
MQTT_CLIENT_ID=xsense-docker
MQTT_TOPIC_PREFIX=xsense

# Periodic cloud shadow refresh / recovery (seconds; minimum 60)
POLL_INTERVAL=300
LOG_LEVEL=INFO
# Log device online/offline transitions and changed values (true/false)
DEBUG=false
deb@debian:/home/containers/xsense2mqtt2$ cat README.md

## Notes

- `POLL_INTERVAL` defaults to 300 seconds and is clamped to at least 60.
- `DEBUG=false` by default. Set `DEBUG=true` in `.env` to log device online/offline
  transitions and newly received/changed scalar values. Unchanged values from
  repeated polling responses are not logged. Device state details are logged
  only while the device is reported online.
- `LOG_LEVEL` controls Python logging verbosity; keep it at `INFO` to avoid
  unrelated library debug output. The `DEBUG` option enables only the bridge's
  device-activity messages at debug level.
- Real-time updates come from X-Sense MQTT shadow/event topics. Periodic
  cloud-shadow reads are recovery/resynchronization, not the primary feed.
- The X-Sense cloud broker uses temporary AWS credentials and signed WebSocket
  URLs. The v1.6.7 helper generates these; this project refreshes credentials
  and the signed URL when a house MQTT connection drops.
- Do not expose your output MQTT broker to the public internet. Use broker
  authentication and TLS where appropriate.
- X-Sense cloud protocols can change independently of this project. Validate
  login, subscriptions and actual detector reports with your account.

## Troubleshooting

```sh
docker compose logs -f xsense
docker compose restart xsense
```

If output topics do not appear, first confirm the output broker is reachable
from the container and that its ACL permits the configured client to publish.
If X-Sense MQTT does not connect, check credentials, system clock/NTP, DNS,
outbound TCP 443, and logs for AWS IoT connection failures.

## Source

Bundled source: `custom_components/xsense/python_xsense/` from the uploaded
v1.6.7 archive. The original manifest declares v1.6.7 and dependencies
`boto3`, `botocore`, `pycognito`, and `paho-mqtt`; this Docker project also
declares the runtime HTTP dependencies `aiohttp` and `requests`.