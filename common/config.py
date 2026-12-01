"""Shared configuration for all components of the IoT messaging system.

Single source of truth for ports, topics, paths, and tunable thresholds so
sensors / gateway / shim / server / dashboard agree without duplicating
constants.
"""

import os

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(PROJECT_ROOT, "data")
LOG_DIR = os.path.join(PROJECT_ROOT, "logs")

# --- Sensor -> Gateway link (raw TCP, newline-delimited JSON) ---
GATEWAY_HOST = "127.0.0.1"
GATEWAY_SENSOR_PORT = 9100  # sensors connect here

# --- Gateway -> Broker link (MQTT), routed through the disconnect shim ---
# Real target is BROKER_HOST:BROKER_PORT. The gateway always connects to
# SHIM_HOST:SHIM_PORT, which transparently relays to the broker unless the
# shim has been told to simulate a disconnection.
BROKER_HOST = "127.0.0.1"
BROKER_PORT = 1883

SHIM_HOST = "127.0.0.1"
SHIM_PORT = 18830          # gateway's MQTT connection target
SHIM_CONTROL_PORT = 18831  # control socket for sever/restore/drop/delay commands

GATEWAY_MQTT_CLIENT_ID = "edge-gateway-01"
GATEWAY_KEEPALIVE_SEC = 5

# --- MQTT topics ---
TELEMETRY_TOPIC_PREFIX = "iot/telemetry"   # iot/telemetry/{sensor_id}
ALERT_TOPIC_PREFIX = "iot/alerts"          # iot/alerts/{sensor_id}
TELEMETRY_TOPIC_WILDCARD = "iot/telemetry/#"
ALERT_TOPIC_WILDCARD = "iot/alerts/#"

# --- Message semantics ---
MSG_TYPE_ROUTINE = "ROUTINE"
MSG_TYPE_ALERT = "ALERT"
PRIORITY_ROUTINE = 0
PRIORITY_ALERT = 1

DELAYED_THRESHOLD_MS = 2000

# --- QoS used by the gateway when publishing to the broker ---
GATEWAY_PUBLISH_QOS = 1

# --- Sensor behavior ---
SENSOR_NORMAL_INTERVAL_SEC = 1.0
SENSOR_SLOW_INTERVAL_SEC = 5.0  # adaptive rate control (optional extension)

SENSOR_DEFS = {
    "sensor_temp_01": {"metric": "temperature_c", "base": 25.0, "jitter": 2.0, "alert_threshold": 40.0},
    "sensor_pressure_01": {"metric": "pressure_kpa", "base": 101.0, "jitter": 3.0, "alert_threshold": 115.0},
    "sensor_gas_01": {"metric": "gas_ppm", "base": 50.0, "jitter": 10.0, "alert_threshold": 150.0},
    "sensor_vibration_01": {"metric": "vibration_mm_s", "base": 2.0, "jitter": 0.5, "alert_threshold": 8.0},
}

# --- Gateway buffering ---
GATEWAY_DB_PATH = os.path.join(DATA_DIR, "gateway.db")
GATEWAY_ADAPTIVE_BACKLOG_THRESHOLD = 50  # optional extension trigger

# --- Central server ---
SERVER_DB_PATH = os.path.join(DATA_DIR, "server.db")
SERVER_HOST = "127.0.0.1"
SERVER_DASHBOARD_PORT = 5000


def ensure_dirs():
    os.makedirs(DATA_DIR, exist_ok=True)
    os.makedirs(LOG_DIR, exist_ok=True)
