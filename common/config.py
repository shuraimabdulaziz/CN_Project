"""Shared configuration for all components of the IoT messaging system.

Single source of truth for ports, topics, paths, and tunable thresholds so
sensors / gateway / shim / server / dashboard agree without duplicating
constants.
"""

import os

# Normal runs never set any of these environment variables, so everything
# behaves exactly as before. The tests (tests/harness.py) set them to start
# isolated copies of the whole system: separate ports, a throw-away data
# folder, and a chosen QoS / replay order.
IOT_PORT_OFFSET = int(os.environ.get("IOT_PORT_OFFSET", "0"))

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.environ.get("IOT_DATA_DIR") or os.path.join(PROJECT_ROOT, "data")
LOG_DIR = os.path.join(PROJECT_ROOT, "logs")

# --- Sensor -> Gateway link (raw TCP, newline-delimited JSON) ---
GATEWAY_HOST = "127.0.0.1"
GATEWAY_SENSOR_PORT = 9100 + IOT_PORT_OFFSET  # sensors connect here

# --- Gateway -> Broker link (MQTT), routed through the disconnect shim ---
# Real target is BROKER_HOST:BROKER_PORT. The gateway always connects to
# SHIM_HOST:SHIM_PORT, which transparently relays to the broker unless the
# shim has been told to simulate a disconnection.
BROKER_HOST = "127.0.0.1"
BROKER_PORT = 1883 + IOT_PORT_OFFSET

SHIM_HOST = "127.0.0.1"
SHIM_PORT = 18830 + IOT_PORT_OFFSET          # gateway's MQTT connection target
SHIM_CONTROL_PORT = 18831 + IOT_PORT_OFFSET  # control socket for sever/restore/drop/delay commands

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
GATEWAY_PUBLISH_QOS = int(os.environ.get("GATEWAY_PUBLISH_QOS", "1"))

# QoS the central server asks for when subscribing. The broker delivers at the
# LOWER of publish QoS and subscribe QoS, so the QoS comparison test sets both.
SERVER_SUBSCRIBE_QOS = int(os.environ.get("SERVER_SUBSCRIBE_QOS", "1"))

# --- Gateway replay order after an outage ---
# "priority": alerts first, then routine, oldest first (the real behaviour).
# "fifo":     strict arrival order. Only used by the tests, to measure how much
#             the priority queue actually helps.
GATEWAY_REPLAY_MODE = os.environ.get("GATEWAY_REPLAY_MODE", "priority")

# --- Sensor behavior ---
SENSOR_NORMAL_INTERVAL_SEC = 1.0
SENSOR_SLOW_INTERVAL_SEC = 5.0  # adaptive rate control (optional extension)

# Chance that any single reading is an abnormal spike above the alert
# threshold. 0.05 = about 1 alert per 20 readings per sensor (~every 20 s at
# 1 reading/sec). Set to 0 to turn random alerts off.
SENSOR_ALERT_PROBABILITY = 0.05

SENSOR_DEFS = {
    "sensor_temp_01": {"metric": "temperature_c", "base": 25.0, "jitter": 2.0, "alert_threshold": 40.0},
    "sensor_pressure_01": {"metric": "pressure_kpa", "base": 101.0, "jitter": 3.0, "alert_threshold": 115.0},
    "sensor_gas_01": {"metric": "gas_ppm", "base": 50.0, "jitter": 10.0, "alert_threshold": 150.0},
    "sensor_vibration_01": {"metric": "vibration_mm_s", "base": 2.0, "jitter": 0.5, "alert_threshold": 8.0},
}

# --- Gateway buffering ---
GATEWAY_DB_PATH = os.path.join(DATA_DIR, "gateway.db")
GATEWAY_ADAPTIVE_BACKLOG_THRESHOLD = 50  # optional extension trigger
# Second trigger: smoothed publish -> PUBACK time above this means the link
# to the broker is congested or slow.
GATEWAY_ADAPTIVE_RTT_MS = 500

# --- Central server ---
SERVER_DB_PATH = os.path.join(DATA_DIR, "server.db")
SERVER_HOST = "127.0.0.1"
SERVER_DASHBOARD_PORT = 5000 + IOT_PORT_OFFSET


def ensure_dirs():
    os.makedirs(DATA_DIR, exist_ok=True)
    os.makedirs(LOG_DIR, exist_ok=True)
