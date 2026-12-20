"""Central Server: subscribes to all sensor topics on the broker, applies
deduplication / missing-sequence / delay detection, and stores results for
the dashboard to read.

Connects straight to the broker (BROKER_HOST:BROKER_PORT) -- the project's
assumption is that disconnection happens only on the Gateway<->Broker leg,
so the server's link to the broker is not routed through the shim.
"""

import json
import sys
import time

sys.path.insert(0, ".")

import paho.mqtt.client as mqtt

from common.config import (
    ALERT_TOPIC_WILDCARD,
    BROKER_HOST,
    BROKER_PORT,
    SERVER_SUBSCRIBE_QOS,
    TELEMETRY_TOPIC_WILDCARD,
    ensure_dirs,
)
from common.messages import now_ms
from server.storage import ServerStorage

ensure_dirs()
storage = ServerStorage()


def on_connect(client, userdata, flags, rc, properties):
    if not rc.is_failure:
        print("[server] connected to broker")
        client.subscribe([(TELEMETRY_TOPIC_WILDCARD, SERVER_SUBSCRIBE_QOS), (ALERT_TOPIC_WILDCARD, SERVER_SUBSCRIBE_QOS)])
    else:
        print(f"[server] broker connect failed rc={rc}")


def on_message(client, userdata, msg):
    try:
        payload = json.loads(msg.payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        print(f"[server] dropped unparseable message on {msg.topic}")
        return

    received_at = now_ms()
    result = storage.ingest(payload, received_at)

    if result["status"] == "duplicate":
        print(f"[server] DUPLICATE {payload['sensor_id']} seq={payload['seq_num']} (dropped)")
        return

    tag = "ALERT" if payload["msg_type"] == "ALERT" else "routine"
    extra = ""
    if result["missing"]:
        extra += f" missing={result['missing']}"
    if result["filled_gap"]:
        extra += " (late arrival, gap filled)"
    if result["delayed"]:
        extra += " DELAYED"
    print(f"[server] {tag} {payload['sensor_id']} seq={payload['seq_num']} value={payload['value']}{extra}")


def start_mqtt_background():
    """Connects to the broker and runs the MQTT network loop on a background
    thread, leaving the main thread free to run the Flask dashboard."""
    ensure_dirs()
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="central-server", clean_session=False)
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(BROKER_HOST, BROKER_PORT, keepalive=10)
    client.loop_start()
    return client


def main():
    client = start_mqtt_background()
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        client.loop_stop()


if __name__ == "__main__":
    main()
