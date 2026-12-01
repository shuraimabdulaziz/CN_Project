"""Flask dashboard. Starts the Central Server's MQTT subscriber on a
background thread, then serves live state (sensor values, alerts, missing
sequence numbers, delayed messages, duplicate count) from the same
in-process ServerStorage instance, plus a JSON endpoint for live polling.
"""

import sys

sys.path.insert(0, ".")

from flask import Flask, jsonify, render_template

from common.config import SERVER_DASHBOARD_PORT, SERVER_HOST
from server.main import start_mqtt_background, storage

app = Flask(__name__)


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/state")
def api_state():
    return jsonify(
        {
            "stats": storage.stats(),
            "latest": storage.latest_per_sensor(),
            "alerts": storage.recent_alerts(),
            "missing": storage.missing_gaps(),
            "delayed": storage.delayed_messages(),
        }
    )


if __name__ == "__main__":
    start_mqtt_background()
    app.run(host=SERVER_HOST, port=SERVER_DASHBOARD_PORT, debug=False)
