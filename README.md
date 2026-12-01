# IoT Messaging System with Disconnection Recovery

Group 15 — EE 347 Computer Networks, Fall 2026.

Three-tier system: simulated sensors -> Edge Gateway (SQLite store-and-forward,
priority replay) -> MQTT Broker -> Central Server (dedup, gap detection, delay
detection) -> Flask dashboard.

## Deviations from the Submission 1 report

These were necessary because the dev/lab machines don't have admin/root
access, and should be flagged to the TA:

- **No Docker.** Everything runs as plain Python processes on one host. The
  code has no Docker-specific assumptions, so containers can be added later
  (one Dockerfile per component + a compose file) without changing any logic.
- **Broker:** defaults to `amqtt` (pure-Python, pip-installable, same MQTT
  wire protocol) instead of Eclipse Mosquitto, since installing Mosquitto on
  Windows needs an admin installer. If Mosquitto is available on your
  machine, swap it in with zero code changes — see `broker/mosquitto.conf`.
- **Disconnection simulation:** instead of `tc`/`netem`/`iptables` (which
  need root/NET_ADMIN), a Python TCP relay (`shim/relay.py`) sits between
  the Gateway and the Broker. It can sever the link, restore it, or inject
  packet loss / delay, all via a plain control socket
  (`python -m shim.control sever|restore|loss N|delay MS|status`).
- **Sensor -> Gateway link:** raw TCP sockets with newline-delimited JSON
  (not MQTT), per the architecture diagram's distinction between the
  "stable" sensor-to-gateway leg and the unstable Gateway-to-Broker leg
  under test.

## Running it

```
python -m venv .venv
.venv\Scripts\activate          # Windows
pip install -r requirements.txt

python run_all.py               # starts broker, shim, server+dashboard, gateway, 4 sensors
```

Dashboard: http://127.0.0.1:5000

Simulate a disconnection while everything is running:

```
python -m shim.control sever      # drop the Gateway<->Broker link
python -m shim.control restore    # bring it back; gateway replays buffered messages
python -m shim.control loss 20    # 20% packet loss instead of a hard outage
python -m shim.control delay 150  # add 150ms latency
python -m shim.control status
```

## Layout

- `common/` — shared config, message schema
- `sensors/` — 4 simulated sensors (temperature, pressure, gas, vibration)
- `gateway/` — Edge Gateway: TCP ingest, SQLite buffer, MQTT publish + replay
- `shim/` — disconnect-simulation TCP relay
- `broker/` — amqtt broker entrypoint + mosquitto.conf alternative
- `server/` — Central Server: MQTT subscribe, dedup, gap/delay detection
- `dashboard/` — Flask live dashboard (runs the server in-process)
- `tests/` — disconnection / QoS test scripts
