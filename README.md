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
- **Disconnection simulation:** instead of `tc`/`netem`/`iptables` (which
  need root/NET_ADMIN), a Python TCP relay (`shim/relay.py`) sits between
  the Gateway and the Broker. It can sever the link, restore it, or inject
  packet loss / delay, all via a plain control socket
  (`python -m shim.control sever|restore|loss N|delay MS|status`).
- **Sensor -> Gateway link:** raw TCP sockets with newline-delimited JSON
  (not MQTT), per the architecture diagram's distinction between the
  "stable" sensor-to-gateway leg and the unstable Gateway-to-Broker leg
  under test.

## Broker: Eclipse Mosquitto

The project uses **real Eclipse Mosquitto**, per the submitted report. On
Windows it installs via winget without needing a manual admin installer run:

```
winget install --id EclipseFoundation.Mosquitto
```

This registers Mosquitto as an always-on Windows service listening on
`127.0.0.1:1883` with anonymous access allowed — exactly what
`common/config.py` (`BROKER_HOST`/`BROKER_PORT`) expects. Check it's running
with `Get-Service mosquitto` (PowerShell) or `services.msc`. `run_all.py`
does a reachability preflight check against port 1883 before starting
anything else and fails fast with instructions if the broker isn't up.

If Mosquitto isn't installed/running (e.g. a teammate's machine, or the lab
PC), fall back to the pip-installable pure-Python broker (same MQTT wire
protocol, zero code changes needed elsewhere):

```
python -m broker.amqtt_broker
```

`broker/mosquitto.conf` is also provided if you want to run Mosquitto
directly instead of via the service (`mosquitto -c broker/mosquitto.conf`).

## Running it

```
python -m venv .venv
.venv\Scripts\activate          # Windows
pip install -r requirements.txt

python run_all.py               # checks broker, then starts shim, server+dashboard, gateway, 4 sensors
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
- `tests/` — automated tests (see below)

## Tests

Run from the project folder with the virtual environment active. The
integration tests start their **own** broker, ports and temporary databases, so
they do not touch a running Mosquitto, a running `run_all.py`, or your `data/`
folder. Each prints a results table and a PASS/FAIL list, and saves a CSV to
`results/` (handy for the report's graphs).

| Command | What it checks | Time |
|---|---|---|
| `python -m tests.test_gap_resolution` | Unit test: late-arriving messages clear their "missing" entries; truly lost ones stay flagged | seconds |
| `python -m tests.test_priority_replay` | Scenario 3: FIFO vs priority replay of 240 routine + 5 alert messages after an outage | ~1 min |
| `python -m tests.test_disconnect_recovery` | Scenario 2: 30 s and 60 s outage, no buffering vs SQLite buffering (delivery %, missing, duplicates, recovery time) | ~6 min |
| `python -m tests.test_qos_comparison` | Scenario 1: QoS 0 / 1 / 2 at 10% and 20% loss with 100 ms delay | ~10 min |

Useful options: `--duration 30` (disconnect test, repeatable);
`--qos 1 --loss 20 --trials 3` (QoS test; packet loss is random, so average a
few trials). Set `KEEP_TEST_DATA=1` to keep each run's logs and databases for
debugging.

The server now removes a sequence number from the "missing" list when it turns
up late (for example routine readings arriving after alerts that jumped the
replay queue), so "missing" only shows numbers that are genuinely absent. The
dashboard API also reports `gaps_filled`.

Sensors raise a random alert on about 5% of readings; tune it with
`SENSOR_ALERT_PROBABILITY` in `common/config.py`.
