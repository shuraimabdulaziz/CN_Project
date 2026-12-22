# IoT Messaging System with Disconnection Recovery

Group 15, EE 347 Computer Networks, Fall 2026, BSCS-15 B

- Shuraim Abdul Aziz, 546636
- Khawaja Hussain Ahmed, 551806
- Zohaib Ali, 548200

Four simulated sensors send readings to an edge gateway. The gateway saves every reading to disk and publishes it over MQTT to a central server with a live dashboard. When the link between the gateway and the broker goes down, readings wait on disk. When it comes back they are sent again, urgent alerts first, and the server drops any repeats.

```
sensors --TCP--> gateway --MQTT--> shim --MQTT--> broker --MQTT--> server + dashboard
```

The shim is a small relay we wrote to break the link on purpose.

## Prerequisites

- Windows 10 or 11. The code is plain Python, but we only tested it on Windows.
- Python 3.11. We tested with 3.11.16, and newer versions have not been tried.
- An MQTT broker. Use Eclipse Mosquitto, or the amqtt broker that is installed with the Python packages.
- These ports free on your machine: 1883, 5000, 9100, 18830 and 18831

## Installation

```
git clone https://github.com/shuraimabdulaziz/CN_Project.git
cd CN_Project
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

To use Mosquitto, install it once:

```
winget install --id EclipseFoundation.Mosquitto
```

It runs as a Windows service on port 1883. Check it with `Get-Service mosquitto` in PowerShell.

If you cannot install Mosquitto, open a second terminal, activate the same environment and leave this running:

```
python -m broker.amqtt_broker
```

## Running the system

```
python run_all.py
```

This checks that the broker is reachable, then starts the shim, the server with the dashboard, the gateway and the four sensors. Open http://127.0.0.1:5000 to see the dashboard. Press Ctrl+C to stop everything.

Readings are kept in the `data` folder between runs. Sensors start counting from 1 every time, so delete `data` before a new run. Otherwise the server treats the new readings as repeats of the old ones and drops them.

## Example: break the link and watch it recover

With the system running, open another terminal in the project folder, activate the environment and run:

```
python -m shim.control sever
```

It prints `OK severed`. The gateway prints a line like this, and the dashboard stops updating:

```
[gateway] disconnected from broker (rc=Unspecified error); buffering locally
```

Wait about 30 seconds, then bring the link back:

```
python -m shim.control restore
```

The saved readings arrive within a few seconds. On the dashboard, the missing count goes back to 0 and the gaps filled count goes up.

Other commands:

| Command | Effect |
|---|---|
| `python -m shim.control delay 150` | Adds 150 ms in each direction |
| `python -m shim.control loss 20` | Drops 20 percent of the data chunks |
| `python -m shim.control status` | Shows the current state |

Use `delay 0` and `loss 0` to go back to normal.

## Configuration

All settings are in `common/config.py`. These are the ones you are most likely to change:

| Setting | Default | Meaning |
|---|---|---|
| `BROKER_HOST`, `BROKER_PORT` | 127.0.0.1, 1883 | Where the broker runs |
| `GATEWAY_KEEPALIVE_SEC` | 5 | MQTT keep-alive of the gateway |
| `GATEWAY_ACK_TIMEOUT_SEC` | 10 | Reconnect and resend if an acknowledgement is this late |
| `GATEWAY_PUBLISH_QOS` | 1 | QoS used by the gateway |
| `DELAYED_THRESHOLD_MS` | 2000 | Readings older than this on arrival are marked delayed |
| `SENSOR_NORMAL_INTERVAL_SEC` | 1 | Time between readings |
| `SENSOR_SLOW_INTERVAL_SEC` | 5 | Time between routine readings in slow mode |
| `SENSOR_ALERT_PROBABILITY` | 0.05 | Chance that a reading is an alert |
| `GATEWAY_ADAPTIVE_BACKLOG_THRESHOLD` | 50 | Waiting readings that trigger slow mode |
| `GATEWAY_ADAPTIVE_RTT_MS` | 500 | Average acknowledgement time that triggers slow mode |

## Running the experiments

Run these from the project folder with the environment active. Each test starts its own amqtt broker on separate ports with a temporary database, so it does not touch a running system or your `data` folder. Results are saved as CSV files in `results`.

| Command | What it measures | Time |
|---|---|---|
| `python -m tests.test_baseline` | Clean link, with and without buffering | about 1.5 min |
| `python -m tests.test_disconnect_recovery` | 30 s and 60 s outage, with and without buffering | about 6 min |
| `python -m tests.test_priority_replay` | Alert waiting time, arrival order against priority order | about 1 min |
| `python -m tests.test_qos_comparison --trials 3` | QoS 0, 1 and 2 at 0, 10 and 20 percent loss with 100 ms delay | about 40 min |
| `python -m tests.test_gap_resolution` | Unit test of the missing reading logic | seconds |

Then draw the graphs:

```
python -m tests.plot_results
```

Loss is random, so the QoS numbers change a little on every run. For a quick check of one case, use for example `--qos 1 --loss 20`. Set the environment variable `KEEP_TEST_DATA=1` to keep the logs and databases of each test.

`results/live_run` holds the logs and a packet capture of one full session with the real sensors. Open `mqtt_capture.pcap` in Wireshark. Port 18830 is not a standard MQTT port, so use Decode As and choose MQTT for it.

## Project layout

| Folder | Contents |
|---|---|
| `common` | Settings and message format |
| `sensors` | The four simulated sensors |
| `gateway` | Edge gateway and its SQLite buffer |
| `shim` | Relay that cuts, delays or damages the link |
| `broker` | amqtt broker script and a Mosquitto config file |
| `server` | MQTT subscriber, duplicate filter, missing and delayed checks |
| `dashboard` | Flask dashboard, which also starts the server |
| `tests` | Experiments and graph script |
| `results` | CSV files, graphs and logs from our runs |

## External components

These parts come from other projects.

| Component | Used for |
|---|---|
| Eclipse Mosquitto | MQTT broker for the demo |
| amqtt | MQTT broker for the automated tests |
| paho-mqtt | MQTT client in the gateway and server |
| Flask | Web server for the dashboard |
| SQLite, through Python's sqlite3 module | Storage in the gateway and server |
| matplotlib | Graphs |

No outside dataset is used. The sensors generate all readings.

## Changes from Submission 1

- Everything runs as Python processes on one machine instead of Docker containers.
- The link is broken by our shim instead of tc, netem and iptables, because those need Linux and root access.
- Sensors talk to the gateway over plain TCP with one JSON object per line. The slow mode command goes back over the same connection.

## Known limitations

- The loss mode of the shim is not the same as real packet loss. On a real network TCP resends a lost packet. The shim removes data after TCP has delivered it, so an MQTT message or acknowledgement disappears, and sometimes the connection breaks. Read the QoS results as an unreliable link test.
- Everything runs on one computer, so all timestamps come from the same clock.
- The gateway checks its buffer every 0.5 seconds, which adds a small delay even on a good link.
- A missing reading is only noticed when a later one from the same sensor arrives.
- Acknowledged readings are never deleted from the gateway database, so it keeps growing.
- There is no encryption or login. The broker accepts any client from the same machine.
