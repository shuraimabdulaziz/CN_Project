# DRAFT: real packet loss with WSL + tc/netem, and Wireshark captures

Not part of the main setup. The shim's `loss` mode breaks connections rather
than dropping packets (see README, Known limitations). This draft runs the
QoS comparison with real packet loss for a recorded demo, and covers packet
captures. Needs admin rights once, to install WSL.

## 1. Install WSL (admin PowerShell, then restart)

```powershell
wsl --install
```

## 2. Set up the project inside Ubuntu

```
sudo apt update && sudo apt install -y python3-venv iproute2 tshark
git clone https://github.com/shuraimabdulaziz/CN_Project.git && cd CN_Project
python3 -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt
```

## 3. Add real loss only on the gateway's link

The gateway talks to the broker through the shim on port 18830, so loss is
applied only to that port; the sensor and server links stay clean.

```
sudo tc qdisc add dev lo root handle 1: prio
sudo tc qdisc add dev lo parent 1:3 handle 30: netem loss 10% delay 100ms
sudo tc filter add dev lo parent 1:0 protocol ip u32 match ip dport 18830 0xffff flowid 1:3
sudo tc filter add dev lo parent 1:0 protocol ip u32 match ip sport 18830 0xffff flowid 1:3
```

If the second command fails with "Unknown qdisc", this WSL kernel lacks
netem and this draft cannot be used as is.

Remove it afterwards:

```
sudo tc qdisc del dev lo root
```

## 4. Run and record

```
python -m broker.amqtt_broker &
python run_all.py
```

Leave the shim in normal mode (no `loss` command): the loss now comes from
Linux. Expected result: close to 100% delivery at every QoS level with
higher latency, because TCP retransmits lost packets. QoS differences appear
when the connection breaks (`python -m shim.control sever`).

## 5. Packet capture (MQTT retries, `mqtt.dup == 1`)

Inside WSL:

```
sudo tshark -i lo -f "tcp port 1883 or tcp port 18830" -w mqtt.pcapng
```

On Windows instead: Wireshark with Npcap, capture on
"Adapter for loopback traffic capture", filter `tcp.port == 18830`.

Open the file in Wireshark and filter `mqtt.dup == 1` after a
`sever`/`restore` to show QoS 1 retransmissions, or `mqtt.msgtype == 4`
to show PUBACKs.
