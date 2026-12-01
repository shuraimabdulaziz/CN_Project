"""Pip-installable MQTT broker (amqtt) used when Eclipse Mosquitto isn't
available (e.g. no admin rights to install it). Same wire protocol, so
paho-mqtt clients (gateway, server) can't tell the difference.

If Mosquitto is available, run that instead:
    mosquitto -c broker/mosquitto.conf
and nothing else in this project needs to change.
"""

import asyncio
import sys

sys.path.insert(0, ".")

from amqtt.broker import Broker

from common.config import BROKER_HOST, BROKER_PORT

BROKER_CONFIG = {
    "listeners": {
        "default": {
            "type": "tcp",
            "bind": f"{BROKER_HOST}:{BROKER_PORT}",
        },
    },
    "sys_interval": 0,
    "auth": {
        "allow-anonymous": True,
    },
}


async def main():
    broker = Broker(BROKER_CONFIG)
    await broker.start()
    print(f"[broker] amqtt broker listening on {BROKER_HOST}:{BROKER_PORT}")
    try:
        await asyncio.Event().wait()
    finally:
        await broker.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
