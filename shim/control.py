"""CLI + helper function to send commands to the running shim's control socket.

Usage:
    python -m shim.control sever
    python -m shim.control restore
    python -m shim.control loss 20
    python -m shim.control delay 100
    python -m shim.control status
"""

import socket
import sys

sys.path.insert(0, ".")

from common.config import SHIM_CONTROL_PORT, SHIM_HOST


def send_command(*args) -> str:
    line = " ".join(str(a) for a in args)
    with socket.create_connection((SHIM_HOST, SHIM_CONTROL_PORT), timeout=5) as sock:
        sock.sendall((line + "\n").encode("utf-8"))
        return sock.recv(4096).decode("utf-8").strip()


if __name__ == "__main__":
    if len(sys.argv) < 2:
        raise SystemExit("usage: python -m shim.control <sever|restore|loss N|delay MS|status>")
    print(send_command(*sys.argv[1:]))
