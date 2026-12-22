"""TCP relay ("shim") sitting between the Gateway and the MQTT Broker.

The gateway always connects to SHIM_HOST:SHIM_PORT, never directly to the
broker. This shim transparently forwards bytes in both directions unless
told otherwise, so it can simulate the unstable WAN link described in the
project spec without needing Docker, iptables, or tc/netem (none of which
are available without admin/root on the lab machines):

  SEVER            - close all active connections and refuse new ones
                      (simulates "gateway disconnected from broker")
  RESTORE          - resume normal forwarding
  LOSS <percent>   - randomly drop forwarded TCP chunks. Not the same as real
                      packet loss, see Known limitations in the README
  DELAY <ms>       - add a fixed delay before forwarding each chunk
  STATUS           - report current mode

Commands arrive one per line on SHIM_CONTROL_PORT, from shim/control.py or
from the tests.
"""

import queue
import random
import socket
import sys
import threading
import time

sys.path.insert(0, ".")

from common.config import BROKER_HOST, BROKER_PORT, SHIM_CONTROL_PORT, SHIM_HOST, SHIM_PORT


class RelayState:
    def __init__(self):
        self.lock = threading.Lock()
        self.severed = False
        self.loss_percent = 0.0
        self.delay_ms = 0
        self.active_conns = []  # (client_sock, broker_sock) pairs to kill on SEVER

    def register(self, client_sock, broker_sock):
        with self.lock:
            self.active_conns.append((client_sock, broker_sock))

    def unregister(self, client_sock, broker_sock):
        with self.lock:
            if (client_sock, broker_sock) in self.active_conns:
                self.active_conns.remove((client_sock, broker_sock))

    def sever(self):
        with self.lock:
            self.severed = True
            conns = list(self.active_conns)
            self.active_conns.clear()
        for client_sock, broker_sock in conns:
            for s in (client_sock, broker_sock):
                try:
                    s.close()
                except OSError:
                    pass
        print("[shim] SEVERED: link is now down")

    def restore(self):
        with self.lock:
            self.severed = False
        print("[shim] RESTORED: link is up")

    def status(self):
        with self.lock:
            return f"severed={self.severed} loss={self.loss_percent}% delay={self.delay_ms}ms conns={len(self.active_conns)}"


STATE = RelayState()


def _close_both(src, dst):
    for s in (src, dst):
        try:
            s.close()
        except OSError:
            pass


def _sender(dst, outbox: "queue.Queue", src):
    """Forwards each chunk once its due time arrives. Chunks wait in
    parallel, like packets in flight on a real link, so DELAY adds latency
    without also capping throughput."""
    try:
        while True:
            item = outbox.get()
            if item is None:
                break
            due, data = item
            wait = due - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            dst.sendall(data)
    except OSError:
        pass
    finally:
        _close_both(src, dst)


def pump(src, dst, state: RelayState, label):
    outbox = queue.Queue()
    sender = threading.Thread(target=_sender, args=(dst, outbox, src), daemon=True)
    sender.start()
    try:
        while True:
            data = src.recv(4096)
            if not data:
                break
            with state.lock:
                if state.severed:
                    break
                loss = state.loss_percent
                delay = state.delay_ms
            if loss and random.random() * 100 < loss:
                continue  # simulate packet loss by silently dropping this chunk
            outbox.put((time.monotonic() + delay / 1000.0, data))
    except OSError:
        pass
    finally:
        outbox.put(None)
        sender.join()
        _close_both(src, dst)


def handle_client(client_sock, state: RelayState):
    with state.lock:
        if state.severed:
            client_sock.close()
            return
    try:
        broker_sock = socket.create_connection((BROKER_HOST, BROKER_PORT), timeout=5)
    except OSError as exc:
        print(f"[shim] cannot reach broker: {exc}")
        client_sock.close()
        return
    # The 5 s limit is only for connecting. Left on, it also cuts any link
    # where the broker has nothing to send for 5 s, such as QoS 0 traffic.
    broker_sock.settimeout(None)

    state.register(client_sock, broker_sock)
    t1 = threading.Thread(target=pump, args=(client_sock, broker_sock, state, "c->b"), daemon=True)
    t2 = threading.Thread(target=pump, args=(broker_sock, client_sock, state, "b->c"), daemon=True)
    t1.start()
    t2.start()
    t1.join()
    t2.join()
    state.unregister(client_sock, broker_sock)


def run_data_listener(state: RelayState):
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((SHIM_HOST, SHIM_PORT))
    srv.listen(16)
    print(f"[shim] relaying {SHIM_HOST}:{SHIM_PORT} -> {BROKER_HOST}:{BROKER_PORT}")
    while True:
        client_sock, addr = srv.accept()
        threading.Thread(target=handle_client, args=(client_sock, state), daemon=True).start()


def run_control_listener(state: RelayState):
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((SHIM_HOST, SHIM_CONTROL_PORT))
    srv.listen(4)
    print(f"[shim] control socket on {SHIM_HOST}:{SHIM_CONTROL_PORT}")
    while True:
        conn, _ = srv.accept()
        threading.Thread(target=handle_control_conn, args=(conn, state), daemon=True).start()


def handle_control_conn(conn, state: RelayState):
    f = conn.makefile("r", encoding="utf-8")
    try:
        for line in f:
            cmd = line.strip().split()
            if not cmd:
                continue
            reply = dispatch(cmd, state)
            conn.sendall((reply + "\n").encode("utf-8"))
    except OSError:
        pass
    finally:
        conn.close()


def dispatch(cmd, state: RelayState) -> str:
    op = cmd[0].upper()
    if op == "SEVER":
        state.sever()
        return "OK severed"
    if op == "RESTORE":
        state.restore()
        return "OK restored"
    if op == "LOSS" and len(cmd) == 2:
        with state.lock:
            state.loss_percent = float(cmd[1])
        return f"OK loss={state.loss_percent}%"
    if op == "DELAY" and len(cmd) == 2:
        with state.lock:
            state.delay_ms = int(cmd[1])
        return f"OK delay={state.delay_ms}ms"
    if op == "STATUS":
        return "OK " + state.status()
    return "ERR unknown command"


if __name__ == "__main__":
    threading.Thread(target=run_control_listener, args=(STATE,), daemon=True).start()
    run_data_listener(STATE)
