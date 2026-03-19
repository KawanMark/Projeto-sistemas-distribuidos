import datetime
import os
import time

import msgpack
import zmq


def now_iso():
    return datetime.datetime.now(datetime.UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def mk_request(action, client_id, **kwargs):
    req = {
        "version": 1,
        "type": "request",
        "action": action,
        "timestamp": now_iso(),
        "client_id": client_id,
    }
    req.update(kwargs)
    return req


def send_recv(sock, req, client_id):
    print(f"[CLIENT:{client_id}] SEND {req}", flush=True)
    sock.send(msgpack.packb(req, use_bin_type=True))
    rep = msgpack.unpackb(sock.recv(), raw=False)
    print(f"[CLIENT:{client_id}] RECV {rep}", flush=True)
    return rep


def main():
    client_id = os.getenv("CLIENT_ID", "client_py_1")
    username = os.getenv("USERNAME", "bot_python")
    addr = os.getenv("REQUEST_ADDR", "tcp://broker:5555")
    channel = os.getenv("CHANNEL_TO_CREATE", "dev")

    # Wait for servers to connect to the broker
    time.sleep(3)

    ctx = zmq.Context()
    sock = ctx.socket(zmq.REQ)
    sock.connect(addr)
    print(f"[CLIENT:{client_id}] connected={addr}", flush=True)

    # Login (retry on error)
    logged = False
    for i in range(1, 6):
        rep = send_recv(sock, mk_request("login", client_id, username=username), client_id)
        if rep.get("status") == "ok":
            logged = True
            break
        print(f"[CLIENT:{client_id}] login retry={i}", flush=True)
        time.sleep(0.5)

    if not logged:
        print(f"[CLIENT:{client_id}] login failed after 5 attempts", flush=True)
        return

    # List channels
    rep_list = send_recv(sock, mk_request("list_channels", client_id), client_id)
    channels = rep_list.get("channels", []) if rep_list.get("status") == "ok" else []

    # Create channel if it doesn't exist
    if channel in channels:
        print(f"[CLIENT:{client_id}] channel '{channel}' already exists", flush=True)
    else:
        send_recv(sock, mk_request("create_channel", client_id, channel=channel), client_id)

    print(f"[CLIENT:{client_id}] done", flush=True)


if __name__ == "__main__":
    main()
