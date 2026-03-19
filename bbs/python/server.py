import datetime
import json
import os
import re
import time
from pathlib import Path

import msgpack
import zmq

USERNAME_RE = re.compile(r"^[a-zA-Z0-9_]{3,20}$")
CHANNEL_RE = re.compile(r"^[a-z0-9_-]{2,30}$")


def now_iso():
    return datetime.datetime.now(datetime.UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class Store:
    def __init__(self, data_dir):
        self.data_dir = Path(data_dir)
        self.channels_file = self.data_dir / "channels.txt"
        self.logins_file = self.data_dir / "logins.jsonl"
        self.data_dir.mkdir(parents=True, exist_ok=True)
        if not self.channels_file.exists():
            self.channels_file.write_text("geral\n", encoding="utf-8")

    def list_channels(self):
        lines = self.channels_file.read_text(encoding="utf-8").splitlines()
        return sorted({c.strip() for c in lines if c.strip()})

    def create_channel(self, channel):
        channels = self.list_channels()
        if channel in channels:
            return False, "CHANNEL_ALREADY_EXISTS"
        with self.channels_file.open("a", encoding="utf-8") as f:
            f.write(channel + "\n")
        return True, None

    def append_login(self, username, timestamp):
        with self.logins_file.open("a", encoding="utf-8") as f:
            f.write(json.dumps({"username": username, "timestamp": timestamp}) + "\n")


def mk_response(action, server_id, status, **kwargs):
    rep = {
        "version": 1,
        "type": "response",
        "action": action,
        "timestamp": now_iso(),
        "server_id": server_id,
        "status": status,
    }
    rep.update(kwargs)
    return rep


def handle(req, store, server_id):
    action = req.get("action")
    if action == "login":
        username = str(req.get("username", ""))
        if not USERNAME_RE.match(username):
            return mk_response("login", server_id, "error",
                               error_code="INVALID_USERNAME",
                               error_message="username must match ^[a-zA-Z0-9_]{3,20}$")
        store.append_login(username, now_iso())
        return mk_response("login", server_id, "ok")

    if action == "list_channels":
        return mk_response("list_channels", server_id, "ok", channels=store.list_channels())

    if action == "create_channel":
        channel = str(req.get("channel", ""))
        if not CHANNEL_RE.match(channel):
            return mk_response("create_channel", server_id, "error",
                               error_code="INVALID_CHANNEL_NAME",
                               error_message="channel must match ^[a-z0-9_-]{2,30}$")
        ok, err = store.create_channel(channel)
        if not ok:
            return mk_response("create_channel", server_id, "error",
                               error_code=err,
                               error_message="channel already exists")
        return mk_response("create_channel", server_id, "ok")

    return mk_response(str(action), server_id, "error",
                       error_code="UNKNOWN_ACTION",
                       error_message="unsupported action")


def main():
    server_id = os.getenv("SERVER_ID", "server_py_1")
    backend_addr = os.getenv("BROKER_BACKEND_ADDR", "tcp://broker:5556")
    data_dir = os.getenv("DATA_DIR", "/app/data")
    store = Store(data_dir)

    ctx = zmq.Context()
    sock = ctx.socket(zmq.REP)
    sock.connect(backend_addr)
    print(f"[SERVER:{server_id}] connected={backend_addr}", flush=True)

    while True:
        raw = sock.recv()
        try:
            req = msgpack.unpackb(raw, raw=False)
            print(f"[SERVER:{server_id}] RECV {req}", flush=True)
            rep = handle(req, store, server_id)
        except Exception as exc:
            rep = mk_response("unknown", server_id, "error",
                              error_code="BAD_REQUEST",
                              error_message=str(exc))
        print(f"[SERVER:{server_id}] SEND {rep}", flush=True)
        sock.send(msgpack.packb(rep, use_bin_type=True))


if __name__ == "__main__":
    main()
