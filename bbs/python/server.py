import datetime
import json
import os
import re
import threading
import time
from pathlib import Path

import msgpack
import zmq

USERNAME_RE = re.compile(r"^[a-zA-Z0-9_]{3,20}$")
CHANNEL_RE = re.compile(r"^[a-z0-9_-]{2,30}$")


def utc_now_iso():
    return datetime.datetime.now(datetime.UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_iso(iso_value):
    if not isinstance(iso_value, str) or not iso_value:
        return None
    try:
        return datetime.datetime.fromisoformat(iso_value.replace("Z", "+00:00"))
    except ValueError:
        return None


class LogicalClock:
    def __init__(self):
        self._value = 0
        self._lock = threading.Lock()

    def tick(self):
        with self._lock:
            self._value += 1
            return self._value

    def observe(self, received):
        try:
            incoming = int(received)
        except (TypeError, ValueError):
            incoming = None
        with self._lock:
            if incoming is not None and incoming > self._value:
                self._value = incoming
            return self._value


class PhysicalClock:
    def __init__(self):
        self._offset = datetime.timedelta(0)
        self._lock = threading.Lock()

    def now_iso(self):
        with self._lock:
            current = datetime.datetime.now(datetime.UTC) + self._offset
        return current.isoformat(timespec="milliseconds").replace("+00:00", "Z")

    def sync_from_iso(self, reference_iso):
        parsed = parse_iso(reference_iso)
        if parsed is None:
            return False
        with self._lock:
            self._offset = parsed - datetime.datetime.now(datetime.UTC)
        return True


class Store:
    def __init__(self, data_dir):
        self.data_dir = Path(data_dir)
        self.channels_file = self.data_dir / "channels.txt"
        self.logins_file = self.data_dir / "logins.jsonl"
        self.requests_file = self.data_dir / "requests.jsonl"
        self.responses_file = self.data_dir / "responses.jsonl"
        self.publications_file = self.data_dir / "publications.jsonl"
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

    def append_request(self, request, received_at):
        with self.requests_file.open("a", encoding="utf-8") as f:
            f.write(json.dumps({"received_at": received_at, "request": request}) + "\n")

    def append_response(self, response, sent_at):
        with self.responses_file.open("a", encoding="utf-8") as f:
            f.write(json.dumps({"sent_at": sent_at, "response": response}) + "\n")

    def append_publication(self, publication):
        with self.publications_file.open("a", encoding="utf-8") as f:
            f.write(json.dumps(publication) + "\n")


class ReferenceClient:
    def __init__(self, context, address, server_id, logical_clock, physical_clock, timeout_ms=4000):
        self.context = context
        self.address = address
        self.server_id = server_id
        self.logical_clock = logical_clock
        self.physical_clock = physical_clock
        self.timeout_ms = timeout_ms

    def request(self, action, **kwargs):
        req = {
            "version": 1,
            "type": "reference_request",
            "action": action,
            "server_name": self.server_id,
            "timestamp": self.physical_clock.now_iso(),
            "logical_clock": self.logical_clock.tick(),
        }
        req.update(kwargs)

        sock = self.context.socket(zmq.REQ)
        sock.setsockopt(zmq.RCVTIMEO, self.timeout_ms)
        sock.setsockopt(zmq.LINGER, 0)
        sock.connect(self.address)

        try:
            print(f"[SERVER:{self.server_id}] REF_SEND {req}", flush=True)
            sock.send(msgpack.packb(req, use_bin_type=True))
            rep = msgpack.unpackb(sock.recv(), raw=False)
            self.logical_clock.observe(rep.get("logical_clock"))
            synced = self.physical_clock.sync_from_iso(rep.get("reference_time"))
            print(f"[SERVER:{self.server_id}] REF_RECV {rep} synced={synced}", flush=True)
            return rep
        except Exception as exc:
            print(f"[SERVER:{self.server_id}] REF_ERROR action={action} error={exc}", flush=True)
            return None
        finally:
            sock.close()


def mk_response(action, server_id, status, logical_clock, physical_clock, server_rank, **kwargs):
    rep = {
        "version": 1,
        "type": "response",
        "action": action,
        "timestamp": physical_clock.now_iso(),
        "server_id": server_id,
        "server_rank": server_rank,
        "status": status,
        "logical_clock": logical_clock.tick(),
    }
    rep.update(kwargs)
    return rep


def handle(req, store, server_id, server_rank, pub_sock, logical_clock, physical_clock):
    action = req.get("action")
    if action == "login":
        username = str(req.get("username", ""))
        if not USERNAME_RE.match(username):
            return mk_response(
                "login",
                server_id,
                "error",
                logical_clock,
                physical_clock,
                server_rank,
                error_code="INVALID_USERNAME",
                error_message="username must match ^[a-zA-Z0-9_]{3,20}$",
            )
        store.append_login(username, physical_clock.now_iso())
        return mk_response("login", server_id, "ok", logical_clock, physical_clock, server_rank)

    if action == "list_channels":
        return mk_response(
            "list_channels",
            server_id,
            "ok",
            logical_clock,
            physical_clock,
            server_rank,
            channels=store.list_channels(),
        )

    if action == "create_channel":
        channel = str(req.get("channel", ""))
        if not CHANNEL_RE.match(channel):
            return mk_response(
                "create_channel",
                server_id,
                "error",
                logical_clock,
                physical_clock,
                server_rank,
                error_code="INVALID_CHANNEL_NAME",
                error_message="channel must match ^[a-z0-9_-]{2,30}$",
            )
        ok, err = store.create_channel(channel)
        if not ok:
            return mk_response(
                "create_channel",
                server_id,
                "error",
                logical_clock,
                physical_clock,
                server_rank,
                error_code=err,
                error_message="channel already exists",
            )
        return mk_response("create_channel", server_id, "ok", logical_clock, physical_clock, server_rank)

    if action == "publish_message":
        channel = str(req.get("channel", ""))
        message = str(req.get("message", ""))
        if not CHANNEL_RE.match(channel):
            return mk_response(
                "publish_message",
                server_id,
                "error",
                logical_clock,
                physical_clock,
                server_rank,
                error_code="INVALID_CHANNEL_NAME",
                error_message="channel must match ^[a-z0-9_-]{2,30}$",
            )
        if not message.strip():
            return mk_response(
                "publish_message",
                server_id,
                "error",
                logical_clock,
                physical_clock,
                server_rank,
                error_code="INVALID_MESSAGE",
                error_message="message must not be empty",
            )
        channels = store.list_channels()
        if channel not in channels:
            ok, err = store.create_channel(channel)
            if (not ok) and err:
                return mk_response(
                    "publish_message",
                    server_id,
                    "error",
                    logical_clock,
                    physical_clock,
                    server_rank,
                    error_code="STORAGE_ERROR",
                    error_message=str(err),
                )

        publication = {
            "version": 1,
            "type": "publication",
            "action": "publish_message",
            "timestamp": physical_clock.now_iso(),
            "server_id": server_id,
            "server_rank": server_rank,
            "client_id": str(req.get("client_id", "")),
            "channel": channel,
            "message": message,
            "request_timestamp": str(req.get("timestamp", "")),
            "logical_clock": logical_clock.tick(),
        }
        pub_sock.send_multipart(
            [
                channel.encode("utf-8"),
                msgpack.packb(publication, use_bin_type=True),
            ]
        )
        store.append_publication(publication)
        return mk_response("publish_message", server_id, "ok", logical_clock, physical_clock, server_rank)

    return mk_response(
        str(action),
        server_id,
        "error",
        logical_clock,
        physical_clock,
        server_rank,
        error_code="UNKNOWN_ACTION",
        error_message="unsupported action",
    )


def try_get_rank(reference_client, server_id):
    for attempt in range(1, 31):
        rep = reference_client.request("get_rank", server_name=server_id)
        if rep and rep.get("status") == "ok":
            rank = rep.get("rank")
            try:
                rank_value = int(rank)
            except (TypeError, ValueError):
                rank_value = 0
            if rank_value > 0:
                print(f"[SERVER:{server_id}] rank={rank_value}", flush=True)
                return rank_value
        print(f"[SERVER:{server_id}] get_rank retry={attempt}", flush=True)
        time.sleep(1)
    return 0


def maybe_send_heartbeat(reference_client, server_id, server_rank):
    rep = reference_client.request("heartbeat", server_name=server_id, server_rank=server_rank)
    if not rep or rep.get("status") != "ok":
        print(f"[SERVER:{server_id}] heartbeat failed", flush=True)
        return server_rank
    try:
        rep_rank = int(rep.get("rank", server_rank))
    except (TypeError, ValueError):
        rep_rank = server_rank
    print(f"[SERVER:{server_id}] heartbeat ok rank={rep_rank}", flush=True)
    return rep_rank


def main():
    server_id = os.getenv("SERVER_ID", "server_py_1")
    backend_addr = os.getenv("BROKER_BACKEND_ADDR", "tcp://broker:5556")
    pub_addr = os.getenv("PUB_ADDR", "tcp://pubsub_proxy:5557")
    reference_addr = os.getenv("REFERENCE_ADDR", "tcp://reference:5560")
    data_dir = os.getenv("DATA_DIR", "/app/data")
    try:
        heartbeat_every = int(os.getenv("HEARTBEAT_EVERY_MESSAGES", "10"))
    except ValueError:
        heartbeat_every = 10
    if heartbeat_every <= 0:
        heartbeat_every = 10

    store = Store(data_dir)
    logical_clock = LogicalClock()
    physical_clock = PhysicalClock()

    ctx = zmq.Context()
    sock = ctx.socket(zmq.REP)
    sock.connect(backend_addr)
    pub_sock = ctx.socket(zmq.PUB)
    pub_sock.connect(pub_addr)
    reference_client = ReferenceClient(ctx, reference_addr, server_id, logical_clock, physical_clock)

    print(f"[SERVER:{server_id}] connected={backend_addr}", flush=True)
    print(f"[SERVER:{server_id}] pub_connected={pub_addr}", flush=True)
    print(f"[SERVER:{server_id}] ref_connected={reference_addr}", flush=True)

    server_rank = try_get_rank(reference_client, server_id)
    if server_rank <= 0:
        print(f"[SERVER:{server_id}] failed to get rank", flush=True)
        return

    list_rep = reference_client.request("list_servers")
    if list_rep and list_rep.get("status") == "ok":
        print(f"[SERVER:{server_id}] available_servers={list_rep.get('servers')}", flush=True)

    received_messages = 0

    while True:
        raw = sock.recv()
        received_messages += 1
        try:
            req = msgpack.unpackb(raw, raw=False)
            logical_clock.observe(req.get("logical_clock"))
            store.append_request(req, physical_clock.now_iso())
            print(f"[SERVER:{server_id}] RECV {req}", flush=True)
            rep = handle(req, store, server_id, server_rank, pub_sock, logical_clock, physical_clock)
        except Exception as exc:
            rep = mk_response(
                "unknown",
                server_id,
                "error",
                logical_clock,
                physical_clock,
                server_rank,
                error_code="BAD_REQUEST",
                error_message=str(exc),
            )

        if received_messages % heartbeat_every == 0:
            server_rank = maybe_send_heartbeat(reference_client, server_id, server_rank)

        store.append_response(rep, physical_clock.now_iso())
        print(f"[SERVER:{server_id}] SEND {rep}", flush=True)
        sock.send(msgpack.packb(rep, use_bin_type=True))


if __name__ == "__main__":
    main()
