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

    def set_offset_seconds(self, offset_seconds):
        try:
            offset_value = float(offset_seconds)
        except (TypeError, ValueError):
            return False
        with self._lock:
            self._offset = datetime.timedelta(seconds=offset_value)
        return True


class Store:
    def __init__(self, data_dir):
        self.data_dir = Path(data_dir)
        self.channels_file = self.data_dir / "channels.txt"
        self.logins_file = self.data_dir / "logins.jsonl"
        self.requests_file = self.data_dir / "requests.jsonl"
        self.responses_file = self.data_dir / "responses.jsonl"
        self.publications_file = self.data_dir / "publications.jsonl"
        self._lock = threading.Lock()
        self._publication_ids = set()
        self.data_dir.mkdir(parents=True, exist_ok=True)
        if not self.channels_file.exists():
            self.channels_file.write_text("geral\n", encoding="utf-8")
        self._load_publication_ids()

    def _load_publication_ids(self):
        if not self.publications_file.exists():
            return
        with self.publications_file.open("r", encoding="utf-8") as f:
            for line in f:
                try:
                    publication = json.loads(line)
                except json.JSONDecodeError:
                    continue
                message_id = publication.get("message_id")
                if message_id:
                    self._publication_ids.add(str(message_id))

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

    def ensure_channel(self, channel):
        if CHANNEL_RE.match(channel) and channel not in self.list_channels():
            with self.channels_file.open("a", encoding="utf-8") as f:
                f.write(channel + "\n")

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
        message_id = str(publication.get("message_id", "")).strip()
        with self._lock:
            if message_id and message_id in self._publication_ids:
                return False
            with self.publications_file.open("a", encoding="utf-8") as f:
                f.write(json.dumps(publication) + "\n")
            if message_id:
                self._publication_ids.add(message_id)
        return True


class ReferenceClient:
    def __init__(self, context, address, server_id, logical_clock, physical_clock, timeout_ms=4000):
        self.context = context
        self.address = address
        self.server_id = server_id
        self.logical_clock = logical_clock
        self.physical_clock = physical_clock
        self.timeout_ms = timeout_ms

    def request(self, action, sync_clock=True, **kwargs):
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
            synced = False
            if sync_clock:
                synced = self.physical_clock.sync_from_iso(rep.get("reference_time"))
            print(f"[SERVER:{self.server_id}] REF_RECV {rep} synced={synced}", flush=True)
            return rep
        except Exception as exc:
            print(f"[SERVER:{self.server_id}] REF_ERROR action={action} error={exc}", flush=True)
            return None
        finally:
            sock.close()


class ServerDirectory:
    def __init__(self):
        self._lock = threading.Lock()
        self._servers = []
        self._by_name = {}

    def update(self, servers_list):
        parsed = []
        if isinstance(servers_list, list):
            for item in servers_list:
                if not isinstance(item, dict):
                    continue
                name = str(item.get("name", "")).strip()
                try:
                    rank = int(item.get("rank"))
                except (TypeError, ValueError):
                    rank = 0
                if name and rank > 0:
                    parsed.append({"name": name, "rank": rank})
        parsed.sort(key=lambda entry: entry["rank"])
        with self._lock:
            self._servers = parsed
            self._by_name = {entry["name"]: entry for entry in parsed}

    def names(self):
        with self._lock:
            return [entry["name"] for entry in self._servers]

    def ranks(self):
        with self._lock:
            return [entry["rank"] for entry in self._servers]

    def rank_of(self, name):
        with self._lock:
            entry = self._by_name.get(name)
            return entry["rank"] if entry else None


class CoordinatorState:
    def __init__(self, coordinator_name=""):
        self._lock = threading.Lock()
        self._coordinator = coordinator_name
        self._rank = 0

    def get(self):
        with self._lock:
            return self._coordinator

    def get_rank(self):
        with self._lock:
            return self._rank

    def set(self, coordinator_name, coordinator_rank=0):
        with self._lock:
            self._coordinator = coordinator_name
            if coordinator_rank:
                self._rank = coordinator_rank
            elif not coordinator_name:
                self._rank = 0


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
            "message_id": f"{server_id}:{logical_clock.tick()}",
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
        rep = reference_client.request("get_rank", sync_clock=False, server_name=server_id)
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
    rep = reference_client.request("heartbeat", sync_clock=False, server_name=server_id, server_rank=server_rank)
    if not rep or rep.get("status") != "ok":
        print(f"[SERVER:{server_id}] heartbeat failed", flush=True)
        return server_rank
    try:
        rep_rank = int(rep.get("rank", server_rank))
    except (TypeError, ValueError):
        rep_rank = server_rank
    print(f"[SERVER:{server_id}] heartbeat ok rank={rep_rank}", flush=True)
    return rep_rank


class ElectionClient:
    def __init__(self, context, address, logical_clock, physical_clock, timeout_ms=2000):
        self.context = context
        self.address = address
        self.logical_clock = logical_clock
        self.physical_clock = physical_clock
        self.timeout_ms = timeout_ms

    def send_election(self, server_id, coordinator_name):
        req = {
            "version": 1,
            "type": "election_request",
            "action": "election",
            "server_id": server_id,
            "coordinator": coordinator_name,
            "timestamp": self.physical_clock.now_iso(),
            "logical_clock": self.logical_clock.tick(),
        }

        sock = self.context.socket(zmq.REQ)
        sock.setsockopt(zmq.RCVTIMEO, self.timeout_ms)
        sock.setsockopt(zmq.LINGER, 0)
        sock.connect(self.address)

        try:
            print(f"[SERVER:{server_id}] ELECTION_SEND {req}", flush=True)
            sock.send(msgpack.packb(req, use_bin_type=True))
            rep = msgpack.unpackb(sock.recv(), raw=False)
            self.logical_clock.observe(rep.get("logical_clock"))
            print(f"[SERVER:{server_id}] ELECTION_RECV {rep}", flush=True)
            return rep
        except Exception as exc:
            print(f"[SERVER:{server_id}] ELECTION_ERROR error={exc}", flush=True)
            return None
        finally:
            sock.close()


class CoordinatorServer:
    def __init__(self, context, bind_addr, server_id, logical_clock, physical_clock, on_election=None):
        self.context = context
        self.bind_addr = bind_addr
        self.server_id = server_id
        self.logical_clock = logical_clock
        self.physical_clock = physical_clock
        self.on_election = on_election
        self.sock = None

    def start(self):
        if self.sock is not None:
            return
        self.sock = self.context.socket(zmq.REP)
        self.sock.bind(self.bind_addr)
        print(f"[SERVER:{self.server_id}] coord_bind={self.bind_addr}", flush=True)

    def serve_forever(self):
        if self.sock is None:
            self.start()
        while True:
            raw = self.sock.recv()
            try:
                req = msgpack.unpackb(raw, raw=False)
                self.logical_clock.observe(req.get("logical_clock"))
                action = str(req.get("action", ""))
                print(f"[SERVER:{self.server_id}] COORD_RECV {req}", flush=True)
                if action == "clock_sync":
                    rep = {
                        "version": 1,
                        "type": "coord_response",
                        "action": "clock_sync",
                        "status": "ok",
                        "timestamp": self.physical_clock.now_iso(),
                        "coordinator": self.server_id,
                        "reference_time": self.physical_clock.now_iso(),
                        "logical_clock": self.logical_clock.tick(),
                    }
                elif action == "election":
                    if self.on_election:
                        threading.Thread(target=self.on_election, daemon=True).start()
                    rep = {
                        "version": 1,
                        "type": "election_response",
                        "action": "election",
                        "status": "ok",
                        "timestamp": self.physical_clock.now_iso(),
                        "coordinator": self.server_id,
                        "logical_clock": self.logical_clock.tick(),
                    }
                else:
                    rep = {
                        "version": 1,
                        "type": "coord_response",
                        "action": action or "unknown",
                        "status": "error",
                        "timestamp": self.physical_clock.now_iso(),
                        "coordinator": self.server_id,
                        "logical_clock": self.logical_clock.tick(),
                        "error_code": "UNKNOWN_ACTION",
                        "error_message": "unsupported action",
                    }
            except Exception as exc:
                rep = {
                    "version": 1,
                    "type": "coord_response",
                    "action": "unknown",
                    "status": "error",
                    "timestamp": self.physical_clock.now_iso(),
                    "coordinator": self.server_id,
                    "logical_clock": self.logical_clock.tick(),
                    "error_code": "BAD_REQUEST",
                    "error_message": str(exc),
                }
            print(f"[SERVER:{self.server_id}] COORD_SEND {rep}", flush=True)
            self.sock.send(msgpack.packb(rep, use_bin_type=True))


class CoordinatorClient:
    def __init__(self, context, address, server_id, logical_clock, physical_clock, timeout_ms=2500):
        self.context = context
        self.address = address
        self.server_id = server_id
        self.logical_clock = logical_clock
        self.physical_clock = physical_clock
        self.timeout_ms = timeout_ms

    def request_clock(self):
        req = {
            "version": 1,
            "type": "coord_request",
            "action": "clock_sync",
            "server_id": self.server_id,
            "timestamp": self.physical_clock.now_iso(),
            "logical_clock": self.logical_clock.tick(),
        }
        sock = self.context.socket(zmq.REQ)
        sock.setsockopt(zmq.RCVTIMEO, self.timeout_ms)
        sock.setsockopt(zmq.LINGER, 0)
        sock.connect(self.address)
        try:
            print(f"[SERVER:{self.server_id}] COORD_SEND {req}", flush=True)
            sock.send(msgpack.packb(req, use_bin_type=True))
            rep = msgpack.unpackb(sock.recv(), raw=False)
            self.logical_clock.observe(rep.get("logical_clock"))
            synced = self.physical_clock.sync_from_iso(rep.get("reference_time"))
            print(f"[SERVER:{self.server_id}] COORD_RECV {rep} synced={synced}", flush=True)
            return rep, synced
        except Exception as exc:
            print(f"[SERVER:{self.server_id}] COORD_ERROR error={exc}", flush=True)
            return None, False
        finally:
            sock.close()


def listen_coordinator_updates(sub_sock, coordinator_state, server_id, logical_clock):
    while True:
        try:
            topic_raw, payload_raw = sub_sock.recv_multipart()
        except Exception as exc:
            print(f"[SERVER:{server_id}] COORD_SUB_ERROR error={exc}", flush=True)
            time.sleep(0.5)
            continue
        try:
            payload = msgpack.unpackb(payload_raw, raw=False)
            logical_clock.observe(payload.get("logical_clock"))
            coordinator = str(payload.get("coordinator", "")).strip()
            if coordinator:
                coordinator_state.set(coordinator)
                print(f"[SERVER:{server_id}] COORD_SUB {coordinator}", flush=True)
        except Exception as exc:
            print(f"[SERVER:{server_id}] COORD_SUB_BAD error={exc}", flush=True)


def listen_replication_updates(sub_sock, coordinator_state, directory, store, server_id, logical_clock):
    while True:
        try:
            topic_raw, payload_raw = sub_sock.recv_multipart()
        except Exception as exc:
            print(f"[SERVER:{server_id}] SUB_ERROR error={exc}", flush=True)
            time.sleep(0.5)
            continue
        try:
            topic = topic_raw.decode("utf-8")
            payload = msgpack.unpackb(payload_raw, raw=False)
            logical_clock.observe(payload.get("logical_clock"))
            if topic == "servers":
                coordinator = str(payload.get("coordinator", "")).strip()
                if coordinator:
                    current = coordinator_state.get()
                    current_rank = coordinator_state.get_rank() or directory.rank_of(current) or 0
                    try:
                        coordinator_rank = int(payload.get("coordinator_rank") or 0)
                    except (TypeError, ValueError):
                        coordinator_rank = 0
                    coordinator_rank = coordinator_rank or directory.rank_of(coordinator) or 0
                    if current and current_rank and coordinator_rank and coordinator_rank < current_rank:
                        continue
                    coordinator_state.set(coordinator, coordinator_rank)
                    print(f"[SERVER:{server_id}] COORD_SUB {coordinator}", flush=True)
                continue
            if payload.get("action") == "publish_message":
                channel = str(payload.get("channel", ""))
                store.ensure_channel(channel)
                replicated = store.append_publication(payload)
                if replicated:
                    print(f"[SERVER:{server_id}] REPL_RECV topic={topic} publication={payload}", flush=True)
        except Exception as exc:
            print(f"[SERVER:{server_id}] SUB_BAD error={exc}", flush=True)


def main():
    server_id = os.getenv("SERVER_ID", "server_py_1")
    backend_addr = os.getenv("BROKER_BACKEND_ADDR", "tcp://broker:5556")
    pub_addr = os.getenv("PUB_ADDR", "tcp://pubsub_proxy:5557")
    sub_addr = os.getenv("SUB_ADDR", "tcp://pubsub_proxy:5558")
    reference_addr = os.getenv("REFERENCE_ADDR", "tcp://reference:5560")
    data_dir = os.getenv("DATA_DIR", "/app/data")
    try:
        heartbeat_every = int(os.getenv("HEARTBEAT_EVERY_MESSAGES", "10"))
    except ValueError:
        heartbeat_every = 10
    if heartbeat_every <= 0:
        heartbeat_every = 10
    clock_sync_every = 15
    coordinator_base_port = 7000

    store = Store(data_dir)
    logical_clock = LogicalClock()
    physical_clock = PhysicalClock()

    ctx = zmq.Context()
    sock = ctx.socket(zmq.REP)
    sock.connect(backend_addr)
    pub_sock = ctx.socket(zmq.PUB)
    pub_sock.connect(pub_addr)
    reference_client = ReferenceClient(ctx, reference_addr, server_id, logical_clock, physical_clock)
    directory = ServerDirectory()
    coordinator_state = CoordinatorState()
    sub_sock = ctx.socket(zmq.SUB)
    sub_sock.connect(sub_addr)
    sub_sock.setsockopt_string(zmq.SUBSCRIBE, "")

    print(f"[SERVER:{server_id}] connected={backend_addr}", flush=True)
    print(f"[SERVER:{server_id}] pub_connected={pub_addr}", flush=True)
    print(f"[SERVER:{server_id}] sub_connected={sub_addr}", flush=True)
    print(f"[SERVER:{server_id}] ref_connected={reference_addr}", flush=True)

    server_rank = try_get_rank(reference_client, server_id)
    if server_rank <= 0:
        print(f"[SERVER:{server_id}] failed to get rank", flush=True)
        return

    list_rep = reference_client.request("list_servers", sync_clock=False)
    if list_rep and list_rep.get("status") == "ok":
        directory.update(list_rep.get("servers"))
        print(f"[SERVER:{server_id}] available_servers={list_rep.get('servers')}", flush=True)

    received_messages = 0

    def coordinator_address_for(name, rank):
        return f"tcp://{name}:{coordinator_base_port + rank}"

    def pick_best_coordinator():
        names = directory.names()
        if not names:
            return server_id
        best_rank = -1
        best_name = None
        for entry_name in names:
            entry_rank = directory.rank_of(entry_name) or 0
            if entry_rank > best_rank:
                best_rank = entry_rank
                best_name = entry_name
        return best_name or server_id

    def run_election():
        previous_coordinator = coordinator_state.get()
        list_rep = reference_client.request("list_servers", sync_clock=False)
        if list_rep and list_rep.get("status") == "ok":
            directory.update(list_rep.get("servers"))
        own_rank = directory.rank_of(server_id) or server_rank
        higher = [name for name in directory.names() if (directory.rank_of(name) or 0) > own_rank]
        candidate = server_id
        ok_received = False
        for target in higher:
            rank = directory.rank_of(target)
            if not rank:
                continue
            addr = coordinator_address_for(target, rank)
            rep = ElectionClient(ctx, addr, logical_clock, physical_clock).send_election(server_id, candidate)
            if rep and rep.get("status") == "ok":
                ok_received = True
        if ok_received:
            known_coordinator = coordinator_state.get()
            if known_coordinator and known_coordinator != previous_coordinator:
                coordinator_state.set(known_coordinator, coordinator_state.get_rank() or directory.rank_of(known_coordinator) or 0)
            else:
                best = pick_best_coordinator()
                coordinator_state.set(best, directory.rank_of(best) or 0)
            return False
        known_coordinator = coordinator_state.get()
        known_rank = directory.rank_of(known_coordinator) or 0
        if known_coordinator and known_coordinator != previous_coordinator and known_rank > own_rank:
            return False
        coordinator_state.set(server_id, own_rank)
        return True

    def publish_coordinator(name):
        payload = msgpack.packb(
            {
                "coordinator": name,
                "coordinator_rank": directory.rank_of(name) or server_rank,
                "timestamp": physical_clock.now_iso(),
                "logical_clock": logical_clock.tick(),
            },
            use_bin_type=True,
        )
        pub_sock.send_multipart([b"servers", payload])
        print(f"[SERVER:{server_id}] COORD_PUB {name}", flush=True)

    election_lock = threading.Lock()

    def trigger_election():
        if not election_lock.acquire(blocking=False):
            return
        try:
            should_publish = run_election()
            if should_publish:
                publish_coordinator(server_id)
        finally:
            election_lock.release()

    def heartbeat_loop():
        nonlocal server_rank
        while True:
            time.sleep(10)
            server_rank = maybe_send_heartbeat(reference_client, server_id, server_rank)
            list_rep = reference_client.request("list_servers", sync_clock=False)
            if list_rep and list_rep.get("status") == "ok":
                directory.update(list_rep.get("servers"))

    coordinator_rank = directory.rank_of(server_id) or server_rank
    coordinator_addr = f"tcp://*:{coordinator_base_port + coordinator_rank}"
    coord_server = CoordinatorServer(
        ctx,
        coordinator_addr,
        server_id,
        logical_clock,
        physical_clock,
        on_election=trigger_election,
    )
    coord_thread = threading.Thread(target=coord_server.serve_forever, daemon=True)
    coord_thread.start()

    sub_thread = threading.Thread(
        target=listen_replication_updates,
        args=(sub_sock, coordinator_state, directory, store, server_id, logical_clock),
        daemon=True,
    )
    sub_thread.start()

    hb_thread = threading.Thread(target=heartbeat_loop, daemon=True)
    hb_thread.start()

    trigger_election()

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

        if received_messages % clock_sync_every == 0:
            coordinator = coordinator_state.get()
            if coordinator:
                coord_rank = directory.rank_of(coordinator)
                if coord_rank:
                    coord_addr = coordinator_address_for(coordinator, coord_rank)
                    rep, synced = CoordinatorClient(
                        ctx, coord_addr, server_id, logical_clock, physical_clock
                    ).request_clock()
                    if not rep or not synced:
                        coordinator_state.set("")
                        trigger_election()
                    else:
                        coordinator_state.set(coordinator, coord_rank)
                else:
                    coordinator_state.set("")
                    trigger_election()
            else:
                trigger_election()

        store.append_response(rep, physical_clock.now_iso())
        print(f"[SERVER:{server_id}] SEND {rep}", flush=True)
        sock.send(msgpack.packb(rep, use_bin_type=True))


if __name__ == "__main__":
    main()
