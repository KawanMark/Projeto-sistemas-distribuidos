import datetime
import os
import threading
import time

import msgpack
import zmq


def now_iso():
    return datetime.datetime.now(datetime.UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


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


class Registry:
    def __init__(self, ttl_seconds):
        self.ttl_seconds = ttl_seconds
        self.next_rank = 1
        self.by_name = {}

    def purge_stale(self):
        now_monotonic = time.monotonic()
        stale_names = [
            name
            for name, data in self.by_name.items()
            if (now_monotonic - data["last_heartbeat_monotonic"]) > self.ttl_seconds
        ]
        for name in stale_names:
            del self.by_name[name]

    def get_rank(self, server_name):
        if server_name in self.by_name:
            return self.by_name[server_name]["rank"]
        rank = self.next_rank
        self.next_rank += 1
        self.by_name[server_name] = {
            "rank": rank,
            "last_heartbeat_monotonic": time.monotonic(),
        }
        return rank

    def heartbeat(self, server_name, server_rank):
        if server_name not in self.by_name:
            rank = server_rank if isinstance(server_rank, int) and server_rank > 0 else self.next_rank
            if rank >= self.next_rank:
                self.next_rank = rank + 1
            self.by_name[server_name] = {
                "rank": rank,
                "last_heartbeat_monotonic": time.monotonic(),
            }
            return rank
        self.by_name[server_name]["last_heartbeat_monotonic"] = time.monotonic()
        return self.by_name[server_name]["rank"]

    def list_servers(self):
        items = [
            {"name": name, "rank": data["rank"]}
            for name, data in self.by_name.items()
        ]
        return sorted(items, key=lambda item: item["rank"])


def mk_response(action, status, logical_clock, include_reference_time=True, **kwargs):
    response = {
        "version": 1,
        "type": "reference_response",
        "action": action,
        "status": status,
        "timestamp": now_iso(),
        "logical_clock": logical_clock.tick(),
    }
    if include_reference_time:
        response["reference_time"] = now_iso()
    response.update(kwargs)
    return response


def main():
    bind_addr = os.getenv("REFERENCE_BIND_ADDR", "tcp://*:5560")
    ttl_seconds = int(os.getenv("HEARTBEAT_TTL_SECONDS", "30"))

    context = zmq.Context()
    sock = context.socket(zmq.REP)
    sock.bind(bind_addr)

    logical_clock = LogicalClock()
    registry = Registry(ttl_seconds)

    print(f"[REFERENCE] bind={bind_addr} ttl_seconds={ttl_seconds}", flush=True)

    while True:
        raw = sock.recv()
        try:
            req = msgpack.unpackb(raw, raw=False)
            logical_clock.observe(req.get("logical_clock"))
            registry.purge_stale()

            action = str(req.get("action", ""))
            server_name = str(req.get("server_name", ""))

            print(f"[REFERENCE] RECV {req}", flush=True)

            if action == "get_rank":
                if not server_name:
                    rep = mk_response(
                        "get_rank",
                        "error",
                        logical_clock,
                        error_code="INVALID_SERVER_NAME",
                        error_message="server_name must not be empty",
                    )
                else:
                    rank = registry.get_rank(server_name)
                    rep = mk_response("get_rank", "ok", logical_clock, rank=rank)

            elif action == "list_servers":
                rep = mk_response("list_servers", "ok", logical_clock, servers=registry.list_servers())

            elif action == "heartbeat":
                if not server_name:
                    rep = mk_response(
                        "heartbeat",
                        "error",
                        logical_clock,
                        error_code="INVALID_SERVER_NAME",
                        error_message="server_name must not be empty",
                    )
                else:
                    server_rank = req.get("server_rank")
                    try:
                        rank_value = int(server_rank)
                    except (TypeError, ValueError):
                        rank_value = None
                    rank = registry.heartbeat(server_name, rank_value)
                    rep = mk_response(
                        "heartbeat",
                        "ok",
                        logical_clock,
                        include_reference_time=False,
                        result="OK",
                        rank=rank,
                    )

            else:
                rep = mk_response(
                    action or "unknown",
                    "error",
                    logical_clock,
                    error_code="UNKNOWN_ACTION",
                    error_message="unsupported action",
                )

        except Exception as exc:
            rep = mk_response(
                "unknown",
                "error",
                logical_clock,
                error_code="BAD_REQUEST",
                error_message=str(exc),
            )

        print(f"[REFERENCE] SEND {rep}", flush=True)
        sock.send(msgpack.packb(rep, use_bin_type=True))


if __name__ == "__main__":
    main()
