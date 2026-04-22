import datetime
import os
import random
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


def mk_request(action, client_id, clock, **kwargs):
    req = {
        "version": 1,
        "type": "request",
        "action": action,
        "timestamp": now_iso(),
        "client_id": client_id,
        "logical_clock": clock.tick(),
    }
    req.update(kwargs)
    return req


def send_recv(sock, req, client_id, clock):
    print(f"[CLIENT:{client_id}] SEND {req}", flush=True)
    sock.send(msgpack.packb(req, use_bin_type=True))
    rep = msgpack.unpackb(sock.recv(), raw=False)
    clock.observe(rep.get("logical_clock"))
    print(f"[CLIENT:{client_id}] RECV {rep}", flush=True)
    return rep


def random_channel(client_id):
    return f"ch_{client_id}_{random.randint(100, 999)}"


def random_message():
    samples = [
        "bom dia time",
        "deploy concluido",
        "alguem revisa PR",
        "testes passaram",
        "monitoramento estavel",
        "nova issue aberta",
    ]
    return random.choice(samples) + f" #{random.randint(1000, 9999)}"


def sub_listener(sub_sock, client_id, clock):
    while True:
        topic_raw, payload_raw = sub_sock.recv_multipart()
        topic = topic_raw.decode("utf-8")
        received_at = now_iso()
        payload = msgpack.unpackb(payload_raw, raw=False)
        local_clock = clock.observe(payload.get("logical_clock"))
        sent_at = payload.get("timestamp", "")
        message = payload.get("message", "")
        print(
            f"[CLIENT:{client_id}] PUB_RECV channel={topic} message={message} sent_at={sent_at} received_at={received_at} logical_clock={payload.get('logical_clock')} local_clock={local_clock}",
            flush=True,
        )


def main():
    client_id = os.getenv("CLIENT_ID", "client_py_1")
    username = os.getenv("USERNAME", "bot_python")
    req_addr = os.getenv("REQUEST_ADDR", "tcp://broker:5555")
    sub_addr = os.getenv("SUB_ADDR", "tcp://pubsub_proxy:5558")

    time.sleep(3)

    ctx = zmq.Context()
    req_sock = ctx.socket(zmq.REQ)
    req_sock.connect(req_addr)

    sub_sock = ctx.socket(zmq.SUB)
    sub_sock.connect(sub_addr)

    logical_clock = LogicalClock()

    print(f"[CLIENT:{client_id}] connected_req={req_addr}", flush=True)
    print(f"[CLIENT:{client_id}] connected_sub={sub_addr}", flush=True)

    logged = False
    for i in range(1, 6):
        rep = send_recv(req_sock, mk_request("login", client_id, logical_clock, username=username), client_id, logical_clock)
        if rep.get("status") == "ok":
            logged = True
            break
        print(f"[CLIENT:{client_id}] login retry={i}", flush=True)
        time.sleep(0.5)

    if not logged:
        print(f"[CLIENT:{client_id}] login failed after 5 attempts", flush=True)
        return

    listener = threading.Thread(target=sub_listener, args=(sub_sock, client_id, logical_clock), daemon=True)
    listener.start()

    rep_list = send_recv(req_sock, mk_request("list_channels", client_id, logical_clock), client_id, logical_clock)
    channels = rep_list.get("channels", []) if rep_list.get("status") == "ok" else []

    if len(channels) < 5:
        created_channel = random_channel(client_id)
        rep_create = send_recv(
            req_sock,
            mk_request("create_channel", client_id, logical_clock, channel=created_channel),
            client_id,
            logical_clock,
        )
        if rep_create.get("status") == "ok":
            channels.append(created_channel)

    subscriptions = set()
    while len(subscriptions) < 3:
        rep_list = send_recv(req_sock, mk_request("list_channels", client_id, logical_clock), client_id, logical_clock)
        channels = rep_list.get("channels", []) if rep_list.get("status") == "ok" else channels
        if not channels:
            break
        candidates = [c for c in channels if c not in subscriptions]
        if not candidates:
            break
        channel = random.choice(candidates)
        sub_sock.setsockopt_string(zmq.SUBSCRIBE, channel)
        subscriptions.add(channel)
        print(f"[CLIENT:{client_id}] SUBSCRIBE channel={channel}", flush=True)
        time.sleep(0.2)

    while True:
        rep_list = send_recv(req_sock, mk_request("list_channels", client_id, logical_clock), client_id, logical_clock)
        channels = rep_list.get("channels", []) if rep_list.get("status") == "ok" else channels
        if not channels:
            time.sleep(1)
            continue
        channel = random.choice(channels)
        for _ in range(10):
            msg = random_message()
            send_recv(
                req_sock,
                mk_request("publish_message", client_id, logical_clock, channel=channel, message=msg),
                client_id,
                logical_clock,
            )
            time.sleep(1)


if __name__ == "__main__":
    main()
