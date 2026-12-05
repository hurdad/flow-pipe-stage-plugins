#!/usr/bin/env python3
"""Test driver for the flow-pipe stage plugin end-to-end suite.

Runs in the `driver` service of tests/e2e/compose.yml and talks to NATS,
Redis, SeaweedFS (S3) and the runtime containers with the standard library
only: the NATS text protocol, Redis RESP, S3 SigV4, PNG and ONNX encodings are
all small enough to speak directly, so the driver needs no pip packages.

run.sh drives it one subcommand at a time (`docker compose exec driver
python3 /e2e/driver/driver.py <command> ...`). Long-lived receivers
(`*-collect`) run detached, append what they receive to a file under /data
and are stopped with `kill-pids`. `expect-*` commands wait for the expected
records and exit non-zero with a description of the difference.

Records are `<prefix>-<n:06d>`: unique and ordered, so a check can report
exactly which ones are missing, duplicated or out of order.
"""

import argparse
import base64
import csv
import datetime
import gzip
import hashlib
import hmac
import http.client
import http.server
import io
import json
import os
import random
import signal
import socket
import socketserver
import struct
import sys
import threading
import time
import urllib.parse
import zlib

try:  # Python 3.14+
    from compression import zstd  # type: ignore
except ImportError:  # pragma: no cover
    zstd = None


def log(msg):
    print(f"[driver {time.strftime('%H:%M:%S')}] {msg}", flush=True)


def fail(msg):
    print(f"[driver] FAIL: {msg}", flush=True)
    sys.exit(1)


def records(prefix, start, count):
    return [f"{prefix}-{i:06d}" for i in range(start, start + count)]


def write_pid(path):
    if path:
        with open(path, "w") as f:
            f.write(str(os.getpid()))


def append_jsonl(path, obj, lock=threading.Lock()):
    line = json.dumps(obj) + "\n"
    with lock:
        with open(path, "a") as f:
            f.write(line)
            f.flush()


def touch(path):
    with open(path, "w") as f:
        f.write("ready\n")


# ---------------------------------------------------------------------------
# NATS (text protocol)
# ---------------------------------------------------------------------------
class Nats:
    def __init__(self, host="nats", port=4222, timeout=10.0):
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.rf = self.sock.makefile("rb")
        line = self.rf.readline()
        if not line.startswith(b"INFO"):
            raise IOError(f"unexpected NATS greeting {line!r}")
        opts = {"verbose": False, "pedantic": False, "headers": True,
                "no_responders": True, "protocol": 1, "name": "e2e-driver"}
        self.sock.sendall(b"CONNECT " + json.dumps(opts).encode() + b"\r\n")
        self.sid = 0
        self.inbox_n = 0
        self.flush()

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass

    def send(self, data):
        self.sock.sendall(data)

    def sub(self, subject):
        self.sid += 1
        self.send(f"SUB {subject} {self.sid}\r\n".encode())
        return self.sid

    def pub(self, subject, data, reply=None):
        rep = f" {reply}" if reply else ""
        self.send(f"PUB {subject}{rep} {len(data)}\r\n".encode() + data + b"\r\n")

    def flush(self):
        self.send(b"PING\r\n")
        while True:
            msg = self.next()
            if msg == "PONG":
                return

    def next(self):
        """Returns "PONG", or (subject, data, status) for MSG/HMSG."""
        while True:
            line = self.rf.readline()
            if not line:
                raise EOFError("NATS connection closed")
            line = line.rstrip(b"\r\n")
            if line == b"PING":
                self.send(b"PONG\r\n")
                continue
            if line == b"PONG":
                return "PONG"
            if line.startswith(b"+OK") or line.startswith(b"INFO"):
                continue
            if line.startswith(b"-ERR"):
                raise IOError(line.decode())
            parts = line.split()
            if parts[0] == b"MSG":
                size = int(parts[-1])
                data = self.rf.read(size + 2)[:-2]
                return (parts[1].decode(), data, None)
            if parts[0] == b"HMSG":
                hsize, total = int(parts[-2]), int(parts[-1])
                blob = self.rf.read(total + 2)[:-2]
                headers, data = blob[:hsize], blob[hsize:]
                status = headers.split(b"\r\n", 1)[0].split()
                code = status[1].decode() if len(status) > 1 else None
                return (parts[1].decode(), data, code)
            raise IOError(f"unexpected NATS line {line!r}")

    def request(self, subject, data, timeout=5.0):
        self.inbox_n += 1
        inbox = f"_INBOX.e2e{os.getpid()}.{self.inbox_n}"
        sid = self.sub(inbox)
        self.pub(subject, data, inbox)
        self.sock.settimeout(timeout)
        try:
            while True:
                msg = self.next()
                if msg != "PONG" and msg[0] == inbox:
                    self.send(f"UNSUB {sid}\r\n".encode())
                    if msg[2] == "503":
                        raise IOError(f"no responders for {subject}")
                    return msg[1]
        finally:
            self.sock.settimeout(10.0)

    def js_api(self, api, body=None):
        reply = json.loads(self.request(f"$JS.API.{api}", json.dumps(body or {}).encode()))
        if "error" in reply:
            raise IOError(f"JetStream {api}: {reply['error']}")
        return reply


def exit_at_deadline(seconds):
    timer = threading.Timer(seconds, lambda: os._exit(0))
    timer.daemon = True
    timer.start()


def cmd_nats_collect(a):
    write_pid(a.pid)
    exit_at_deadline(a.max_seconds)
    deadline = time.time() + a.max_seconds
    first = True
    while time.time() < deadline:
        try:
            nc = Nats(a.host, a.port)
        except OSError:
            time.sleep(0.2)
            continue
        try:
            nc.sub(a.subject)
            nc.flush()
            if first:
                touch(a.out + ".ready")
                first = False
            else:
                append_jsonl(a.out + ".events", {"event": "reconnected", "t": time.time()})
            # Blocking reads: a timeout would leave the buffered reader
            # unusable ("cannot read from timed out object"). The process
            # ends at the deadline (timer below) or when run.sh kills it.
            nc.sock.settimeout(None)
            while True:
                msg = nc.next()
                if msg == "PONG":
                    continue
                append_jsonl(a.out, {"data": base64.b64encode(msg[1]).decode(), "t": time.time()})
        except (OSError, EOFError) as e:
            append_jsonl(a.out + ".events", {"event": f"disconnected: {e}", "t": time.time()})
            time.sleep(0.2)
        finally:
            nc.close()


def cmd_nats_pub(a):
    nc = Nats(a.host, a.port)
    sep = "\n" if a.newline else ""
    for r in records(a.prefix, a.start, a.count):
        nc.pub(a.subject, (r + sep).encode())
        if a.interval_ms:
            time.sleep(a.interval_ms / 1000)
    nc.flush()
    nc.close()
    log(f"published {a.count} records {a.prefix}[{a.start}..] to {a.subject}")


def cmd_nats_pub_files(a):
    nc = Nats(a.host, a.port)
    for path in a.files:
        with open(path, "rb") as f:
            nc.pub(a.subject, f.read())
        nc.flush()
    nc.close()
    log(f"published {len(a.files)} files to {a.subject}")


def cmd_js_add_stream(a):
    nc = Nats(a.host, a.port)
    try:
        nc.js_api(f"STREAM.DELETE.{a.name}")
    except IOError:
        pass
    cfg = {"name": a.name, "subjects": [a.subject], "storage": "file", "num_replicas": 1}
    if a.max_msgs:
        cfg["max_msgs"] = a.max_msgs
        cfg["discard"] = "new"
    nc.js_api(f"STREAM.CREATE.{a.name}", cfg)
    if a.durable:
        nc.js_api(f"CONSUMER.CREATE.{a.name}.{a.durable}",
                  {"stream_name": a.name,
                   "config": {"durable_name": a.durable, "deliver_policy": "all",
                              "ack_policy": "explicit", "deliver_subject": a.deliver_subject,
                              "filter_subject": a.subject}})
    nc.close()
    log(f"stream {a.name} ({a.subject}) created")


def cmd_js_pub(a):
    nc = Nats(a.host, a.port)
    for r in records(a.prefix, a.start, a.count):
        ack = json.loads(nc.request(a.subject, r.encode()))
        if "error" in ack:
            fail(f"JetStream publish of {r} rejected: {ack['error']}")
    nc.close()
    log(f"JetStream-published {a.count} records {a.prefix}[{a.start}..] to {a.subject}")


def js_stream_records(nc, stream):
    info = nc.js_api(f"STREAM.INFO.{stream}")
    state = info["state"]
    out = []
    for seq in range(state["first_seq"], state["last_seq"] + 1) if state["messages"] else []:
        msg = nc.js_api(f"STREAM.MSG.GET.{stream}", {"seq": seq})["message"]
        out.append(base64.b64decode(msg.get("data", "")).decode("utf-8", "replace"))
    return out


def cmd_expect_js_stream(a):
    if a.expect:
        expected = []
        for spec in a.expect:
            prefix, start, count = spec.split(":")
            expected += records(prefix, int(start), int(count))
    else:
        expected = records(a.prefix, a.start, a.count)

    def fetch():
        nc = Nats(a.host, a.port)
        msgs = js_stream_records(nc, a.stream)
        nc.close()
        if a.mode == "lines":  # byte-stream payloads (tcp_source): split
            msgs = [line for line in "".join(msgs).split("\n") if line]
        for spec in a.ignore or []:
            msgs = [m for m in msgs if not m.startswith(spec.split(":")[0] + "-")]
        return msgs
    deadline = time.time() + a.timeout
    got = []
    while time.time() < deadline:
        got = fetch()
        if len(set(got) & set(expected)) >= len(expected):
            break
        time.sleep(0.3)
    compare_records(f"JetStream stream {a.stream}", expected, got, ordered=True,
                    allow_missing=a.allow_missing)


def cmd_expect_js_consumer(a):
    deadline = time.time() + a.timeout
    info = {}
    while time.time() < deadline:
        nc = Nats(a.host, a.port)
        info = nc.js_api(f"CONSUMER.INFO.{a.stream}.{a.durable}")
        nc.close()
        if info["num_ack_pending"] == 0 and info["ack_floor"]["stream_seq"] >= a.acked:
            break
        time.sleep(0.3)
    log(f"consumer {a.durable}: delivered {info['delivered']['stream_seq']}, ack floor "
        f"{info['ack_floor']['stream_seq']}, ack pending {info['num_ack_pending']}, "
        f"redelivered {info['num_redelivered']}")
    if info["num_ack_pending"] != 0 or info["ack_floor"]["stream_seq"] < a.acked:
        fail(f"consumer {a.durable} has not acked {a.acked} messages")


def cmd_print_records(a):
    sys.stdout.write("".join(r + "\n" for r in records(a.prefix, a.start, a.count)))


def cmd_expect_kafka(a):
    """Checks kafka-console-consumer output (print.partition=true)."""
    expected = []
    for spec in a.expect:
        prefix, start, count = spec.split(":")
        expected += records(prefix, int(start), int(count))
    got, parts = [], {}
    with open(a.file) as f:
        for line in f:
            line = line.rstrip("\n")
            if not line.startswith("Partition:"):
                continue
            part, value = line.split("\t", 1)
            p = int(part.split(":")[1])
            got.append(value)
            parts[p] = parts.get(p, 0) + 1
    log(f"{a.file}: records per partition {dict(sorted(parts.items()))}")
    compare_records(a.file, expected, got, ordered=not a.unordered)
    if a.partition is not None and set(parts) != {a.partition}:
        fail(f"records landed on partitions {sorted(parts)}, want only {a.partition}")
    if len(parts) < a.min_partitions:
        fail(f"records landed on {len(parts)} partitions, want at least {a.min_partitions}")


# ---------------------------------------------------------------------------
# Redis (RESP2)
# ---------------------------------------------------------------------------
class Redis:
    def __init__(self, host="redis", port=6379, timeout=10.0):
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.rf = self.sock.makefile("rb")

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass

    def send(self, *args):
        out = [f"*{len(args)}\r\n".encode()]
        for arg in args:
            b = arg if isinstance(arg, bytes) else str(arg).encode()
            out.append(f"${len(b)}\r\n".encode() + b + b"\r\n")
        self.sock.sendall(b"".join(out))

    def read(self):
        line = self.rf.readline()
        if not line:
            raise EOFError("redis connection closed")
        kind, rest = line[:1], line[1:-2]
        if kind == b"+":
            return rest.decode()
        if kind == b"-":
            raise IOError(rest.decode())
        if kind == b":":
            return int(rest)
        if kind == b"$":
            n = int(rest)
            if n < 0:
                return None
            return self.rf.read(n + 2)[:-2]
        if kind == b"*":
            n = int(rest)
            return None if n < 0 else [self.read() for _ in range(n)]
        raise IOError(f"unexpected RESP {line!r}")

    def cmd(self, *args):
        self.send(*args)
        return self.read()


def cmd_redis_cmd(a):
    r = Redis(a.host, a.port)
    print(r.cmd(*a.args))
    r.close()


def cmd_redis_xadd(a):
    r = Redis(a.host, a.port)
    for rec in records(a.prefix, a.start, a.count):
        r.cmd("XADD", a.stream, "*", a.field, rec + ("\n" if a.newline else ""))
    r.close()
    log(f"XADDed {a.count} records {a.prefix}[{a.start}..] to {a.stream}")


def cmd_redis_publish(a):
    r = Redis(a.host, a.port)
    receivers = None
    for rec in records(a.prefix, a.start, a.count):
        receivers = r.cmd("PUBLISH", a.channel, rec)
        if a.interval_ms:
            time.sleep(a.interval_ms / 1000)
    r.close()
    log(f"PUBLISHed {a.count} records {a.prefix}[{a.start}..] to {a.channel} "
        f"(last reached {receivers} subscribers)")


def cmd_redis_wait_subscribers(a):
    deadline = time.time() + a.timeout
    while time.time() < deadline:
        r = Redis(a.host, a.port)
        reply = r.cmd("PUBSUB", "NUMSUB", a.channel)
        r.close()
        if int(reply[1]) >= a.count:
            return
        time.sleep(0.2)
    fail(f"fewer than {a.count} subscribers on {a.channel}")


def redis_stream_values(host, port, stream, field):
    r = Redis(host, port)
    entries = r.cmd("XRANGE", stream, "-", "+")
    r.close()
    out = []
    for _id, fields in entries or []:
        kv = dict(zip(fields[::2], fields[1::2]))
        out.append(kv.get(field.encode(), b"<missing field>").decode("utf-8", "replace"))
    return out


def cmd_expect_redis_stream(a):
    expected = []
    for spec in a.expect:
        prefix, start, count = spec.split(":")
        expected += records(prefix, int(start), int(count))
    deadline = time.time() + a.timeout
    got = []
    while time.time() < deadline:
        try:
            got = redis_stream_values(a.host, a.port, a.stream, a.field)
        except (OSError, EOFError):
            got = []
        if len(set(got) & set(expected)) >= len(expected):
            break
        time.sleep(0.2)
    time.sleep(a.grace)
    got = redis_stream_values(a.host, a.port, a.stream, a.field)
    for prefix in a.ignore_prefix or []:
        got = [g for g in got if not g.startswith(prefix + "-")]
    compare_records(f"redis stream {a.stream}", expected, got, ordered=True,
                    allow_duplicates=a.allow_duplicates, allow_missing=a.allow_missing)

def cmd_redis_collect(a):
    write_pid(a.pid)
    exit_at_deadline(a.max_seconds)
    deadline = time.time() + a.max_seconds
    first = True
    while time.time() < deadline:
        try:
            r = Redis(a.host, a.port)
            r.cmd("SUBSCRIBE", a.channel)
        except (OSError, EOFError):
            time.sleep(0.2)
            continue
        if first:
            touch(a.out + ".ready")
            first = False
        r.sock.settimeout(None)  # see cmd_nats_collect
        try:
            while True:
                msg = r.read()
                if isinstance(msg, list) and msg[0] == b"message":
                    append_jsonl(a.out, {"data": base64.b64encode(msg[2]).decode(), "t": time.time()})
        except (OSError, EOFError):
            time.sleep(0.2)
        finally:
            r.close()


# ---------------------------------------------------------------------------
# HTTP / TCP / UDP receivers and senders
# ---------------------------------------------------------------------------
def cmd_http_collect(a):
    write_pid(a.pid)
    out = a.out

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def setup(self):
            super().setup()
            # Headers and body go out in two writes: without TCP_NODELAY,
            # Nagle + delayed ACK add ~40 ms to every request.
            self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

        def handle_any(self):
            n = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(n) if n else b""
            append_jsonl(out, {"method": self.command, "path": self.path,
                               "headers": {k.lower(): v for k, v in self.headers.items()},
                               "data": base64.b64encode(body).decode(), "t": time.time()})
            status = a.status
            self.send_response(status)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"ok")

        do_POST = do_PUT = do_GET = handle_any

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("0.0.0.0", a.port), Handler)
    touch(out + ".ready")
    threading.Timer(a.max_seconds, server.shutdown).start()
    server.serve_forever()


def cmd_tcp_collect(a):
    write_pid(a.pid)
    if a.unix:
        srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        if os.path.exists(a.unix):
            os.unlink(a.unix)
        srv.bind(a.unix)
        os.chmod(a.unix, 0o777)
    else:
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("0.0.0.0", a.port))
    srv.listen(16)
    open(a.out, "ab").close()
    touch(a.out + ".ready")
    deadline = time.time() + a.max_seconds

    def serve(conn):
        with conn:
            while True:
                data = conn.recv(65536)
                if not data:
                    return
                with open(a.out, "ab") as f:
                    f.write(data)

    srv.settimeout(1.0)
    while time.time() < deadline:
        try:
            conn, _ = srv.accept()
        except socket.timeout:
            continue
        threading.Thread(target=serve, args=(conn,), daemon=True).start()


def cmd_udp_collect(a):
    write_pid(a.pid)
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 << 20)
    s.bind(("0.0.0.0", a.port))
    s.settimeout(1.0)
    touch(a.out + ".ready")
    deadline = time.time() + a.max_seconds
    while time.time() < deadline:
        try:
            data, _ = s.recvfrom(65536)
        except socket.timeout:
            continue
        append_jsonl(a.out, {"data": base64.b64encode(data).decode(), "t": time.time()})


def connect_retry(host, port, timeout):
    deadline = time.time() + timeout
    while True:
        try:
            return socket.create_connection((host, port), timeout=5)
        except OSError:
            if time.time() > deadline:
                raise
            time.sleep(0.2)


def cmd_tcp_send(a):
    s = connect_retry(a.host, a.port, a.timeout)
    payload = "".join(r + "\n" for r in records(a.prefix, a.start, a.count)).encode()
    if a.chunk:
        for i in range(0, len(payload), a.chunk):
            s.sendall(payload[i:i + a.chunk])
            time.sleep(0.001)
    else:
        s.sendall(payload)
    if a.hold:
        time.sleep(a.hold)
    s.close()
    log(f"sent {a.count} records {a.prefix}[{a.start}..] over TCP to {a.host}:{a.port}")


def cmd_udp_send(a):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    addr = (socket.gethostbyname(a.host), a.port)
    for r in records(a.prefix, a.start, a.count):
        s.sendto((r + "\n").encode(), addr)
        time.sleep(a.interval_ms / 1000)
    log(f"sent {a.count} datagrams {a.prefix}[{a.start}..] to {a.host}:{a.port}")


def cmd_kill_pids(a):
    for path in a.files:
        try:
            with open(path) as f:
                os.kill(int(f.read().strip()), signal.SIGTERM)
        except (OSError, ValueError):
            pass


# ---------------------------------------------------------------------------
# Checks
# ---------------------------------------------------------------------------
def compare_records(what, expected, got, ordered=True, allow_missing=False,
                    allow_duplicates=False):
    exp_set = set(expected)
    seen = {}
    for g in got:
        seen[g] = seen.get(g, 0) + 1
    missing = [e for e in expected if e not in seen]
    dups = sorted(k for k, v in seen.items() if v > 1)
    extra = sorted(k for k in seen if k not in exp_set)
    in_order = [g for g in got if g in exp_set]
    if allow_duplicates:  # replays: order of first occurrences
        firsts, once = [], set()
        for g in in_order:
            if g not in once:
                once.add(g)
                firsts.append(g)
        in_order = firsts
    order_ok = in_order == sorted(in_order, key=expected.index) if ordered else True
    summary = (f"{what}: expected {len(expected)}, received {len(got)} "
               f"(missing {len(missing)}, duplicates {len(dups)}, unexpected {len(extra)}, "
               f"order {'ok' if order_ok else 'WRONG'})")
    print(f"[driver] {summary}", flush=True)
    problems = []
    if missing and not allow_missing:
        problems.append(f"missing e.g. {missing[:5]}")
    if dups and not allow_duplicates:
        problems.append(f"duplicates e.g. {dups[:5]}")
    if extra:
        problems.append(f"unexpected e.g. {extra[:5]}")
    if not order_ok:
        problems.append("out of order")
    if problems:
        fail(f"{what}: " + "; ".join(problems))
    return missing


def load_received(path, mode):
    """mode: messages (one record per message, trailing newline stripped),
    lines (messages/bytes concatenated, then split on newlines)."""
    if not os.path.exists(path):
        return []
    if path.endswith(".jsonl"):
        msgs = []
        with open(path) as f:
            for line in f:
                if line.strip():
                    msgs.append(base64.b64decode(json.loads(line)["data"]))
    else:
        with open(path, "rb") as f:
            blob = f.read()
        if path.endswith(".gz"):
            try:
                blob = gzip.decompress(blob)
            except (EOFError, OSError, zlib.error):
                return []  # still being written
        msgs = [blob]
    if mode == "messages":
        return [m.decode("utf-8", "replace").rstrip("\n") for m in msgs]
    blob = b"".join(msgs).decode("utf-8", "replace")
    return [line for line in blob.split("\n") if line]


def cmd_expect(a):
    expected = []
    for spec in a.expect:
        prefix, start, count = spec.split(":")
        expected += records(prefix, int(start), int(count))
    deadline = time.time() + a.timeout
    got = []
    while time.time() < deadline:
        got = load_received(a.file, a.mode)
        if len(set(got) & set(expected)) >= len(expected):
            break
        time.sleep(0.2)
    time.sleep(a.grace)
    got = load_received(a.file, a.mode)
    if a.ignore:
        for spec in a.ignore:
            prefix = spec.split(":")[0]
            got = [g for g in got if not g.startswith(prefix + "-")]
    missing = compare_records(a.file, expected, got, ordered=not a.unordered,
                              allow_missing=a.allow_missing)
    if a.report:
        append_jsonl(a.report, {"file": a.file, "expected": len(expected),
                                "received": len(expected) - len(missing), "missing": len(missing)})


def cmd_count(a):
    """Prints how many records with a prefix a receiver file holds."""
    got = load_received(a.file, a.mode)
    print(sum(1 for g in got if g.startswith(a.prefix + "-")))


def cmd_expect_http(a):
    expected = records(a.prefix, a.start, a.count)
    deadline = time.time() + a.timeout
    reqs = []
    while time.time() < deadline:
        if os.path.exists(a.file):
            with open(a.file) as f:
                reqs = [json.loads(line) for line in f if line.strip()]
        if len(reqs) >= len(expected):
            break
        time.sleep(0.2)
    time.sleep(a.grace)
    with open(a.file) as f:
        reqs = [json.loads(line) for line in f if line.strip()]
    got = [base64.b64decode(r["data"]).decode() for r in reqs]
    compare_records(a.file, expected, got, ordered=True)
    for r in reqs:
        if r["method"] != a.method:
            fail(f"HTTP method {r['method']} != {a.method}")
        if r["path"] != a.path:
            fail(f"HTTP path {r['path']} != {a.path}")
        for h in a.header:
            k, v = h.split("=", 1)
            if r["headers"].get(k.lower()) != v:
                fail(f"HTTP header {k}: {r['headers'].get(k.lower())!r} != {v!r}")
    log(f"all {len(reqs)} requests: method {a.method}, path {a.path}, headers {a.header} ok")


def cmd_expect_file(a):
    deadline = time.time() + a.timeout
    while time.time() < deadline and not os.path.exists(a.file):
        time.sleep(0.2)
    if not os.path.exists(a.file):
        fail(f"{a.file} was not written")
    with open(a.file, "rb") as f:
        data = f.read()
    if a.gzip:
        data = gzip.decompress(data)  # handles concatenated members
    with open(a.equals, "rb") as f:
        want = f.read()
    if a.gzip_expected:
        want = gzip.decompress(want)
    if data != want:
        fail(f"{a.file}: {len(data)} bytes differ from {a.equals} ({len(want)} bytes); "
             f"first 120 got {data[:120]!r} want {want[:120]!r}")
    log(f"{a.file} matches {a.equals} ({len(data)} bytes)")


def cmd_wait_file(a):
    deadline = time.time() + a.timeout
    while time.time() < deadline:
        if os.path.exists(a.file) and os.path.getsize(a.file) >= a.min_size:
            return
        time.sleep(0.1)
    fail(f"timed out waiting for {a.file}")


def cmd_prepare(a):
    """Creates (empty) scenario directories writable by the runtime's uid."""
    for d in a.dirs:
        os.makedirs(d, exist_ok=True)
        for entry in os.listdir(d):
            p = os.path.join(d, entry)
            if os.path.isdir(p):
                import shutil
                shutil.rmtree(p)
            else:
                os.unlink(p)
        os.chmod(d, 0o777)


def cmd_write_records(a):
    data = "".join(r + "\n" for r in records(a.prefix, a.start, a.count)).encode()
    if a.gzip:
        data = gzip.compress(data)
    with open(a.out, "wb") as f:
        f.write(data)
    os.chmod(a.out, 0o666)


def cmd_cat(a):
    blob = b""
    for path in a.files:
        with open(path, "rb") as f:
            blob += f.read()
    with open(a.out, "wb") as f:
        f.write(blob)


# ---------------------------------------------------------------------------
# Images and the ONNX model
# ---------------------------------------------------------------------------
def png_encode(width, height, rgb):
    raw = b"".join(b"\x00" + bytes(rgb) * width for _ in range(height))

    def chunk(kind, data):
        return (struct.pack(">I", len(data)) + kind + data +
                struct.pack(">I", zlib.crc32(kind + data) & 0xFFFFFFFF))
    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress(raw)) + chunk(b"IEND", b""))


def png_decode(data):
    """Decodes an 8-bit RGB/RGBA/gray PNG; returns (width, height, channels, rows)."""
    if data[:8] != b"\x89PNG\r\n\x1a\n":
        raise ValueError("not a PNG")
    pos, idat = 8, b""
    while pos < len(data):
        n = struct.unpack(">I", data[pos:pos + 4])[0]
        kind = data[pos + 4:pos + 8]
        body = data[pos + 8:pos + 8 + n]
        if kind == b"IHDR":
            w, h, depth, ctype = struct.unpack(">IIBB", body[:10])
        elif kind == b"IDAT":
            idat += body
        pos += 12 + n
    if depth != 8:
        raise ValueError(f"unsupported depth {depth}")
    ch = {0: 1, 2: 3, 4: 2, 6: 4}[ctype]
    raw = zlib.decompress(idat)
    stride = w * ch
    rows, prev = [], bytearray(stride)
    for y in range(h):
        f = raw[y * (stride + 1)]
        line = bytearray(raw[y * (stride + 1) + 1:(y + 1) * (stride + 1)])
        for i in range(stride):
            left = line[i - ch] if i >= ch else 0
            up = prev[i]
            ul = prev[i - ch] if i >= ch else 0
            if f == 1:
                line[i] = (line[i] + left) & 0xFF
            elif f == 2:
                line[i] = (line[i] + up) & 0xFF
            elif f == 3:
                line[i] = (line[i] + (left + up) // 2) & 0xFF
            elif f == 4:
                p = left + up - ul
                pa, pb, pc = abs(p - left), abs(p - up), abs(p - ul)
                pred = left if pa <= pb and pa <= pc else (up if pb <= pc else ul)
                line[i] = (line[i] + pred) & 0xFF
        rows.append(bytes(line))
        prev = line
    return w, h, ch, rows


def onnx_relu_model():
    """input float[1,3,4,4] -> Relu -> out (same encoding as tests/io's unit test)."""
    def varint(v):
        out = b""
        while v >= 0x80:
            out += bytes([(v & 0x7F) | 0x80])
            v >>= 7
        return out + bytes([v])

    def vfield(f, v):
        return varint(f << 3) + varint(v)

    def lfield(f, b):
        b = b if isinstance(b, bytes) else b.encode()
        return varint((f << 3) | 2) + varint(len(b)) + b

    def value_info(name, dims):
        shape = b"".join(lfield(1, vfield(1, d)) for d in dims)
        tensor_type = vfield(1, 1) + lfield(2, shape)
        return lfield(1, name) + lfield(2, lfield(1, tensor_type))
    node = lfield(1, "input") + lfield(2, "out") + lfield(3, "relu") + lfield(4, "Relu")
    graph = (lfield(1, node) + lfield(2, "g") + lfield(11, value_info("input", [1, 3, 4, 4]))
             + lfield(12, value_info("out", [1, 3, 4, 4])))
    return vfield(1, 7) + lfield(8, vfield(2, 13)) + lfield(7, graph)


def cmd_gen_images(a):
    os.makedirs(a.dir, exist_ok=True)
    with open(os.path.join(a.dir, "relu.onnx"), "wb") as f:
        f.write(onnx_relu_model())
    # A wide image for the letterbox check, and square gray images for the
    # inference chain (gray value 20*i, so the model's output is known).
    with open(os.path.join(a.dir, "wide.png"), "wb") as f:
        f.write(png_encode(16, 8, (255, 0, 0)))
    for i in range(a.count):
        with open(os.path.join(a.dir, f"gray-{i:02d}.png"), "wb") as f:
            f.write(png_encode(8, 8, (20 * i, 20 * i, 20 * i)))
    with open(os.path.join(a.dir, "corrupt.png"), "wb") as f:
        f.write(b"\x89PNG\r\n\x1a\nthis is not really a png")
    for name in os.listdir(a.dir):
        os.chmod(os.path.join(a.dir, name), 0o666)


def cmd_expect_letterbox(a):
    with open(a.file, "rb") as f:
        w, h, ch, rows = png_decode(f.read())
    if (w, h) != (a.width, a.height):
        fail(f"letterboxed image is {w}x{h}, want {a.width}x{a.height}")
    # 16x8 red into 16x16: 4 padding rows (black) above and below, red inside.
    # OpenCV writes BGR as RGB PNG: red stays (255, 0, 0).
    def px(x, y):
        return tuple(rows[y][x * ch:x * ch + 3])
    if px(8, 0) != (0, 0, 0) or px(8, h - 1) != (0, 0, 0):
        fail(f"padding rows are not black: {px(8, 0)} {px(8, h - 1)}")
    if px(8, h // 2) != (255, 0, 0):
        fail(f"center pixel is {px(8, h // 2)}, want red")
    log(f"letterbox output {w}x{h} ch={ch}: black padding, red content ok")


def cmd_expect_inference(a):
    deadline = time.time() + a.timeout
    msgs = []
    while time.time() < deadline:
        msgs = load_received(a.file, "messages")
        if len(msgs) >= a.count:
            break
        time.sleep(0.2)
    time.sleep(a.grace)
    msgs = load_received(a.file, "messages")
    log(f"inference outputs: {len(msgs)} (images sent: {a.count} valid + {a.corrupt} corrupt)")
    if len(msgs) != a.count:
        fail(f"expected {a.count} inference outputs, got {len(msgs)}")
    for i, m in enumerate(msgs):
        doc = json.loads(m)
        out = doc.get("out") or doc.get("output")
        if out is None or out["shape"] != [1, 3, 4, 4] or len(out["data"]) != 48:
            fail(f"output {i}: unexpected JSON {m[:200]}")
        want = 20 * i / 255.0
        if any(abs(v - want) > 1e-3 for v in out["data"]):
            fail(f"output {i}: data {out['data'][:3]}..., want all {want:.4f}")
    log(f"all {len(msgs)} inference outputs have shape [1,3,4,4] and the expected values, in order")


# ---------------------------------------------------------------------------
# Tabular data for the Arrow stages
# ---------------------------------------------------------------------------
NAMES = ["plain", "with,comma", 'with "quotes"', "ünïcödé ✓", "tab\tinside", "", "x" * 40]


def table_rows(n):
    rng = random.Random(42)
    base = datetime.datetime(2026, 1, 2, 3, 4, 5)
    rows = []
    for i in range(n):
        rows.append({
            "id": i * 1000003 - 5,
            "score": None if i % 17 == 3 else (i * 0.25 - 100.5),
            "name": None if i % 13 == 5 else NAMES[i % len(NAMES)] + f"#{i}",
            "ts": None if i % 19 == 7 else (base + datetime.timedelta(seconds=i * 3671)).strftime("%Y-%m-%d %H:%M:%S"),
            "flag": None if i % 23 == 11 else (i % 3 == 0),
            "big": rng.randint(-2**62, 2**62),
        })
    return rows


COLUMNS = ["id", "score", "name", "ts", "flag", "big"]


def write_csv(path, rows):
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(COLUMNS)
    for r in rows:
        w.writerow(["" if r[c] is None else (("true" if r[c] else "false") if c == "flag" else r[c])
                    for c in COLUMNS])
    return buf.getvalue().encode()


def compress(data, path):
    if path.endswith(".gz"):
        return gzip.compress(data)
    if path.endswith(".zst"):
        if zstd is None:
            fail("zstd needs Python 3.14 (compression.zstd)")
        return zstd.compress(data)
    return data


def decompress(data, path):
    if path.endswith(".gz"):
        return gzip.decompress(data)
    if path.endswith(".zst"):
        return zstd.decompress(data)
    return data


def cmd_gen_table(a):
    rows = table_rows(a.rows)
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    if a.format == "csv":
        data = write_csv(a.out, rows)
    else:
        data = "".join(json.dumps({k: r[k] for k in COLUMNS if k != "ts"}, ensure_ascii=False) + "\n"
                       for r in rows).encode()
    with open(a.out, "wb") as f:
        f.write(compress(data, a.out))
    os.chmod(a.out, 0o666)
    log(f"wrote {a.rows} rows to {a.out}")


def norm(col, v):
    if v is None or v == "":
        return None
    if col in ("id", "big"):
        return int(v)
    if col == "score":
        return float(v)
    if col == "flag":
        return {"true": True, "false": False, "1": True, "0": False}[str(v).lower()]
    if col == "ts":
        v = v.replace("T", " ").rstrip("Z")
        if "." in v:
            head, frac = v.split(".", 1)
            if frac.strip("0"):
                return v
            v = head
        return v
    return v


def read_csv_rows(data):
    reader = csv.reader(io.StringIO(data.decode("utf-8")))
    header = next(reader)
    return header, [dict(zip(header, row)) for row in reader]


def cmd_expect_table(a):
    """Compares a CSV written by csv_arrow_sink with the generated rows."""
    deadline = time.time() + a.timeout
    while time.time() < deadline and not os.path.exists(a.file):
        time.sleep(0.2)
    if not os.path.exists(a.file):
        fail(f"{a.file} was not written")
    with open(a.file, "rb") as f:
        data = decompress(f.read(), a.file)
    header, got = read_csv_rows(data)
    cols = [c for c in COLUMNS if c not in (a.drop or [])]
    if a.json:
        cols = [c for c in cols if c != "ts"]
    want = table_rows(a.rows)
    if [h for h in header if h in cols] != cols:
        fail(f"{a.file}: header {header}, want columns {cols}")
    if len(got) != len(want):
        fail(f"{a.file}: {len(got)} rows, want {len(want)}")
    if a.sort:
        got.sort(key=lambda r: int(r["id"]))
    for i, (g, w) in enumerate(zip(got, want)):
        for c in cols:
            gv, wv = norm(c, g.get(c)), norm(c, w[c])
            # The CSV reader keeps empty strings as "" (strings_can_be_null is
            # off), so a null name is indistinguishable from "" after a CSV hop.
            if c == "name" and (gv or None) == (wv or None):
                continue
            if gv != wv:
                fail(f"{a.file}: row {i} column {c}: got {g.get(c)!r}, want {w[c]!r}")
    log(f"{a.file}: {len(got)} rows x {len(cols)} columns match the input")



# ---------------------------------------------------------------------------
# Generated Arrow job flows (JSON, which flow_runtime accepts like YAML)
# ---------------------------------------------------------------------------
S3_OPTIONS = {
    "region": "us-east-1",
    "endpoint_override": "seaweedfs:8333",
    "scheme": "http",
    "credentials_kind": "S3_CREDENTIALS_KIND_EXPLICIT",
    "access_key": "flowpipe-test",
    "secret_key": "flowpipe-test-secret",
    "connect_timeout": 5,
    "request_timeout": 30,
    "retry_max_attempts": 3,
}


def stage_config(path, compression, extra):
    cfg = {"path": path}
    common = {}
    if path.startswith("s3://"):
        common["filesystem"] = "FILE_SYSTEM_S3"
        common["filesystem_options"] = {"s3": dict(S3_OPTIONS)}
    else:
        common["filesystem"] = "FILE_SYSTEM_LOCAL"
    if compression:
        common["compression"] = compression
    cfg["common"] = common
    cfg.update(json.loads(extra) if extra else {})
    return cfg


def cmd_arrow_flow(a):
    """One Arrow source -> one Arrow sink, as a job flow."""
    flow = {
        "name": a.name,
        "execution": {"mode": "EXECUTION_MODE_JOB"},
        "queues": [{"name": "tables", "capacity": 64}],
        "stages": [
            {"name": "source", "type": a.source, "threads": 1, "output_queue": "tables",
             "config": stage_config(a.source_path, a.source_compression, a.source_extra)},
            {"name": "sink", "type": a.sink, "threads": 1, "input_queue": "tables",
             "config": stage_config(a.sink_path, a.sink_compression, a.sink_extra)},
        ],
    }
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    with open(a.out, "w") as f:
        json.dump(flow, f, indent=2)
    os.chmod(a.out, 0o644)

# ---------------------------------------------------------------------------
# S3 (SigV4, path-style) for SeaweedFS
# ---------------------------------------------------------------------------
def s3_request(a, method, path, body=b"", query=""):
    host = a.endpoint
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date, date = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(body).hexdigest()
    canonical_uri = urllib.parse.quote(path, safe="/~")
    headers = f"host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"
    signed = "host;x-amz-content-sha256;x-amz-date"
    creq = f"{method}\n{canonical_uri}\n{query}\n{headers}\n{signed}\n{payload_hash}"
    scope = f"{date}/{a.region}/s3/aws4_request"
    sts = f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{hashlib.sha256(creq.encode()).hexdigest()}"
    key = ("AWS4" + a.secret_key).encode()
    for part in (date, a.region, "s3", "aws4_request"):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    sig = hmac.new(key, sts.encode(), hashlib.sha256).hexdigest()
    conn = http.client.HTTPConnection(host, timeout=30)
    conn.request(method, canonical_uri + (f"?{query}" if query else ""), body=body, headers={
        "x-amz-date": amz_date, "x-amz-content-sha256": payload_hash,
        "Authorization": f"AWS4-HMAC-SHA256 Credential={a.access_key}/{scope}, "
                         f"SignedHeaders={signed}, Signature={sig}"})
    resp = conn.getresponse()
    data = resp.read()
    conn.close()
    return resp.status, data


def cmd_s3(a):
    if a.op == "mb":
        deadline = time.time() + 60
        while True:
            try:
                status, data = s3_request(a, "PUT", f"/{a.bucket}")
            except OSError as e:
                status, data = 0, str(e).encode()
            if status in (200, 409) or time.time() > deadline:
                break
            time.sleep(1)
        if status not in (200, 409):
            fail(f"create bucket {a.bucket}: HTTP {status} {data[:300]!r}")
        log(f"bucket {a.bucket} ready")
    elif a.op == "put":
        with open(a.local, "rb") as f:
            status, data = s3_request(a, "PUT", f"/{a.bucket}/{a.key}", f.read())
        if status != 200:
            fail(f"put {a.key}: HTTP {status} {data[:300]!r}")
    elif a.op == "get":
        status, data = s3_request(a, "GET", f"/{a.bucket}/{a.key}")
        if status != 200:
            fail(f"get s3://{a.bucket}/{a.key}: HTTP {status} {data[:300]!r}")
        with open(a.local, "wb") as f:
            f.write(data)
    elif a.op == "ls":
        q = "list-type=2&prefix=" + urllib.parse.quote(a.key, safe="")
        status, data = s3_request(a, "GET", f"/{a.bucket}", query=q)
        print(data.decode())


# ---------------------------------------------------------------------------
def main():
    p = argparse.ArgumentParser()
    sp = p.add_subparsers(dest="cmd", required=True)

    def nats_args(s):
        s.add_argument("--host", default="nats")
        s.add_argument("--port", type=int, default=4222)

    def redis_args(s):
        s.add_argument("--host", default="redis")
        s.add_argument("--port", type=int, default=6379)

    def rec_args(s):
        s.add_argument("--prefix", required=True)
        s.add_argument("--start", type=int, default=0)
        s.add_argument("--count", type=int, required=True)

    def collect_args(s):
        s.add_argument("--out", required=True)
        s.add_argument("--pid")
        s.add_argument("--max-seconds", type=float, default=300)

    s = sp.add_parser("nats-collect"); nats_args(s); collect_args(s)
    s.add_argument("--subject", required=True); s.set_defaults(fn=cmd_nats_collect)
    s = sp.add_parser("nats-pub"); nats_args(s); rec_args(s)
    s.add_argument("--subject", required=True); s.add_argument("--newline", action="store_true")
    s.add_argument("--interval-ms", type=float, default=0); s.set_defaults(fn=cmd_nats_pub)
    s = sp.add_parser("nats-pub-files"); nats_args(s)
    s.add_argument("--subject", required=True); s.add_argument("files", nargs="+")
    s.set_defaults(fn=cmd_nats_pub_files)
    s = sp.add_parser("js-add-stream"); nats_args(s)
    s.add_argument("--name", required=True); s.add_argument("--subject", required=True)
    s.add_argument("--max-msgs", type=int, default=0); s.add_argument("--durable")
    s.add_argument("--deliver-subject"); s.set_defaults(fn=cmd_js_add_stream)
    s = sp.add_parser("js-pub"); nats_args(s); rec_args(s)
    s.add_argument("--subject", required=True); s.set_defaults(fn=cmd_js_pub)
    s = sp.add_parser("expect-js-stream"); nats_args(s)
    s.add_argument("--prefix"); s.add_argument("--start", type=int, default=0)
    s.add_argument("--count", type=int, default=0)
    s.add_argument("--expect", nargs="*", help="prefix:start:count ...")
    s.add_argument("--ignore", nargs="*"); s.add_argument("--allow-missing", action="store_true")
    s.add_argument("--mode", choices=["messages", "lines"], default="messages")
    s.add_argument("--stream", required=True); s.add_argument("--timeout", type=float, default=20)
    s.set_defaults(fn=cmd_expect_js_stream)

    s = sp.add_parser("redis-cmd"); redis_args(s); s.add_argument("args", nargs="+")
    s.set_defaults(fn=cmd_redis_cmd)
    s = sp.add_parser("redis-xadd"); redis_args(s); rec_args(s)
    s.add_argument("--stream", required=True); s.add_argument("--field", default="data")
    s.add_argument("--newline", action="store_true"); s.set_defaults(fn=cmd_redis_xadd)
    s = sp.add_parser("redis-publish"); redis_args(s); rec_args(s)
    s.add_argument("--channel", required=True); s.add_argument("--interval-ms", type=float, default=0)
    s.set_defaults(fn=cmd_redis_publish)
    s = sp.add_parser("redis-wait-subscribers"); redis_args(s)
    s.add_argument("--channel", required=True); s.add_argument("--count", type=int, default=1)
    s.add_argument("--timeout", type=float, default=20); s.set_defaults(fn=cmd_redis_wait_subscribers)
    s = sp.add_parser("redis-collect"); redis_args(s); collect_args(s)
    s.add_argument("--channel", required=True); s.set_defaults(fn=cmd_redis_collect)
    s = sp.add_parser("expect-redis-stream"); redis_args(s)
    s.add_argument("--stream", required=True); s.add_argument("--field", default="data")
    s.add_argument("--expect", nargs="+", required=True, help="prefix:start:count ...")
    s.add_argument("--timeout", type=float, default=20); s.add_argument("--grace", type=float, default=0.5)
    s.add_argument("--allow-duplicates", action="store_true")
    s.add_argument("--allow-missing", action="store_true")
    s.add_argument("--ignore-prefix", nargs="*")
    s.set_defaults(fn=cmd_expect_redis_stream)

    s = sp.add_parser("http-collect"); collect_args(s)
    s.add_argument("--port", type=int, required=True); s.add_argument("--status", type=int, default=200)
    s.set_defaults(fn=cmd_http_collect)
    s = sp.add_parser("tcp-collect"); collect_args(s)
    s.add_argument("--port", type=int, default=0); s.add_argument("--unix")
    s.set_defaults(fn=cmd_tcp_collect)
    s = sp.add_parser("udp-collect"); collect_args(s)
    s.add_argument("--port", type=int, required=True); s.set_defaults(fn=cmd_udp_collect)
    s = sp.add_parser("tcp-send"); rec_args(s)
    s.add_argument("--host", required=True); s.add_argument("--port", type=int, required=True)
    s.add_argument("--timeout", type=float, default=20); s.add_argument("--chunk", type=int, default=0)
    s.add_argument("--hold", type=float, default=0); s.set_defaults(fn=cmd_tcp_send)
    s = sp.add_parser("udp-send"); rec_args(s)
    s.add_argument("--host", required=True); s.add_argument("--port", type=int, required=True)
    s.add_argument("--interval-ms", type=float, default=1.0); s.set_defaults(fn=cmd_udp_send)
    s = sp.add_parser("kill-pids"); s.add_argument("files", nargs="*"); s.set_defaults(fn=cmd_kill_pids)

    s = sp.add_parser("expect")
    s.add_argument("--file", required=True)
    s.add_argument("--mode", choices=["messages", "lines"], default="messages")
    s.add_argument("--expect", nargs="+", required=True, help="prefix:start:count ...")
    s.add_argument("--ignore", nargs="*", help="prefix:... records to leave out of the check")
    s.add_argument("--unordered", action="store_true")
    s.add_argument("--allow-missing", action="store_true")
    s.add_argument("--report")
    s.add_argument("--timeout", type=float, default=20); s.add_argument("--grace", type=float, default=0.5)
    s.set_defaults(fn=cmd_expect)
    s = sp.add_parser("count"); s.add_argument("--file", required=True)
    s.add_argument("--mode", choices=["messages", "lines"], default="messages")
    s.add_argument("--prefix", required=True); s.set_defaults(fn=cmd_count)
    s = sp.add_parser("expect-http"); rec_args(s)
    s.add_argument("--file", required=True); s.add_argument("--method", default="POST")
    s.add_argument("--path", default="/"); s.add_argument("--header", nargs="*", default=[])
    s.add_argument("--timeout", type=float, default=20); s.add_argument("--grace", type=float, default=0.5)
    s.set_defaults(fn=cmd_expect_http)
    s = sp.add_parser("expect-file"); s.add_argument("--file", required=True)
    s.add_argument("--equals", required=True); s.add_argument("--gzip", action="store_true")
    s.add_argument("--gzip-expected", action="store_true")
    s.add_argument("--timeout", type=float, default=10); s.set_defaults(fn=cmd_expect_file)
    s = sp.add_parser("wait-file"); s.add_argument("file")
    s.add_argument("--min-size", type=int, default=0)
    s.add_argument("--timeout", type=float, default=20); s.set_defaults(fn=cmd_wait_file)
    s = sp.add_parser("prepare"); s.add_argument("dirs", nargs="+"); s.set_defaults(fn=cmd_prepare)
    s = sp.add_parser("write-records"); rec_args(s)
    s.add_argument("--out", required=True); s.add_argument("--gzip", action="store_true")
    s.set_defaults(fn=cmd_write_records)
    s = sp.add_parser("cat"); s.add_argument("--out", required=True); s.add_argument("files", nargs="+")
    s.set_defaults(fn=cmd_cat)

    s = sp.add_parser("gen-images"); s.add_argument("--dir", required=True)
    s.add_argument("--count", type=int, default=5); s.set_defaults(fn=cmd_gen_images)
    s = sp.add_parser("expect-letterbox"); s.add_argument("--file", required=True)
    s.add_argument("--width", type=int, required=True); s.add_argument("--height", type=int, required=True)
    s.set_defaults(fn=cmd_expect_letterbox)
    s = sp.add_parser("expect-inference"); s.add_argument("--file", required=True)
    s.add_argument("--count", type=int, required=True); s.add_argument("--corrupt", type=int, default=0)
    s.add_argument("--timeout", type=float, default=20); s.add_argument("--grace", type=float, default=1.0)
    s.set_defaults(fn=cmd_expect_inference)

    s = sp.add_parser("gen-table"); s.add_argument("--out", required=True)
    s.add_argument("--rows", type=int, default=3000); s.add_argument("--format", choices=["csv", "json"], default="csv")
    s.set_defaults(fn=cmd_gen_table)
    s = sp.add_parser("expect-table"); s.add_argument("--file", required=True)
    s.add_argument("--rows", type=int, default=3000); s.add_argument("--json", action="store_true")
    s.add_argument("--drop", nargs="*"); s.add_argument("--sort", action="store_true")
    s.add_argument("--timeout", type=float, default=5); s.set_defaults(fn=cmd_expect_table)

    s = sp.add_parser("s3"); s.add_argument("op", choices=["mb", "put", "get", "ls"])
    s.add_argument("--endpoint", default="seaweedfs:8333"); s.add_argument("--region", default="us-east-1")
    s.add_argument("--access-key", default="flowpipe-test"); s.add_argument("--secret-key", default="flowpipe-test-secret")
    s.add_argument("--bucket", required=True); s.add_argument("--key", default="")
    s.add_argument("--local", default=""); s.set_defaults(fn=cmd_s3)

    s = sp.add_parser("arrow-flow"); s.add_argument("--name", required=True)
    s.add_argument("--out", required=True)
    for side in ("source", "sink"):
        s.add_argument(f"--{side}", required=True); s.add_argument(f"--{side}-path", required=True)
        s.add_argument(f"--{side}-compression"); s.add_argument(f"--{side}-extra")
    s.set_defaults(fn=cmd_arrow_flow)

    s = sp.add_parser("expect-js-consumer"); nats_args(s)
    s.add_argument("--stream", required=True); s.add_argument("--durable", required=True)
    s.add_argument("--acked", type=int, required=True); s.add_argument("--timeout", type=float, default=20)
    s.set_defaults(fn=cmd_expect_js_consumer)
    s = sp.add_parser("print-records"); rec_args(s); s.set_defaults(fn=cmd_print_records)
    s = sp.add_parser("expect-kafka"); s.add_argument("--file", required=True)
    s.add_argument("--expect", nargs="+", required=True); s.add_argument("--unordered", action="store_true")
    s.add_argument("--partition", type=int); s.add_argument("--min-partitions", type=int, default=1)
    s.set_defaults(fn=cmd_expect_kafka)
    s = sp.add_parser("save-stdin"); s.add_argument("out")
    s.set_defaults(fn=lambda a: open(a.out, "wb").write(sys.stdin.buffer.read()))

    s = sp.add_parser("alltypes-gen"); s.add_argument("--base", required=True)
    s.set_defaults(fn=lambda a: __import__("alltypes").gen(a.base, a.base.startswith("s3://")))
    s = sp.add_parser("alltypes-flow"); s.add_argument("--base", required=True)
    s.add_argument("--src", required=True, help="format:dir"); s.add_argument("--sink", required=True)
    s.add_argument("--out", required=True); s.add_argument("--names", nargs="*")
    s.set_defaults(fn=lambda a: __import__("alltypes").flow(
        a.base, *a.src.split(":"), *a.sink.split(":"), a.out, a.names))
    s = sp.add_parser("alltypes-check"); s.add_argument("--base", required=True)
    s.add_argument("--report", required=True); s.add_argument("results", nargs="+")
    s.set_defaults(fn=lambda a: __import__("alltypes").check(a.base, a.report, a.results))

    a = p.parse_args()
    a.fn(a)


if __name__ == "__main__":
    main()
