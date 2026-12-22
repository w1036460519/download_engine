"""Exercise the release library exactly through the exported ABI and loopback API."""
import ctypes
import errno
import hashlib
import http.client
import http.server
import json
import os
from pathlib import Path
import secrets
import socket
import socketserver
import struct
import sys
import tempfile
import threading
import time
import unittest
from contextlib import ExitStack

PAYLOAD = b"native download sample\n" * 1500


class Origin(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Length", str(len(PAYLOAD)))
        self.end_headers()
        self.wfile.write(PAYLOAD)

    def log_message(self, *_):
        pass


class LoopbackApi(unittest.TestCase):
    """Shared management API assertions for native smoke and soak runs."""

    def call(self, path, data=None, *, token=None, code=0, diagnostics=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        body = None if data is None else json.dumps(data).encode()
        try:
            target = path if path.startswith("/") else "/v1/" + path
            conn.request("GET" if body is None else "POST", target, body=body,
                         headers={"Authorization": "Bearer " + (token or self.config["auth_token"])})
            reply = conn.getresponse()
            if token:
                self.assertEqual(reply.status, 401)
                return
            self.assertEqual(reply.status, 200)
            result = json.loads(reply.read())
            self.assertEqual(result["code"], code, (path, result))
            if diagnostics is not None:
                diagnostics.extend(result.get("storage_events", []))
            return result["data"]
        finally:
            conn.close()

    def command(self, cmd):
        r = self.call("commands", {"command": cmd})
        end = time.monotonic() + 10
        while time.monotonic() < end:
            r = self.call("operations", {"operation_id": r["operation_id"]})
            if "Finished" in r["phase"]:
                self.assertEqual(r["phase"]["Finished"], {"Ok": "Applied"})
                return r["operation_id"]
            time.sleep(0.005)
        self.fail("command did not drain")


class NativeTest(LoopbackApi):
    def setUp(self):
        library = ctypes.CDLL(str(LIBRARY.resolve(strict=True)))
        self.start = library.engine_start
        self.start.argtypes = [ctypes.c_char_p]
        self.start.restype = ctypes.c_int32
        self.stop = library.engine_stop
        self.stop.argtypes = []
        self.stop.restype = None
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.addCleanup(self.stop)
        self.root = Path(tmp.name)
        self.config = dict(document_path=tmp.name, client_id="ci", loopback_only=True,
                           auth_token=secrets.token_hex(32), bt_port=54666, ed2k_port=54662)
        self.port = self.launch()

    def launch(self):
        port = self.start(json.dumps(self.config).encode())
        self.assertGreater(port, 0)
        return port

    def test_offline_start_and_repeated_transitions_release_inbound_ports(self):
        self.stop()
        with socket.socket() as bt, socket.socket() as ed:
            bt.bind(("127.0.0.1", 0))
            ed.bind(("127.0.0.1", 0))
            ports = (bt.getsockname(), ed.getsockname())
        self.config.update(bt_inbound=True, ed2k_inbound=True, start_offline=True,
                           bt_port=ports[0][1], ed2k_port=ports[1][1])
        self.port = self.launch()
        self.call("online", {"online": True, "network_disabled": True})
        self.call("online", {"online": True})
        self.assertEqual(self.call("session")["offline_reason"], "user_disabled")
        self.call("online", {"online": True, "network_disabled": False, "mobile_restricted": True})
        self.assertEqual(self.call("session")["offline_reason"], "mobile_data_restricted")
        for _ in range(2):
            session = self.call("session")
            self.assertFalse(session["online"])
            self.assertEqual(set(session["inbound"].values()), {"waiting"})
            for addr in ports:
                with socket.socket() as probe:
                    probe.bind(addr)
            with socket.socket(type=socket.SOCK_DGRAM) as probe:
                probe.bind(ports[0])
            self.call("online", {"online": True})
            self.assertEqual(set(self.call("session")["inbound"].values()), {"listening"})
            self.call("online", {"online": False})

    def test_inbound_handshake_capacity_and_recovery(self):
        self.stop()
        with socket.socket() as free:
            free.bind(("127.0.0.1", 0))
            addr = free.getsockname()
        self.config.update(ed2k_inbound=True, ed2k_port=addr[1])
        self.port = self.launch()
        source = dict(kind="ed2k", link="ed2k://|file|a|1|BDE52CB31DE33E46245E05FBDBD6FB24|/",
                      output=str(self.root / "a"))
        key = self.call("tasks/add", dict(source=source, paused=False))
        deadline = time.monotonic() + 5
        while self.call("tasks/detail", key)["state"] != "Downloading":
            self.assertLess(time.monotonic(), deadline, "ED2K task did not start")
            time.sleep(0.01)
        for _ in range(2):
            self.handshake_batch(addr)
        self.assertEqual(self.call("session")["bt_traffic"]["total"], dict(received=0, sent=0))

    def handshake_batch(self, addr):
        def wait_for_count(count):
            deadline = time.monotonic() + 5
            while True:
                state = self.call("session")["network"]
                if state["inbound"] == count:
                    self.assertEqual(state["occupied"], count)
                    self.assertEqual(state["connected"], 0)
                    self.assertEqual(state["streams"], 0)
                    return
                self.assertLess(time.monotonic(), deadline, state)
                time.sleep(0.01)

        # Half-open Hellos must count against the per-IP limit before a file is selected.
        with ExitStack() as peers:
            for _ in range(8):
                peer = peers.enter_context(socket.create_connection(addr, timeout=3))
                peer.sendall(b"\xe3")
            wait_for_count(8)
            with socket.create_connection(addr, timeout=3) as extra:
                try:
                    self.assertEqual(extra.recv(1), b"")
                except ConnectionResetError:
                    pass
        wait_for_count(0)

    def test_inbound_opt_in_conflict_and_release(self):
        self.assertEqual(self.call("session")["inbound"], {"bt": "disabled", "bt_utp": "disabled", "ed2k": "disabled"})
        self.stop()
        with socket.socket() as busy, socket.socket() as free:
            busy.bind(("127.0.0.1", 0))
            busy.listen()
            free.bind(("127.0.0.1", 0))
            self.config.update(bt_inbound=True, bt_port=busy.getsockname()[1],
                               ed2k_inbound=True, ed2k_port=free.getsockname()[1])
            addr = free.getsockname()
            free.close()
            self.port = self.launch()
            self.assertEqual(self.call("session")["inbound"], {"bt": "unavailable", "bt_utp": "listening", "ed2k": "listening"})
            with socket.create_connection(addr, timeout=3) as peer:
                self.stop()
                try:
                    self.assertEqual(peer.recv(1), b"")
                except ConnectionResetError:
                    pass
        self.config.update(ed2k_inbound=False)
        self.port = self.launch()
        self.assertEqual(self.call("session")["inbound"], {"bt": "listening", "bt_utp": "listening", "ed2k": "disabled"})
        self.stop()
        self.config.update(ed2k_inbound=True, ed2k_port=self.config["bt_port"])
        self.assertEqual(self.start(json.dumps(self.config).encode()), -3)

    def test_bt_udp_busy_does_not_disable_tcp_and_rebinds_after_network_change(self):
        self.stop()
        with socket.socket(type=socket.SOCK_DGRAM) as busy:
            busy.bind(("127.0.0.1", 0))
            addr = busy.getsockname()
            self.config.update(bt_inbound=True, bt_port=addr[1])
            self.port = self.launch()
            self.assertEqual(self.call("session")["inbound"],
                             {"bt": "listening", "bt_utp": "unavailable", "ed2k": "disabled"})
            self.call("online", {"online": False})
            self.assertEqual(self.call("session")["inbound"]["bt_utp"], "waiting")
        self.call("online", {"online": True})
        self.assertEqual(self.call("session")["inbound"]["bt_utp"], "listening")
        self.command({"Pause": {"Protocol": "Bt"}})
        self.assertEqual(self.call("session")["inbound"]["bt_utp"], "waiting")
        self.command({"Resume": {"Protocol": "Bt"}})
        self.assertEqual(self.call("session")["inbound"]["bt_utp"], "listening")
        self.stop()
        with socket.socket(type=socket.SOCK_DGRAM) as released:
            released.bind(addr)

    def test_auth_and_hot_restart(self):
        self.assertLess(self.start(None), 0)
        self.assertLess(self.start(b"{}"), 0)
        self.assertLess(self.start(json.dumps(dict(self.config, auth_token="bad")).encode()), 0)
        self.assertLess(self.start(json.dumps(dict(self.config, client_id="different")).encode()), 0)
        self.assertFalse(self.call("session")["global_paused"])
        self.command({"Pause": "All"})
        previous, old_port = self.config["auth_token"], self.port
        self.config["auth_token"] = secrets.token_hex(32)
        self.port = self.launch()
        self.assertNotEqual(old_port, self.port)
        self.call("session", token=previous)
        self.assertTrue(self.call("session")["global_paused"])
        self.command({"Resume": "All"})
        self.stop()
        self.stop()

    def test_legacy_config_and_routes_cannot_change_the_session(self):
        legacy = dict(self.config, auth_token=secrets.token_hex(32), seed_ratio_limit=3)
        self.assertEqual(self.start(json.dumps(legacy).encode()), -3)
        self.call("/heartbeat", code=5)
        self.call("/config", {"dl_rate_limit": 1}, code=5)
        self.call("/tasks/pause", {}, code=5)
        self.assertFalse(self.call("session")["global_paused"])
        self.assertEqual(self.call("tasks"), [])

    def test_invalid_first_start_does_not_create_trial_storage(self):
        self.stop()
        empty = self.root / "unused"
        empty.mkdir()
        config = dict(self.config, document_path=str(empty))
        for extra in ({"seed_ratio_limit": 3}, {"proxy": None}, {"bt_prt": 5555}):
            with self.subTest(extra=extra):
                self.assertEqual(self.start(json.dumps({**config, **extra}).encode()), -3)
        duplicate = '{"client_id":"other",' + json.dumps(config)[1:]
        self.assertEqual(self.start(duplicate.encode()), -3)
        self.assertEqual(list(empty.iterdir()), [])
        self.port = self.launch()
        self.assertTrue(self.call("session")["online"])

    def test_http_and_recovery(self):
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Origin)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        url = f"http://127.0.0.1:{server.server_port}/file"
        path = self.root / "a.bin"
        source = dict(kind="http", url=url, output=str(path))
        first = self.call("tasks/add", dict(source=source, paused=True))
        again = self.call("tasks/add", dict(source=source))
        self.assertEqual(first, again)
        other = self.call("tasks/add", dict(source=dict(source, url=url + "2"), paused=True))
        self.assertNotEqual(first["task_id"], other["task_id"])
        self.assertNotEqual(first["output"], other["output"])
        self.command({"Remove": other["task_id"]})
        scope = {"Direction": "Download"}
        rate = {"Rate": {"bytes_per_second": 131072, "burst": 65536}}
        rev = self.command({"SetLimit": {"scope": scope, "expected": None, "limit": rate}})
        self.stop()
        self.port = self.launch()
        self.assertEqual(self.call("limits", {"scope": scope})["saved"]["revision"], rev)
        self.assertEqual(len(self.call("tasks")), 1)
        key = {"task_id": first["task_id"]}
        self.call("tasks/restore", dict(key, source={"kind": "http", "url": url}))
        self.assertTrue(self.call("tasks/detail", key)["view"]["task"]["paused"])
        self.command({"Resume": {"Task": first["task_id"]}})
        end = time.monotonic() + 12
        while time.monotonic() < end:
            info = self.call("tasks/detail", key)
            if info["state"] == "Completed":
                break
            time.sleep(0.05)
        self.assertEqual(info["state"], "Completed", info)
        self.assertEqual(path.read_bytes(), PAYLOAD)
        self.assertEqual(self.call("session")["bt_traffic"]["total"], dict(received=0, sent=0))
        if os.name == "posix" and os.geteuid() != 0:
            # A temporarily unreadable completed stream must not prevent another task loading.
            healthy = self.call("tasks/add", dict(source=dict(source, url=url + "2"), paused=True))
            self.stop()
            original = path.stat().st_mode
            try:
                path.chmod(0)
                self.port = self.launch()
                views = {tuple(row["task_id"]): row["view"] for row in self.call("tasks")}
                self.assertTrue(views[tuple(first["task_id"])]["recovery_blocked"])
                self.assertFalse(views[tuple(healthy["task_id"])]["recovery_blocked"])
                self.assertTrue(self.call("tasks/detail", key)["view"]["recovery_blocked"])
                self.call("tasks/restore", dict(key, source={"kind": "http", "url": url}), code=5)
                self.command({"Purge": healthy["task_id"]})
                self.stop()
            finally:
                path.chmod(original)
            self.port = self.launch()
            restored = self.call("tasks/detail", key)
            self.assertFalse(restored["view"]["recovery_blocked"])
            self.assertEqual(restored["state"], "Completed")
            self.assertEqual(path.read_bytes(), PAYLOAD)
        self.command({"Purge": first["task_id"]})
        self.assertFalse(path.exists())
        self.assertEqual(self.call("tasks"), [])

    def test_bt_socket_traffic_matches_tracker_and_peer(self):
        # Independent counts from the other ends of both TCP channels, including
        # metadata, a keep-alive, a complete download, a 1:1 upload and the final announce.
        payload = bytes(range(256)) * 4096
        info = (b"d6:lengthi1048576e4:name1:x12:piece lengthi1048576e6:pieces20:"
                + hashlib.sha1(payload).digest() + b"e")
        digest = hashlib.sha1(info).digest()
        listener = socket.socket()
        self.addCleanup(listener.close)
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        listener.settimeout(8)
        address = b"\x7f\0\0\1" + listener.getsockname()[1].to_bytes(2, "big")
        tracker = dict(received=0, sent=0)
        peer = dict(received=0, sent=0)
        events = []

        class Tracker(socketserver.StreamRequestHandler):
            timeout = 5

            def handle(self):
                line = self.rfile.readline(4096)
                if not line:
                    return
                events.append(line)
                while line:
                    tracker["sent"] += len(line)
                    if line == b"\r\n":
                        break
                    line = self.rfile.readline(4096)
                body = b"d8:intervali600e5:peers6:" + address + b"e"
                reply = (b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: "
                         + str(len(body)).encode() + b"\r\n\r\n" + body)
                tracker["received"] += len(reply)
                self.wfile.write(reply)

        server = socketserver.TCPServer(("127.0.0.1", 0), Tracker)
        self.addCleanup(server.server_close)
        threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True).start()
        self.addCleanup(server.shutdown)
        uri = (f"magnet:?xt=urn:btih:{digest.hex()}"
               f"&tr=http://127.0.0.1:{server.server_address[1]}/announce")
        key = self.call("tasks/add", dict(paused=True,
                        source=dict(kind="public_magnet", uri=uri, directory=str(self.root))))
        self.command({"Policy": [key["task_id"], {"Ratio": 1}]})
        self.command({"Resume": {"Task": key["task_id"]}})

        def wait_for(state):
            end = time.monotonic() + 8
            while time.monotonic() < end:
                detail = self.call("tasks/detail", key)
                if detail["state"] == state:
                    return detail["view"]["task"]
                time.sleep(0.01)
            self.fail(f"expected {state}, got {detail['state']}")

        def handshake(conn, metadata):
            conn.settimeout(5)
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

            def read(n):
                buf = bytearray()
                while len(buf) < n:
                    part = conn.recv(n - len(buf))
                    self.assertTrue(part, "peer closed early")
                    buf.extend(part)
                    peer["sent"] += len(part)
                return bytes(buf)

            def receive():
                size = int.from_bytes(read(4), "big")
                self.assertLessEqual(size, 9 + 16384)
                return read(size)

            def write(data):
                conn.sendall(data)
                peer["received"] += len(data)

            hello = read(68)
            self.assertEqual(hello[28:48], digest)
            flags = b"\0" * 5 + b"\x10\0\0" if metadata else bytes(8)
            write(b"\x13BitTorrent protocol" + flags + digest + b"p" * 20)
            return receive, lambda msg: write(len(msg).to_bytes(4, "big") + msg)

        with listener.accept()[0] as conn:
            receive, send = handshake(conn, True)
            self.assertEqual(receive()[:2], b"\x14\0")
            size = str(len(info)).encode()
            send(b"\x14\0d1:md11:ut_metadatai7ee13:metadata_sizei" + size + b"ee")
            self.assertEqual(receive()[:2], b"\x14\x07")
            send(b"\x14\1d8:msg_typei1e5:piecei0e10:total_sizei" + size + b"ee" + info)
            wait_for("AwaitingLayout")
        path = self.root / "x"
        self.call("bt/bind", dict(key, outputs=[str(path)], torrent_path=str(self.root / "x.torrent")))
        with listener.accept()[0] as conn:
            receive, send = handshake(conn, False)
            self.assertEqual(receive(), b"\x05\0")
            send(b"\x05\x80")
            self.assertEqual(receive(), b"\x02")
            send(b"")
            send(b"\x01")
            offset = 0
            while offset < len(payload):
                op, piece, start, length = struct.unpack(">BIII", receive())
                self.assertEqual((op, piece, start), (6, 0, offset))
                self.assertTrue(0 < length <= 16384)
                send(struct.pack(">BII", 7, piece, start) + payload[start:start + length])
                offset += length
            self.assertEqual(receive(), b"\x04" + bytes(4))
            self.assertEqual(receive(), b"\x03")
            wait_for("Seeding")
            send(b"\x02")
            self.assertEqual(receive(), b"\x01")
            for start in range(0, len(payload), 16384):
                send(struct.pack(">BIII", 6, 0, start, 16384))
                self.assertEqual(receive(), struct.pack(">BII", 7, 0, start) + payload[start:start + 16384])
            task = wait_for("Completed")
            self.assertEqual(task["uploaded"], len(payload))
            while chunk := conn.recv(4096):
                peer["sent"] += len(chunk)
        self.assertEqual(path.read_bytes(), payload)
        self.assertEqual(task["verified"], len(payload))
        quality = self.call("session")["bt_quality"]
        self.assertEqual(quality["version"], 1)
        self.assertEqual(quality["metadata"]["verified"], 1)
        self.assertEqual(quality["direct"]["delivered"], 1)
        self.assertEqual(quality["rates"]["punch"], {"successes": 0, "settled": 0})
        again = self.call("session")["bt_quality"]
        self.assertEqual(quality["run"], again["run"])
        self.assertGreater(again["sequence"], quality["sequence"])
        self.assertEqual(again["direct"]["delivered"], 1)
        end = time.monotonic() + 8
        while True:
            session = self.call("session")
            traffic = session["bt_traffic"]
            if any(b"event=stopped" in e for e in events) and traffic["tracker_http"] == tracker:
                break
            self.assertLess(time.monotonic(), end, (traffic, tracker, len(events)))
            time.sleep(0.01)
        self.assertTrue(any(b"event=started" in e for e in events))
        self.assertTrue(any(b"event=completed" in e for e in events))
        self.assertEqual(traffic["peer_tcp"], peer)
        self.assertEqual(traffic["body"], dict(received=len(payload), sent=len(payload)))
        self.assertEqual(traffic["total"], {k: tracker[k] + peer[k] for k in tracker})
        # Committed paths require both the original source and the verified archive.
        query = dict(key, uri=uri, directory=str(self.root), torrent_path=str(self.root / "x.torrent"))
        self.assertEqual(self.call("bt/files", query)["outputs"], [str(path)])
        self.call("bt/files", dict(query, uri=uri + "&dn=other"), code=5)
        self.call("bt/files", dict(query, directory=str(self.root / "other")), code=5)
        self.call("bt/files", dict(query, uri=None), code=3)
        self.assertNotIn("outputs", self.call("bt/files", {"torrent_path": query["torrent_path"]}))

    def test_tracker_health_uses_announces_and_never_exposes_addresses(self):
        requests = []

        class Tracker(Origin):
            def do_GET(self):
                path = self.path.split("?", 1)[0]
                requests.append(path)
                body = (b"d14:failure reason6:secrete" if path == "/a"
                        else b"d8:intervali600e5:peers0:e")
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Tracker)
        self.addCleanup(server.server_close)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        base = f"http://127.0.0.1:{server.server_port}"
        uri = ("magnet:?xt=urn:btih:" + "ab" * 20 + "&tr=http://blocked.invalid/announce"
               + f"&tr={base}/a&tr={base}/a&tr={base}/b?pass=secret")
        key = self.call("tasks/add", dict(paused=True,
                        source=dict(kind="public_magnet", uri=uri, directory=str(self.root))))
        self.assertEqual(len(self.call("bt/trackers", key)), 3)
        self.assertTrue(self.call("tasks/detail", key)["announce_after_complete"])
        report = self.call("bt/trackers/update", dict(
            key, urls=[f"{base}/a", "bad"], announce_after_complete=False))
        self.assertEqual((report["duplicated"], report["invalid"], report["total"]), (1, 1, 3))
        self.assertFalse(self.call("tasks/detail", key)["announce_after_complete"])
        self.assertFalse(requests)
        self.command({"Resume": {"Task": key["task_id"]}})
        deadline = time.monotonic() + 5
        while True:
            states = self.call("bt/trackers", key)
            if states and states[-1]["state"] == "empty" and states[1]["state"] == "rejected":
                break
            self.assertLess(time.monotonic(), deadline, states)
            time.sleep(0.02)
        self.assertEqual([(s["index"], s["state"]) for s in states],
                         [(1, "blocked"), (2, "rejected"), (3, "empty")])
        self.assertEqual(self.call("bt/trackers", key), states)
        self.assertCountEqual(requests, ["/a", "/b"])
        for direction in ["received", "sent"]:
            self.assertEqual(sum(s["traffic"][direction] for s in states),
                             self.call("session")["bt_traffic"]["tracker_http"][direction])
        for sensitive in ["127.0.0.1", "secret", "pass=", "blocked.invalid", "ab" * 20]:
            self.assertNotIn(sensitive, json.dumps(states))
        self.command({"Remove": key["task_id"]})

    def test_bt_selection_is_persistent_and_keeps_full_piece_file(self):
        info = (b"d5:filesld6:lengthi2e4:pathl1:aeed6:lengthi2e4:pathl1:beee"
                b"4:name1:x12:piece lengthi4e6:pieces20:" + hashlib.sha1(b"XYab").digest() + b"e")
        torrent = self.root / "cross.torrent"
        torrent.write_bytes(b"d4:info" + info + b"e")
        uri = "magnet:?xt=urn:btih:" + hashlib.sha1(info).hexdigest() + "&so=1"
        files = self.call("bt/files", dict(torrent_path=str(torrent), uri=uri))["files"]
        self.assertEqual([(f["file_id"], f["selected"]) for f in files], [(0, False), (1, True)])
        a, b = self.root / "a", self.root / "b"
        source = dict(kind="torrent", torrent_path=str(torrent), outputs=[None, str(b)])
        key = self.call("tasks/add", dict(source=source, paused=True))
        self.assertFalse(a.exists())
        self.assertTrue(b.exists())
        parts, = self.root.glob(".*.parts")
        source["outputs"][0] = str(a)
        self.command({"SelectBt": dict(task=key["task_id"], outputs=source["outputs"])})
        self.assertTrue(a.exists())
        self.assertTrue(parts.exists())
        self.stop()
        self.port = self.launch()
        self.call("tasks/restore", dict(key, source=source))
        self.assertEqual(self.call("tasks/detail", key)["view"]["task"]["selected_size"], 4)
        self.command({"Remove": key["task_id"]})
        self.assertFalse(parts.exists())
        self.assertTrue(a.exists() and b.exists())

    def test_storage_error_reaches_host_once_without_names_or_links(self):
        events = []
        path = self.root / "missing-private-dir" / "secret-name"
        source = dict(kind="ed2k", link="ed2k://|file|hidden|1|BDE52CB31DE33E46245E05FBDBD6FB24|/",
                      output=str(path))
        self.call("tasks/add", dict(source=source, paused=True), code=5, diagnostics=events)
        self.assertEqual(len(events), 1)
        event, = events
        self.assertEqual(event["op"], "resolve_parent")
        self.assertEqual(event["kind"], "NotFound")
        self.assertIsInstance(event["code"], int)
        self.assertFalse(event["fallback"])
        for secret in ["secret-name", "missing-private-dir", "BDE52CB31", str(self.root)]:
            self.assertNotIn(secret, json.dumps(events))
        self.assertEqual(self.call("tasks", diagnostics=events), [])
        self.assertEqual(len(events), 1)
        # The next ordinary download still succeeds.
        source["output"] = str(self.root / "ok")
        key = self.call("tasks/add", dict(source=source, paused=True))
        self.command({"Purge": key["task_id"]})

    @unittest.skipUnless(os.name == "posix" and os.geteuid() != 0, "requires unprivileged POSIX access")
    def test_permission_denied_does_not_leave_a_task_or_prevent_retry(self):
        directory = self.root / "readonly"
        directory.mkdir(mode=0o500)
        output = directory / "hidden"
        source = dict(kind="ed2k", link="ed2k://|file|hidden|1|BDE52CB31DE33E46245E05FBDBD6FB24|/",
                      output=str(output))
        events = []
        try:
            self.call("tasks/add", dict(source=source, paused=True), code=5, diagnostics=events)
            self.assertEqual(self.call("tasks"), [])
            self.assertFalse(output.exists())
            event, = events
            self.assertEqual((event["op"], event["kind"], event["code"]),
                             ("create", "PermissionDenied", errno.EACCES))
            self.assertFalse(event["fallback"])
        finally:
            directory.chmod(0o700)
        key = self.call("tasks/add", dict(source=source, paused=True))
        self.assertTrue(output.is_file())
        self.command({"Purge": key["task_id"]})

    def test_p2p_tasks(self):
        pieces = hashlib.sha1(b"x").digest()
        info = b"d6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:" + pieces + b"e"
        torrent = self.root / "sample.torrent"
        torrent.write_bytes(b"d4:info" + info + b"e")
        self.assertTrue(self.call("bt/files", {"torrent_path": str(torrent)})["v1"])
        sources = [
            dict(kind="torrent", torrent_path=str(torrent), outputs=[str(self.root / "x")]),
            dict(kind="public_magnet", directory=str(self.root),
                 uri="magnet:?xt=urn:btih:" + hashlib.sha1(info).hexdigest()),
            dict(kind="ed2k", link="ed2k://|file|a|1|BDE52CB31DE33E46245E05FBDBD6FB24|/",
                 output=str(self.root / "a")),
        ]
        for source in sources:
            key = self.call("tasks/add", dict(source=source, paused=True))
            view = self.call("tasks/detail", key)["view"]
            self.assertTrue(view["task"]["paused"])
            self.assertEqual(view["task"]["policy"], "Unlimited")
            task = key["task_id"]
            self.command({"Policy": [task, {"Ratio": 3}]})
            self.command({"Sharing": [task, False]})
            self.assertTrue(self.call("tasks/detail", key)["view"]["task"]["manual_stop"])
            self.command({"Remove": task})
        self.assertEqual(self.call("tasks"), [])


if __name__ == "__main__":
    LIBRARY = Path(sys.argv.pop(1))
    unittest.main(verbosity=2)
