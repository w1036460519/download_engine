"""Exercise the release library exactly through the exported ABI and loopback API."""
import ctypes
from gateway_codec import record, pb, decode
from websockets.sync.client import connect
import hashlib
import http.client
import http.server
import json
import os
from pathlib import Path
import secrets
import socket
import socketserver
import sqlite3
import struct
import sys
import tempfile
import threading
import time
import unittest
from contextlib import ExitStack
from urllib.parse import quote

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

    def call(self, path, data=None, *, code=0):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        torrent = b""
        if path == "bt/preview":
            torrent = self.torrent = Path(data["torrent_path"]).read_bytes()
            data = {}
        elif path == "tasks/add" and data.get("source", {}).get("kind") == "imported_torrent":
            torrent = self.torrent
        body = None if data is None else pb.Request(params=record(data), torrent=torrent).SerializeToString()
        try:
            target = "/api/" + self.config["client_id"] + "/" + path.lstrip("/")
            conn.request("GET" if body is None else "POST", target, body=body,
                         headers={"Content-Type": "application/x-protobuf"})
            reply = conn.getresponse()
            self.assertEqual(reply.status, 200)
            raw = reply.read()
            self.assertFalse(pb.Reply.FromString(raw).HasField("diagnostics"), path)
            result = decode(raw)
            self.assertEqual(result["code"], code, (path, result))
            return result["data"]
        finally:
            conn.close()

    def import_source(self, path, selected=None):
        path = path.resolve(strict=True)
        meta = self.call("bt/preview", {"torrent_path": str(path)})
        self.assertIn(len(meta["info_hash"]), (20, 32))
        root = str(path.parent)
        identity = json.dumps([str(path), meta["fingerprint"], root], ensure_ascii=False, separators=(",", ":"))
        return dict(kind="imported_torrent", request=hashlib.sha256(identity.encode()).hexdigest(),
                    fingerprint=meta["fingerprint"], directory=root, name=path.stem,
                    selected=[f["file_id"] for f in meta["files"]] if selected is None else selected)

    def command(self, cmd):
        r = self.call("commands", {"command": cmd})
        self.assertEqual(r["phase"], {"Finished": {"Ok": "Applied"}})
        return r["operation_id"]


class NativeTest(LoopbackApi):
    def setUp(self):
        library = ctypes.CDLL(str(LIBRARY.resolve(strict=True)))
        self.start = library.engine_start
        self.start.argtypes = []
        self.get_port = library.engine_get_port
        self.get_port.argtypes = []
        self.get_port.restype = ctypes.c_int32
        self.start.restype = ctypes.c_int32
        self.stop = library.engine_stop
        self.stop.argtypes = []
        self.stop.restype = None
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.addCleanup(self.stop)
        self.root = Path(tmp.name).resolve()
        self.config = dict(document_path=tmp.name, client_id="ci", loopback_only=True,
                           bt_port=54666, ed2k_port=54662)
        self.port = self.launch()

    def launch(self):
        self.assertEqual(self.start(), 0)
        self.port = self.get_port()
        self.assertGreater(self.port, 0)
        self.call("engine/init", self.config)
        return self.port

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
        key = dict(task_id=self.call("tasks/add", dict(source=source, paused=False))["task_id"])
        deadline = time.monotonic() + 5
        while self.call("tasks/detail", key)["state"] != "Downloading":
            self.assertLess(time.monotonic(), deadline, "ED2K task did not start")
            time.sleep(0.01)
        for _ in range(2):
            self.handshake_batch(addr)
        self.assertNotIn("bt_traffic", self.call("session"))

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
            for _ in range(30):  # 32 inbound slots minus two reserved ED2K callbacks
                peer = peers.enter_context(socket.create_connection(addr, timeout=3))
                peer.sendall(b"\xe3")
            wait_for_count(30)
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
        self.assertEqual(self.start(), 0)
        self.port = self.get_port()
        self.call("engine/init", self.config, code=3)

    def test_bt_udp_busy_does_not_disable_tcp_and_rebinds_after_network_change(self):
        self.stop()
        with socket.socket(type=socket.SOCK_DGRAM) as busy:
            busy.bind(("127.0.0.1", 0))
            addr = busy.getsockname()
            self.config.update(bt_inbound=True, bt_port=addr[1])
            with ExitStack() as stack:
                if socket.has_ipv6:
                    busy6 = stack.enter_context(socket.socket(socket.AF_INET6, socket.SOCK_DGRAM))
                    busy6.bind(("::1", addr[1]))
                self.port = self.launch()
                self.assertEqual(self.call("session")["inbound"],
                                 {"bt": "listening", "bt_utp": "unavailable", "ed2k": "disabled"})
                self.call("online", {"online": False})
                self.assertEqual(self.call("session")["inbound"]["bt_utp"], "waiting")
            if socket.has_ipv6:
                # IPv4 仍被占用，只有 IPv6 可以恢复通告端口。
                self.call("online", {"online": True})
                self.assertEqual(self.call("session")["inbound"]["bt_utp"], "listening")
                self.call("online", {"online": False})
        self.call("online", {"online": True})
        self.assertEqual(self.call("session")["inbound"]["bt_utp"], "listening")
        self.command({"Pause": {"Protocol": "Bt"}})
        self.assertEqual(self.call("session")["inbound"]["bt_utp"], "waiting")
        self.command({"Resume": {"Protocol": "Bt"}})
        self.assertEqual(self.call("session")["inbound"]["bt_utp"], "listening")
        self.stop()
        with socket.socket(type=socket.SOCK_DGRAM) as released:
            released.bind(addr)

    def test_origin_and_hot_restart(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        conn.request("GET", "/api/ci/session", headers={"Origin": "http://example.org"})
        self.assertEqual(conn.getresponse().status, 403)
        conn.close()
        kernel = self.call("session")["kernel"]
        self.assertEqual(kernel["api_version"], 7)
        self.assertTrue(kernel["task_states"])
        self.assertRegex(kernel["version"], r"^\d+\.\d+\.\d+$")
        self.assertIn("build", kernel)
        for config in ({}, dict(self.config, auth_token="bad"), dict(self.config, client_id="different")):
            self.call("engine/init", config, code=3)
        self.assertFalse(self.call("session")["global_paused"])
        self.command({"Pause": "All"})
        old_port = self.port
        self.port = self.launch()
        self.assertEqual(old_port, self.port)
        self.assertTrue(self.call("session")["global_paused"])
        self.command({"Resume": "All"})
        self.stop()
        self.stop()

    def test_legacy_config_and_routes_cannot_change_the_session(self):
        legacy = dict(self.config, auth_token=secrets.token_hex(32), seed_ratio_limit=3)
        self.call("engine/init", legacy, code=3)
        self.call("/heartbeat", code=5)
        self.call("/config", {"dl_rate_limit": 1}, code=5)
        self.call("/tasks/pause", {}, code=5)
        self.call("bt/files", {}, code=5)
        self.call("bt/bind", {}, code=5)
        old = dict(kind="torrent", torrent_path=str(self.root / "old.torrent"), outputs=[])
        self.call("tasks/add", dict(source=old), code=3)
        self.assertFalse(self.call("session")["global_paused"])
        self.assertEqual(self.call("tasks"), [])

    def test_application_database_leaves_other_directories_alone(self):
        self.stop()
        self.assertEqual([path.name for path in self.root.iterdir()], ["application"])
        app = self.root / "application"
        self.assertTrue((app / "db" / "tasks.sqlite3").is_file())
        for folder in ("kernel-trial", "kernel-trial-v3"):
            previous = self.root / folder
            previous.mkdir()
            (previous / "tasks.sqlite3").write_bytes(b"old-task-store")
        unrelated = app / "db" / "other.sqlite3"
        unrelated.write_bytes(b"other")
        self.port = self.launch()
        self.assertEqual(self.call("tasks"), [])
        self.assertEqual(unrelated.read_bytes(), b"other")
        for folder in ("kernel-trial", "kernel-trial-v3"):
            self.assertEqual((self.root / folder / "tasks.sqlite3").read_bytes(), b"old-task-store")

    def test_invalid_first_start_does_not_create_application_storage(self):
        self.stop()
        empty = self.root / "unused"
        empty.mkdir()
        config = dict(self.config, document_path=str(empty))
        self.assertEqual(self.start(), 0)
        self.port = self.get_port()
        for extra in ({"seed_ratio_limit": 3}, {"proxy": None}, {"bt_prt": 5555}):
            with self.subTest(extra=extra):
                self.call("engine/init", {**config, **extra}, code=3)
        self.assertEqual(list(empty.iterdir()), [])
        self.port = self.launch()
        self.assertTrue(self.call("session")["online"])

    def test_unified_link_add_normalizes_once_and_preserves_distinct_addresses(self):
        self.stop()
        self.config["start_offline"] = True
        self.port = self.launch()
        other = self.root / "other"
        other.mkdir()

        def add(link, directory=self.root):
            return self.call("tasks/add", dict(link=link, directory=str(directory), paused=True))

        http = "http://127.0.0.1:45550/中文 文件.iso?value=%26x"
        magnet = "magnet:?xt=urn:btih:387ac91166be0de3f6ab61abc032c9f12e3531c1&dn=中文"
        ed = "ed2k://|file|示例.bin|1|BDE52CB31DE33E46245E05FBDBD6FB24|/"
        records = []
        for raw, encoded in [
            (http, http.replace("中文 文件", quote("中文 文件"))),
            (magnet, magnet.replace("中文", quote("中文")).replace("urn:btih:", "urn%3Abtih%3A")),
            (ed, ed.replace("示例", quote("示例"))),
        ]:
            first = add(raw)
            self.assertEqual(add(encoded), first)
            self.assertEqual(add(quote(raw, safe="")), first)
            self.assertNotEqual(add(raw, other)["task_id"], first["task_id"])
            records.append((raw, first))
        self.assertEqual(Path(records[0][1]["output"]).name, "中文 文件.iso")
        key = dict(task_id=records[0][1]["task_id"])
        self.assertEqual(self.call("tasks/inspect", key)["display"]["link"], http)
        self.assertEqual(Path(records[2][1]["output"]).name, "示例.bin")
        for index, different, name in [
            (0, http.replace("%26x", "&x"), "中文 文件（1）.iso"),
            (2, ed + "|sources,127.0.0.1:65432|/", "示例（1）.bin"),
        ]:
            distinct = add(different)
            self.assertNotEqual(records[index][1]["task_id"], distinct["task_id"])
            self.assertEqual(Path(distinct["output"]).name, name)
        self.stop()
        self.port = self.launch()
        self.assertEqual(len(self.call("tasks")), 7)
        for raw, receipt in records:
            if raw == magnet:
                # One active directory per infohash. Moving back replaces the other instance.
                self.assertNotEqual(add(quote(raw, safe=""))["task_id"], receipt["task_id"])
            else:
                self.assertEqual(add(quote(raw, safe="")), receipt)
        self.assertEqual(len(self.call("tasks")), 7)
        self.assertFalse(list(self.root.rglob("sources-*")))
        self.assertFalse(list(self.root.rglob("*.json")))
        self.assertFalse(list(self.root.rglob("*.removing")))

    def events(self):
        ws = connect(f"ws://127.0.0.1:{self.port}/api/ci/ws", proxy=None, close_timeout=1)
        self.addCleanup(ws.close)
        self.assertEqual(pb.Event.FromString(ws.recv(timeout=5)).kind, pb.Event.READY)
        return ws, ws.socket

    def wait_changed(self, stream):
        self.assertEqual(pb.Event.FromString(stream.recv(timeout=5)).kind, pb.Event.CHANGED)

    def test_websocket_only_wakes_for_writes_and_commands_return_final_results(self):
        self.stop()
        self.config["start_offline"] = True
        self.port = self.launch()
        stream, sock = self.events()
        start = self.call("tasks/changes", {})
        instance = self.call("tasks/add", dict(link="http://127.0.0.1:45550/live",
                                               directory=str(self.root), paused=True))
        key = dict(task_id=instance["task_id"])
        cursor = start["cursor"]
        for action, paused in [(None, True), ("Resume", False), ("Pause", True), ("Remove", None)]:
            if action:
                self.command({action: key["task_id"] if action == "Remove" else {"Task": key["task_id"]}})
            self.wait_changed(stream)
            changes = self.call("tasks/changes", dict(cursor=cursor))
            self.assertFalse(changes["reset"])
            self.assertEqual(changes["task_ids"], [key["task_id"]])
            cursor = changes["cursor"]
            self.assertEqual(len(changes["summaries"]), int(paused is not None))
            if paused is not None:
                summary = changes["summaries"][0]
                self.assertEqual(summary["task_id"], key["task_id"])
                self.assertIs(summary["view"]["task"]["paused"], paused)
                self.assertFalse({"metrics", "connections", "connection_count", "pieces", "session_body"} & summary.keys())
                self.assertNotIn("display", summary)
            row = self.call("tasks/inspect", key)
            if paused is None:
                self.assertIsNone(row)
            else:
                self.assertIs(row["view"]["task"]["paused"], paused)
                self.assertNotIn("connections", row)
                self.assertFalse({"connection_count", "session_body", "announce_after_complete", "output"} & row.keys())
                self.assertEqual(set(row["metrics"]), {"download_history", "completed_at_ms"})
                self.assertIsInstance(row["metrics"]["download_history"], list)
        self.call("commands", {"command": {"Remove": key["task_id"]}}, code=5)
        self.assertEqual(self.call("tasks/list", {}), [])
        # Reads cannot produce another notification and start a request loop.
        with self.assertRaises(TimeoutError):
            stream.recv(timeout=0.45)

    def test_websocket_wakes_for_progress_and_completion_without_command_polling(self):
        # Hold the final response until an entire 64 KiB native HTTP write has been reported.
        block = b"x" * 65536
        release = threading.Event()

        class SplitBody(Origin):
            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Length", str(2 * len(block)))
                self.end_headers()
                self.wfile.write(block)
                self.wfile.flush()
                if release.wait(10):
                    self.wfile.write(block)

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), SplitBody)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.addCleanup(release.set)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        stream, _ = self.events()
        cursor = self.call("tasks/changes", {})["cursor"]
        task = self.call("tasks/add", dict(link=f"http://127.0.0.1:{server.server_port}/progress",
                                           directory=str(self.root)))
        key = dict(task_id=task["task_id"])
        for done in [False, True]:
            # No timer or status request drives this test. Wait for Rust to signal the next read.
            end = time.monotonic() + 8
            while time.monotonic() < end:
                self.wait_changed(stream)
                changes = self.call("tasks/changes", dict(cursor=cursor))
                cursor = changes["cursor"]
                if task["task_id"] not in changes["task_ids"]:
                    continue
                row = self.call("tasks/inspect", key)
                if (row["state"] == "Completed" if done else row["view"]["task"]["written"] == len(block)):
                    break
            else:
                self.fail("Missing progress or completion notification")
            release.set()
        self.assertEqual(Path(task["output"]).read_bytes(), block * 2)

    def test_duplicate_magnet_updates_existing_tracker_plan_offline(self):
        self.stop()
        self.config["start_offline"] = True
        self.port = self.launch()
        raw = "magnet:?xt=urn:btih:387ac91166be0de3f6ab61abc032c9f12e3531c1&dn=a  b"
        t1 = "http://127.0.0.1:45550/a"
        t2 = "http://127.0.0.1:45550/b"
        fields = dict(link=raw, directory=str(self.root))
        first = self.call("tasks/add", dict(fields, trackers=[t1], paused=True))
        for restart in [False, True]:
            if restart:
                self.stop()
                self.port = self.launch()
            before = self.call("tasks/changes", {})
            urls = [t1, t2] if restart else [t1]
            result = self.call("tasks/add", dict(fields, trackers=urls, share_ratio=3,
                                                  announce_after_complete=False))
            self.assertEqual(result, first)
            delta = self.call("tasks/changes", {"cursor": before["cursor"]})
            self.assertEqual(delta["task_ids"], [first["task_id"]])
            self.assertNotIn("bt_traffic", delta)
            detail = self.call("tasks/inspect", first)
            self.assertEqual(detail["view"]["task"]["policy"], {"Ratio": 3})
            self.assertTrue(detail["view"]["task"]["paused"])
            self.assertNotIn("announce_after_complete", detail)
            self.assertFalse(self.call("tasks/detail", first)["announce_after_complete"])
        self.stop()
        self.port = self.launch()
        self.assertNotIn("tracker_update", self.call("tasks/inspect", first)["display"])
        self.assertFalse(self.call("tasks/detail", first)["announce_after_complete"])
        before = self.call("tasks/changes", {})["cursor"]
        updated = self.call("bt/trackers/update", dict(first, urls=[t2], announce_after_complete=True))
        self.assertEqual((updated["duplicated"], updated["total"]), (1, 2))
        self.assertEqual(self.call("tasks/changes", dict(cursor=before))["task_ids"], [first["task_id"]])
        self.assertTrue(self.call("tasks/detail", first)["announce_after_complete"])
        self.assertEqual(len(self.call("tasks/list", {})), 1)

    def test_changes_are_per_client_and_only_missing_tasks_return_null(self):
        self.stop()
        self.config["start_offline"] = True
        self.port = self.launch()
        start = self.call("tasks/changes", {})
        self.assertTrue(start["reset"])
        self.assertEqual(self.call("tasks/list", {}), [])
        entry = self.call("tasks/add", dict(link="http://127.0.0.1:45550/one?token=secret",
                                            directory=str(self.root), paused=True))
        task_id = entry["task_id"]
        key = dict(task_id=task_id)
        changed = self.call("tasks/changes", dict(cursor=start["cursor"]))
        self.assertFalse(changed["reset"])
        self.assertEqual(changed["task_ids"], [task_id])
        self.assertNotIn("secret", json.dumps(changed))
        self.assertNotIn("secret", json.dumps(self.call("tasks")))
        first, = self.call("tasks/list", {})
        self.assertEqual(self.call("tasks/list", dict(task_ids=[task_id])), [first])
        self.assertEqual(self.call("tasks/list", dict(task_ids=[])), [])
        self.assertEqual(first["display"]["name"], "one")
        Path(entry["output"]).unlink()
        paused = self.call("tasks/inspect", key)
        self.assertEqual(paused["display"], first["display"])
        self.assertEqual(paused["state"], "Paused")
        self.assertEqual(paused["view"]["download_rate"], 0)
        self.assertEqual(paused["metrics"]["download_history"], [])
        self.assertIsNone(paused["view"]["task"]["completed_at_ms"])
        self.assertNotIn("connections", paused)
        self.command({"Priority": [task_id, 2]})
        updated = self.call("tasks/changes", dict(cursor=changed["cursor"]))
        self.assertEqual(updated["task_ids"], [task_id])
        self.assertEqual(self.call("tasks/inspect", key)["view"]["priority"], 2)
        self.command({"Remove": task_id})
        for cursor in [updated["cursor"], start["cursor"]]:
            removed = self.call("tasks/changes", dict(cursor=cursor))
            self.assertEqual(removed["task_ids"], [task_id])
            self.assertIsNone(self.call("tasks/inspect", key))
        self.assertEqual(self.call("tasks/changes", dict(cursor=removed["cursor"]))["task_ids"], [])
        self.stop()
        self.port = self.launch()
        self.assertTrue(self.call("tasks/changes", dict(cursor=removed["cursor"]))["reset"])
        self.assertEqual(self.call("tasks/list", {}), [])

    def test_lookup_uses_requested_name_and_keeps_numbered_output(self):
        self.stop()
        self.config["start_offline"] = True
        self.port = self.launch()
        output = self.root / "reserved.bin"
        output.write_bytes(b"original")
        source = dict(kind="http", url="http://127.0.0.1:45550/file", output=str(output))
        self.assertIsNone(self.call("tasks/lookup", dict(source=source)))
        self.assertEqual(self.call("tasks"), [])
        task = self.call("tasks/add", dict(source=source, paused=True))
        self.assertEqual(Path(task["output"]).name, "reserved（1）.bin")
        self.stop()
        self.port = self.launch()
        for path in [output, output.resolve()]:
            self.assertEqual(self.call("tasks/lookup", dict(source=dict(source, output=str(path)))), task)
        other = dict(source, url=source["url"] + "?other")
        self.assertIsNone(self.call("tasks/lookup", dict(source=other)))
        self.assertTrue(self.call("tasks")[0]["view"]["task"]["paused"])
        self.assertEqual(output.read_bytes(), b"original")
        # 两个 URL 去掉 fragment 后请求相同，任务来源仍然不同。
        alias = dict(source, url=source["url"] + "#second")
        second = self.call("tasks/add", dict(source=alias, paused=True))
        self.assertNotEqual(task["task_id"], second["task_id"])
        self.assertNotEqual(task["output"], second["output"])
        self.command({"Remove": second["task_id"]})
        self.command({"Remove": task["task_id"]})
        self.assertIsNone(self.call("tasks/lookup", dict(source=source)))

    def test_purge_drains_active_http_and_releases_the_output(self):
        started = threading.Event()
        released = threading.Event()

        class PartialOrigin(Origin):
            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Length", str(2 * len(PAYLOAD)))
                self.end_headers()
                self.wfile.write(PAYLOAD)
                self.wfile.flush()
                started.set()
                self.connection.settimeout(8)
                try:
                    if self.connection.recv(1) == b"":
                        released.set()
                except ConnectionResetError:
                    released.set()
                except TimeoutError:
                    pass

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), PartialOrigin)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        request = dict(link=f"http://127.0.0.1:{server.server_port}/active", directory=str(self.root))
        task = self.call("tasks/add", request)
        self.assertTrue(started.wait(5))
        path = Path(task["output"])
        self.assertTrue(path.exists())
        cursor = self.call("tasks/changes", {})["cursor"]
        self.command({"Purge": task["task_id"]})
        self.assertTrue(released.wait(3))
        self.assertFalse(path.exists())
        changed = self.call("tasks/changes", dict(cursor=cursor))
        self.assertEqual(changed["task_ids"], [task["task_id"]])
        self.assertIsNone(self.call("tasks/inspect", dict(task_id=task["task_id"])))
        replacement = self.call("tasks/add", dict(request, paused=True))
        self.assertNotEqual(replacement["task_id"], task["task_id"])
        self.assertEqual(replacement["output"], task["output"])

    def test_http_and_recovery(self):
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Origin)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        url = f"http://127.0.0.1:{server.server_port}/file"
        path = self.root / "a.mp4"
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
        self.assertTrue(self.call("tasks/detail", key)["view"]["task"]["paused"])
        self.command({"Resume": {"Task": first["task_id"]}})
        end = time.monotonic() + 12
        while time.monotonic() < end:
            info = self.call("tasks/detail", key)
            if info["state"] == "Completed":
                break
            time.sleep(0.05)
        self.assertEqual(info["state"], "Completed", info)
        uri = "/api/ci/files/" + ".".join(map(str, first["task_id"])) + ".-1/content"
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        self.addCleanup(conn.close)
        for method, interval, status, expected in [
            ("HEAD", "", 200, b""), ("GET", "bytes=4-23", 206, PAYLOAD[4:24]),
            ("GET", "bytes=-8", 206, PAYLOAD[-8:]), ("GET", "bytes=9999999-", 416, b""),
            ("GET", "", 200, PAYLOAD)
        ]:
            conn.request(method, uri, headers={"Range":interval} if interval else {})
            result = conn.getresponse()
            self.assertEqual(result.status, status)
            self.assertEqual(result.read(), expected)
        self.assertEqual(info["session_body"], {"download": len(PAYLOAD)})
        traffic = self.call("traffic", dict(key, direction="Download"))
        self.assertEqual(traffic["layers"][-1]["usage"]["transferred"], info["session_body"]["download"])
        self.assertEqual(path.read_bytes(), PAYLOAD)
        self.assertNotIn("bt_traffic", self.call("session"))
        if os.name == "posix" and os.geteuid() != 0:
            # A completed stream is never opened while loading the task list or restoring its URL.
            healthy = self.call("tasks/add", dict(source=dict(source, url=url + "2"), paused=True))
            self.stop()
            original = path.stat().st_mode
            try:
                path.chmod(0)
                self.port = self.launch()
                views = {tuple(row["task_id"]): row["view"] for row in self.call("tasks")}
                self.assertFalse(views[tuple(first["task_id"])]["recovery_blocked"])
                self.assertFalse(views[tuple(healthy["task_id"])]["recovery_blocked"])
                self.assertEqual(self.call("tasks/detail", key)["view"]["task"]["verified"], len(PAYLOAD))
                self.assertEqual(self.call("tasks/detail", key)["state"], "Completed")
                self.command({"Purge": healthy["task_id"]})
                self.stop()
            finally:
                path.chmod(original)
            self.port = self.launch()
            restored = self.call("tasks/detail", key)
            self.assertFalse(restored["view"]["recovery_blocked"])
            self.assertEqual(restored["state"], "Completed")
            self.assertEqual(restored["session_body"], {"download": 0})
            self.assertEqual(path.read_bytes(), PAYLOAD)
        self.command({"Purge": first["task_id"]})
        self.assertFalse(path.exists())
        self.assertEqual(self.call("tasks"), [])

    def test_independent_kernel_log(self):
        url = "http://127.0.0.1:45550/secret-log-check?token=private"
        self.call("tasks/add", dict(link=url, directory=str(self.root), paused=True))
        self.stop()
        files = list((self.root / "application" / "rust-logs").glob("kernel-*.log"))
        self.assertTrue(files)
        data = "".join(f.read_text() for f in files)
        self.assertIn("INFO kernel session_start", data)
        self.assertNotIn("secret-log-check", data)
        self.assertNotIn(str(self.root), data)
        self.port = self.launch()

    def test_bt_download_upload_and_tracker_lifecycle(self):
        # Verify protocol messages and the committed task across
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
                    if line == b"\r\n":
                        break
                    line = self.rfile.readline(4096)
                body = b"d8:intervali600e5:peers6:" + address + b"e"
                reply = (b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: "
                         + str(len(body)).encode() + b"\r\n\r\n" + body)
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
        # 元数据到达后内核自动绑定文件，轮询可能错过短暂的 AwaitingLayout。
        # 模拟对端尚未发送正文，此时应已进入下载阶段，并选中完整文件。
        task = wait_for("Downloading")
        self.assertEqual(task["selected_size"], len(payload))
        path = self.root / "x"
        query = dict(key, uri=uri, directory=str(self.root))
        layout = self.call("bt/layout", query)
        self.assertTrue(path.samefile(layout["outputs"][0]))
        with listener.accept()[0] as conn:
            receive, send = handshake(conn, False)
            self.assertEqual(receive(), b"\x05\0")
            self.assertGreaterEqual(len(self.call("tasks/detail", key)["connections"]), 1)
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
        self.assertNotIn("bt_quality", self.call("session"))
        end = time.monotonic() + 8
        while not any(b"event=stopped" in e for e in events):
            self.assertLess(time.monotonic(), end, len(events))
            time.sleep(0.01)
        self.assertTrue(any(b"event=started" in e for e in events))
        self.assertTrue(any(b"event=completed" in e for e in events))
        self.assertGreater(peer["received"], len(payload))
        self.assertGreater(peer["sent"], len(payload))
        self.assertNotIn("bt_traffic", self.call("session"))
        # 已提交的输出只能按原始磁链和保存目录查回，无需私有种子副本。
        self.assertEqual(self.call("bt/layout", query), layout)
        self.call("bt/layout", dict(query, uri=uri + "&dn=other"), code=5)
        self.call("bt/layout", dict(query, directory=str(self.root / "other")), code=5)
        self.call("bt/layout", dict(query, uri=None), code=3)
        self.assertFalse(list(self.root.glob("*.torrent")))

        # 完成后离线重启，重复查看详情仍可直接取回文件与校验长度。
        self.stop()
        lines = "".join(f.read_text() for f in (self.root / "application" / "rust-logs").glob("kernel-*.log"))
        for event in ("peer_connected", "peer_first_received", "peer_verified"):
            self.assertIn("op=" + event, lines)
        self.assertIn("op=tracker ", lines)
        self.assertIn("op=peer_step ", lines)
        for noise in ("magnet:?", str(self.root), "127.0.0.1"):
            self.assertNotIn(noise, lines)
        self.config["start_offline"] = True
        self.port = self.launch()
        for _ in range(2):
            detail = self.call("tasks/inspect", key)
            self.assertEqual(detail["state"], "Completed")
            display = detail["display"]
            self.assertEqual(display["outputs"], [str(path)])
            self.assertEqual(display["file_ids"], [0])
            self.assertEqual(display["lengths"], [len(payload)])
            self.assertEqual(display["verified_bytes"], [len(payload)])

        self.assertEqual(self.call("tasks/detail", key)["connections"], [])
        self.assertNotIn("tracker_update", detail["display"])
        self.command({"Priority": [key["task_id"], 2]})
        # 模拟 Flutter 启动前后同步分享设置，未达到目标也不能恢复已完成的任务。
        self.command({"Policy": [key["task_id"], "Unlimited"]})
        self.command({"GlobalSharing": False})
        self.stop()
        self.port = self.launch()
        self.command({"GlobalSharing": True})
        self.command({"Policy": [key["task_id"], {"Ratio": 10}]})
        self.call("online", {"online": True})
        summary, = self.call("tasks/list", {})
        self.assertEqual(summary["state"], "Completed")
        self.assertEqual(summary["view"]["task"]["share"], "Stopped")
        self.assertFalse(summary["view"]["task"]["manual_stop"])
        self.assertEqual(summary["view"]["task"]["policy"], {"Ratio": 10})
        self.assertEqual(summary["view"]["priority"], 2)
        self.assertNotIn("outputs", summary["display"])
        self.assertEqual(self.call("tasks/inspect", key)["display"]["lengths"], [len(payload)])
        self.command({"Remove": key["task_id"]})
        self.assertIsNone(self.call("tasks/inspect", key))
        self.assertEqual(self.call("tasks/list", {}), [])
        self.assertTrue(path.is_file())

    def test_active_magnets_do_not_share_the_metadata_pool(self):
        import soak_peers as wire
        self.command({"SetSlots": {"downloads": 3, "uploads": 8}})
        with ExitStack() as stack:
            tracker = wire.listener(stack)
            peers = wire.listener(stack)
            address = socket.inet_aton("127.0.0.1") + peers.getsockname()[1].to_bytes(2, "big")
            url = f"http://127.0.0.1:{tracker.getsockname()[1]}/announce"
            for i in range(3):
                digest = hashlib.sha1(f"metadata-{i}".encode()).digest()
                link = f"magnet:?xt=urn:btih:{digest.hex()}&tr=" + quote(url, safe="")
                self.call("tasks/add", dict(link=link, directory=str(self.root), paused=False))
                wire.http_reply(wire.accept(stack, tracker), b"d8:intervali600e5:peers6:" + address + b"e")
                peer = wire.accept(stack, peers)
                self.assertEqual(wire.read(peer, 68)[28:48], digest)
                peer.sendall(b"\x13BitTorrent protocol" + bytes(5) + b"\x10\0\0" + digest + b"p"*20)
                self.assertEqual(wire.receive_bt(peer)[:2], b"\x14\0")
                wire.send_bt(peer, b"\x14\0d1:md11:ut_metadatai7ee13:metadata_sizei256ee")
                self.assertEqual(wire.receive_bt(peer)[:2], b"\x14\x07")
            self.assertEqual(self.call("session")["network"]["connected"], 3)
            self.command({"Pause": "All"})
            self.assertEqual(self.call("session")["network"]["connected"], 0)

    def test_bt_admission_precedes_dns_and_resume_restarts_announces(self):
        import select
        import soak_peers as wire
        with ExitStack() as stack:
            self.command({"SetSlots": {"downloads": 1, "uploads": 8}})
            tracker = wire.listener(stack)
            def add(index):
                url = f"http://127.0.0.1:{tracker.getsockname()[1]}/{index}/announce"
                link = f"magnet:?xt=urn:btih:{index:040x}&tr=" + quote(url, safe="")
                return self.call("tasks/add", dict(link=link, directory=str(self.root),
                                 paused=False))["task_id"]

            def started(index):
                conn = wire.accept(stack, tracker)
                head = conn.recv(8192, socket.MSG_PEEK)
                self.assertTrue(head.startswith(f"GET /{index}/announce".encode()))
                self.assertIn(b"event=started", head)
                return conn

            a = add(1)
            wire.http_reply(started(1), b"d8:intervali7200e5:peers0:e")
            b = add(2)
            self.assertFalse(select.select([tracker], [], [], .25)[0])
            self.command({"Pause": {"Task": a}})
            started(2)
            self.command({"Resume": {"Task": a}})
            self.assertFalse(select.select([tracker], [], [], .25)[0])
            self.command({"Pause": {"Task": b}})
            started(1)
            self.command({"Pause": {"Task": a}})
            self.assertEqual(self.call("session")["network"]["discoveries"], 0)

    def test_legacy_bt_snapshot_keeps_peers_and_drops_tracker_deadlines(self):
        self.stop()
        self.config["start_offline"] = True
        self.port = self.launch()
        site = "http://127.0.0.1:45550/announce"
        key = self.call("tasks/add", dict(link="magnet:?xt=urn:btih:" + "ab"*20,
                       directory=str(self.root), trackers=[site], paused=True))
        self.stop()
        db = self.root / "application" / "db" / "tasks.sqlite3"
        task_id = key["task_id"][1]
        def snapshot(conn):
            raw, = conn.execute("SELECT snapshot FROM task_resume WHERE task=?", (task_id,)).fetchone()
            return json.loads(raw)
        with ExitStack() as stack:
            conn = sqlite3.connect(db)
            stack.callback(conn.close)
            data = snapshot(conn)
            self.assertEqual(data["trackers"][0]["announces"], [])
            row = dict(swarm="V1", consecutive_failures=2, next_at_ms=4102444800000)
            data["trackers"][0]["announces"] = [row]
            row.update(attempted=True, state="empty", peers=10, last_announce_at=1234,
                       interval=600, min_interval=120, elapsed_ms=5, seeders=9, leechers=4)
            history = dict(last_attempt_at_ms=1234, next_at_ms=None,
                           transport_failures=1, validation_failures=0)
            data["peers"] = [dict(endpoint="127.0.0.1:51413", history=[dict(history, swarm="V1", delivered=True,
                             sources=dict(explicit=False, tracker=True, pex=False, dht=False))])]
            conn.execute("UPDATE task_resume SET snapshot=? WHERE task=?",
                         (json.dumps(data).encode(), task_id))
            conn.commit()
        self.port = self.launch()
        self.assertEqual(len(self.call("tasks/detail", key)["connections"]), 0)
        for route in ("bt/peers", "bt/trackers"):
            self.call(route, key, code=5)
        updated = self.call("bt/trackers/update", dict(key, urls=[site], announce_after_complete=False))
        self.assertEqual(updated["duplicated"], 1)
        self.stop()
        with ExitStack() as stack:
            conn = sqlite3.connect(db)
            stack.callback(conn.close)
            saved = snapshot(conn)
        self.assertEqual(saved["trackers"][0]["announces"], [])
        self.assertEqual(saved["peers"], [dict(endpoint="127.0.0.1:51413")])

    def test_tracker_settings_work_without_diagnostic_routes(self):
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
        self.assertNotIn("bt_traffic", self.call("tasks/changes", {}))
        self.assertTrue(self.call("tasks/detail", key)["announce_after_complete"])
        report = self.call("bt/trackers/update", dict(
            key, urls=[f"{base}/a", "bad"], announce_after_complete=False))
        self.assertEqual((report["duplicated"], report["invalid"], report["total"]), (1, 1, 3))
        self.assertFalse(self.call("tasks/detail", key)["announce_after_complete"])
        self.assertFalse(requests)
        self.command({"Resume": {"Task": key["task_id"]}})
        deadline = time.monotonic() + 5
        while len(requests) < 2:
            self.assertLess(time.monotonic(), deadline, requests)
            time.sleep(0.02)
        self.assertCountEqual(requests, ["/a", "/b"])
        self.assertNotIn("tracker_update", self.call("tasks/inspect", key)["display"])
        self.command({"Remove": key["task_id"]})

    def test_interleaved_preview_and_last_selection(self):
        self.stop()
        self.config["start_offline"] = True
        self.port = self.launch()
        path = self.root / "a.torrent"
        raw = (b"d4:infod5:filesld6:lengthi2e4:pathl1:aeed6:lengthi2e4:pathl1:beee"
               b"4:name1:x12:piece lengthi4e6:pieces20:" + hashlib.sha1(b"XYab").digest() + b"ee")
        path.write_bytes(raw)
        source = self.import_source(path, [0])
        path.write_bytes(raw.replace(b"name1:x", b"name1:y"))
        self.import_source(path)
        self.torrent = raw
        a = self.call("tasks/add", dict(source=source, paused=True))
        self.assertIsNone(a["outputs"][1])
        source["selected"] = [1]
        b = self.call("tasks/add", dict(source=source, paused=True))
        self.assertEqual(a["task_id"], b["task_id"])
        self.assertIsNone(b["outputs"][0])
        self.assertIsNotNone(b["outputs"][1])
        source["selected"] = [9]
        self.call("tasks/add", dict(source=source, paused=True), code=3)
        self.assertEqual(self.call("bt/outputs", dict(task_id=b["task_id"])), b)

    def test_import_without_original_and_loss_of_acknowledgement(self):
        # 超过普通 JSON 上限的原件仅在预览时由本机读取。无关外层字段不得进入交换内容。
        self.stop()
        self.config["start_offline"] = True
        self.port = self.launch()
        root = self.root.resolve()
        path = root / "preview.torrent"
        info = (b"d5:filesld6:lengthi2e4:pathl1:aeed6:lengthi2e4:pathl1:beee"
                b"4:name1:x12:piece lengthi4e6:pieces20:" + hashlib.sha1(b"XYab").digest() + b"e")
        data = b"d7:comment4194304:" + b"z" * 4194304 + b"4:info" + info + b"e"
        path.write_bytes(data)
        preview = self.call("bt/preview", dict(torrent_path=str(path)))
        self.assertEqual(preview["fingerprint"], hashlib.sha256(data).hexdigest())
        path.rename(root / "user-owned.torrent")
        source = dict(kind="imported_torrent", request=hashlib.sha256(b"request").hexdigest(),
                      fingerprint=preview["fingerprint"], directory=str(root), name="x", selected=[0, 1])
        self.assertIsNone(self.call("tasks/lookup", dict(source=source)))
        self.call("tasks/add", dict(source=dict(source, fingerprint="0"*64), paused=True), code=5)
        self.assertFalse((root / "x").exists())
        first = self.call("tasks/add", dict(source=source, paused=True))
        self.stop()
        self.port = self.launch()
        self.assertEqual(self.call("tasks/lookup", dict(source=source)), first)
        self.assertEqual(self.call("tasks/add", dict(source=source)), first)
        task_id = first["task_id"]
        self.assertEqual(self.call("bt/outputs", dict(task_id=task_id)), first)
        self.assertTrue(self.call("tasks/detail", dict(task_id=task_id))["view"]["task"]["paused"])
        display = self.call("tasks/inspect", dict(task_id=task_id))["display"]
        self.assertEqual(display["verified_bytes"], [0, 0])
        a, b = map(Path, first["outputs"])
        self.assertTrue(a.samefile(root / "x" / "a") and b.samefile(root / "x" / "b"))
        parts = self.root / "application" / ".parts" / hashlib.sha1(info).hexdigest() / "0"
        parts.parent.mkdir(parents=True, exist_ok=True)
        parts.touch(exist_ok=True)
        revision = first["layout_revision"]
        same = dict(task=task_id, outputs=first["outputs"], expected=revision)
        self.command({"SelectBt": same})
        self.assertEqual(self.call("bt/outputs", dict(task_id=task_id)), first)
        self.command({"SelectBt": dict(task=task_id, outputs=[None, str(b)], expected=revision)})
        current = self.call("bt/outputs", dict(task_id=task_id))
        self.assertNotEqual(current["layout_revision"], revision)
        display = self.call("tasks/inspect", dict(task_id=task_id))["display"]
        self.assertEqual(display["verified_bytes"], [None, 0])
        self.call("commands", {"command": {"SelectBt": same}}, code=5)
        self.assertEqual(self.call("bt/outputs", dict(task_id=task_id)), current)
        own = [a, b, parts, a.parent, root, root / "user-owned.torrent"]
        self.assertEqual(self.call("tasks/owned", dict(paths=list(map(str, own)))), [True, True, False, True, True, False])
        self.assertEqual(self.call("tasks/lookup", dict(source=source))["outputs"], [None, str(b)])
        self.command({"Purge": task_id})
        self.assertFalse(any(p.exists() for p in (a, b, parts, a.parent)))
        self.assertTrue((root / "user-owned.torrent").exists())
        self.assertIsNone(self.call("tasks/lookup", dict(source=source)))
        self.assertEqual(self.call("tasks/owned", dict(paths=[str(root)])), [False])
        # 本任务独占的根不能当成另一个任务的父目录，用户后来放入的内容也不能被递归清除。
        self.call("bt/preview", dict(torrent_path=str(root / "user-owned.torrent")))
        second = self.call("tasks/add", dict(source=source, paused=True))
        other = Path(second["outputs"][0]).parent / "user.txt"
        other.write_text("keep")
        nested = dict(kind="http", url="http://127.0.0.1:45550/file", output=str(other.parent / "other"))
        self.call("tasks/add", dict(source=nested, paused=True), code=5)
        self.assertFalse((other.parent / "other").exists())
        self.command({"Purge": second["task_id"]})
        self.assertEqual(other.read_text(), "keep")
        self.assertFalse(Path(second["outputs"][0]).exists())

    def test_ed2k_distinct_sources_share_content_but_not_output(self):
        link = "ed2k://|file|a.bin|1|BDE52CB31DE33E46245E05FBDBD6FB24|/"
        first = dict(kind="ed2k", link=link, output=str(self.root / "a.bin"))
        second = dict(first, link=link+"|sources,127.0.0.1:65432|/")
        a, b = [self.call("tasks/add", dict(source=s, paused=True)) for s in [first, second]]
        self.assertNotEqual(a["task_id"], b["task_id"])
        self.assertEqual([Path(x["output"]).name for x in [a, b]], ["a.bin", "a（1）.bin"])
        self.stop()
        self.port = self.launch()
        for receipt, source in [(a, first), (b, second)]:
            self.assertEqual(self.call("tasks/lookup", dict(source=source)), receipt)
            detail = self.call("tasks/detail", dict(task_id=receipt["task_id"]))
            self.assertEqual(detail["output"], receipt["output"])
            self.assertTrue(detail["view"]["task"]["paused"])

    def test_bt_selection_is_persistent_and_keeps_full_piece_file(self):
        info = (b"d5:filesld6:lengthi2e4:pathl1:aeed6:lengthi2e4:pathl1:beee"
                b"4:name1:x12:piece lengthi4e6:pieces20:" + hashlib.sha1(b"XYab").digest() + b"e")
        torrent = self.root / "cross.torrent"
        torrent.write_bytes(b"d4:info" + info + b"e")
        uri = "magnet:?xt=urn:btih:" + hashlib.sha1(info).hexdigest() + "&so=1"
        source = self.import_source(torrent, selected=[1])
        receipt = self.call("tasks/add", dict(source=source, paused=True))
        key = dict(task_id=receipt["task_id"])
        self.assertIsNone(receipt["outputs"][0])
        b = Path(receipt["outputs"][1])
        a = b.with_name("a")
        self.assertFalse(a.exists())
        self.assertTrue(b.exists())
        parts = self.root / "application" / ".parts" / hashlib.sha1(info).hexdigest() / "0"
        parts.parent.mkdir(parents=True, exist_ok=True)
        parts.touch(exist_ok=True)
        self.command({"SelectBt": dict(task=key["task_id"], expected=receipt["layout_revision"],
                                       outputs=[str(a), str(b)])})
        self.assertTrue(a.exists())
        self.assertTrue(parts.exists())
        self.stop()
        torrent.unlink()
        self.config["start_offline"] = True
        self.port = self.launch()
        self.assertEqual(self.call("tasks/detail", key)["view"]["task"]["selected_size"], 4)
        self.command({"Remove": key["task_id"]})
        self.assertFalse(parts.exists())
        self.assertTrue(a.exists() and b.exists())
        # 仅保留交换元数据，按新磁链的 so 重新计算选择，原目录有文件时只给根目录编号。
        self.stop()
        self.port = self.launch()
        magnet = dict(kind="public_magnet", uri=uri, directory=str(self.root))
        second = self.call("tasks/add", dict(source=magnet, paused=True))
        query = dict(second, uri=uri, directory=str(self.root))
        layout = self.call("bt/layout", query)
        self.assertEqual([(f["file_id"], f["selected"]) for f in layout["files"]], [(0, False), (1, True)])
        self.assertIsNone(layout["outputs"][0])
        self.assertEqual(Path(layout["outputs"][1]).parent.name, "x（1）")
        self.assertEqual(self.call("bt/layout", query), layout)
        self.assertFalse(list(self.root.rglob("*.torrent")))
        self.command({"Purge": second["task_id"]})
        self.assertTrue(a.is_file() and b.is_file())
        self.assertFalse(parts.exists())

    def test_selection_uses_real_ids_numbered_root_and_revision_without_torrent(self):
        # 只选嵌套目录之外的文件。改选要创建新目录，不能覆盖现有内容或占用未编号的根。
        (self.root / "x").mkdir()
        info = (b"d5:filesld6:lengthi2e4:pathl1:aeed6:lengthi2e4:pathl3:sub1:beee"
                b"4:name1:x12:piece lengthi4e6:pieces20:" + hashlib.sha1(b"XYab").digest() + b"e")
        torrent = self.root / "selection.torrent"
        torrent.write_bytes(b"d4:info" + info + b"e")
        receipt = self.call("tasks/add", dict(source=self.import_source(torrent, selected=[0]), paused=True))
        torrent.unlink()
        key = dict(task_id=receipt["task_id"])
        root = Path(receipt["outputs"][0]).parent
        self.assertEqual(root.name, "x（1）")
        self.assertFalse((root / "sub").exists())
        self.command({"Priority": [key["task_id"], 2]})
        initial = self.call("bt/selection", key)
        self.assertEqual(initial["task_id"], key["task_id"])
        self.assertEqual([(f["file_id"], f["selected"]) for f in initial["files"]], [(0, True), (1, False)])
        self.assertEqual(initial["files"][1]["path"][-2:], ["sub", "b"])
        update = dict(key, expected=initial["layout_revision"])
        for invalid in ([], [1, 1], [2]):
            self.call("bt/selection/update", dict(update, selected=invalid), code=3)
        self.call("bt/selection/update", dict(update, selected=[0]))
        self.assertEqual(self.call("bt/selection", key), initial)
        (root / "sub").mkdir()
        self.call("bt/selection/update", dict(update, selected=[1]), code=5)
        self.assertEqual(self.call("bt/selection", key), initial)
        (root / "sub").rmdir()
        self.assertIsNone(self.call("bt/selection/update", dict(update, selected=[1])))
        self.call("bt/selection/update", dict(update, selected=[0]), code=5)
        self.stop()
        self.config["start_offline"] = True
        self.port = self.launch()
        detail = self.call("tasks/inspect", key)
        self.assertEqual(detail["view"]["priority"], 2)
        self.assertEqual(detail["display"]["verified_bytes"], [None, 0])
        self.assertTrue((root / "sub" / "b").samefile(Path(detail["display"]["outputs"][1])))
        self.assertTrue((root / "a").exists())
        self.assertNotEqual(self.call("bt/selection", key)["layout_revision"], update["expected"])
        self.command({"Purge": key["task_id"]})
        self.assertFalse(root.exists())
        self.assertTrue((self.root / "x").is_dir())

    def test_bt_many_outputs_and_parts_survive_restart(self):
        # A single piece spans all files. Rapid creation can give distinct files
        # identical creation timestamps on Windows, including the private .parts.
        names = [f"f{i:02}" for i in range(32)]
        entries = b"".join(b"d6:lengthi1e4:pathl3:" + name.encode() + b"ee" for name in names)
        info = (b"d5:filesl" + entries + b"e4:name1:x12:piece lengthi32e6:pieces20:"
                + hashlib.sha1(bytes(range(32))).digest() + b"e")
        torrent = self.root / "many.torrent"
        torrent.write_bytes(b"d4:info" + info + b"e")
        source = self.import_source(torrent)
        receipt = self.call("tasks/add", dict(source=source, paused=True))
        key = dict(task_id=receipt["task_id"])
        outputs = list(map(Path, receipt["outputs"]))
        self.assertEqual([p.name for p in outputs], names)
        parts = self.root / "application" / ".parts" / hashlib.sha1(info).hexdigest() / "0"
        parts.parent.mkdir(parents=True, exist_ok=True)
        parts.touch(exist_ok=True)
        self.assertTrue(all(p.is_file() and p.stat().st_size == 0 for p in [*outputs, parts]))
        self.stop()
        self.port = self.launch()
        self.assertEqual(self.call("tasks/detail", key)["view"]["task"]["selected_size"], len(outputs))
        self.command({"Remove": key["task_id"]})
        self.assertFalse(parts.exists())
        self.assertTrue(all(p.is_file() for p in outputs))

    def test_offline_restart_and_resume_do_not_touch_missing_outputs(self):
        # A missing output and an unavailable parent must both be invisible to DB-only startup.
        directory = self.root / "held"
        directory.mkdir()
        key = self.call("tasks/add", dict(source=dict(
            kind="ed2k", link="ed2k://|file|held|1|BDE52CB31DE33E46245E05FBDBD6FB24|/",
            output=str(directory / "held")), paused=True))
        task = dict(task_id=key["task_id"])
        output = Path(self.call("tasks/detail", task)["output"])
        self.stop()
        output.unlink()
        self.config.update(start_offline=True)
        for missing_parent in (False, True):
            if missing_parent:
                directory.rmdir()
            self.port = self.launch()
            self.assertEqual(len(self.call("tasks")), 1)
            self.command({"Resume": {"Task": task["task_id"]}})
            view = self.call("tasks/detail", task)["view"]
            self.assertFalse(view["recovery_blocked"])
            self.assertFalse(view["task"]["paused"])
            self.stop()
            self.assertFalse(output.exists())
            self.assertEqual(directory.exists(), not missing_parent)

    def test_purge_skips_unsafe_output_and_emits_removal_and_releases_other_paths(self):
        info = (b"d5:filesld6:lengthi2e4:pathl1:aeed6:lengthi2e4:pathl1:beee"
                b"4:name1:x12:piece lengthi4e6:pieces20:" + hashlib.sha1(b"XYab").digest() + b"e")
        torrent = self.root / "purge.torrent"
        torrent.write_bytes(b"d4:info" + info + b"e")
        source = self.import_source(torrent)
        receipt = self.call("tasks/add", dict(source=source, paused=True))
        task_id = receipt["task_id"]
        key = dict(task_id=task_id)
        a, b = map(Path, receipt["outputs"])
        parts = self.root / "application" / ".parts" / hashlib.sha1(info).hexdigest() / "0"
        parts.parent.mkdir(parents=True, exist_ok=True)
        parts.touch(exist_ok=True)
        a.unlink()
        a.mkdir()
        personal = a / "private.txt"
        personal.write_bytes(b"external")
        cursor = self.call("tasks/changes", {})["cursor"]
        self.command({"Purge": task_id})
        self.assertEqual(personal.read_bytes(), b"external")
        self.assertFalse(b.exists() or parts.exists())
        changed = self.call("tasks/changes", dict(cursor=cursor))
        self.assertEqual(changed["task_ids"], [task_id])
        self.assertIsNone(self.call("tasks/detail", key))
        self.assertIsNone(self.call("tasks/lookup", dict(source=source)))
        self.assertEqual(self.call("tasks"), [])
        self.assertEqual(self.call("tasks/owned", dict(paths=[str(a)])), [False])
        self.stop()
        self.port = self.launch()
        self.assertEqual(self.call("tasks"), [])
        self.assertEqual(personal.read_bytes(), b"external")

    def test_storage_error_keeps_business_code_without_diagnostics(self):
        path = self.root / "missing-private-dir" / "secret-name"
        source = dict(kind="ed2k", link="ed2k://|file|hidden|1|BDE52CB31DE33E46245E05FBDBD6FB24|/",
                      output=str(path))
        self.call("tasks/add", dict(source=source, paused=True), code=5)
        self.assertEqual(self.call("tasks"), [])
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
        try:
            self.call("tasks/add", dict(source=source, paused=True), code=5)
            self.assertEqual(self.call("tasks"), [])
            self.assertFalse(output.exists())
        finally:
            directory.chmod(0o700)
        key = self.call("tasks/add", dict(source=source, paused=True))
        self.assertTrue(output.is_file())
        self.command({"Purge": key["task_id"]})

    @unittest.skipIf(os.name == "posix" and os.geteuid() == 0, "root bypasses directory permissions")
    def test_purge_with_inaccessible_file_never_retries(self):
        directory = self.root / "protected"
        directory.mkdir()
        request = dict(link="http://127.0.0.1:45550/private.bin", directory=str(directory), paused=True)
        entry = self.call("tasks/add", request)
        path = Path(entry["output"])
        task_id = entry["task_id"]
        cursor = self.call("tasks/changes", {})["cursor"]
        with ExitStack() as stack:
            if os.name == "nt":
                # A normal Windows file handle permits reads and writes, but not deletion.
                stack.enter_context(path.open("rb"))
            else:
                directory.chmod(0o500)
                stack.callback(directory.chmod, 0o700)
            self.command({"Purge": task_id})
            self.assertTrue(path.is_file())
        self.assertEqual(self.call("tasks/changes", dict(cursor=cursor))["task_ids"], [task_id])
        self.assertIsNone(self.call("tasks/inspect", dict(task_id=task_id)))
        self.assertEqual(self.call("tasks/owned", dict(paths=[str(path)])), [False])
        self.stop()
        self.port = self.launch()
        self.assertEqual(self.call("tasks/list", {}), [])
        self.assertTrue(path.exists())
        self.assertEqual(Path(self.call("tasks/add", request)["output"]).name, "private（1）.bin")

    def test_global_sharing_preserves_manual_stop_and_list_state(self):
        self.stop()
        self.config["start_offline"] = True
        self.port = self.launch()
        self.assertTrue(self.call("session")["sharing_enabled"])
        self.command({"GlobalSharing": False})
        sources = [
            dict(kind="public_magnet", directory=str(self.root),
                 uri="magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567"),
            dict(kind="ed2k", link="ed2k://|file|a|1|BDE52CB31DE33E46245E05FBDBD6FB24|/",
                 output=str(self.root / "a")),
        ]
        bt, ed = [dict(task_id=self.call("tasks/add", dict(source=source, paused=True))["task_id"]) for source in sources]
        self.command({"Sharing": [bt["task_id"], False]})
        self.stop()
        self.port = self.launch()
        self.assertFalse(self.call("session")["sharing_enabled"])
        rows = self.call("tasks")
        self.assertEqual([row["task_id"] for row in rows], [bt["task_id"], ed["task_id"]])
        for row, manual in zip(rows, [True, False]):
            self.assertTrue(row["view"]["task"]["paused"])
            self.assertNotIn(row["state"], ("AwaitingSource", "Failed"))
            self.assertNotIn("connections", row)
            self.assertNotIn("session_body", row)
            self.assertEqual(row["view"]["task"]["share"], "Stopped")
            self.assertEqual(row["view"]["task"]["manual_stop"], manual)
        self.command({"GlobalSharing": True})
        self.assertEqual(self.call("tasks/detail", bt)["view"]["task"]["share"], "Stopped")
        self.assertEqual(self.call("tasks/detail", ed)["view"]["task"]["share"], "Paused")
        self.assertEqual(self.call("tasks/detail", bt)["session_body"], {"download": 0, "upload": 0})

    def test_p2p_tasks(self):
        pieces = hashlib.sha1(b"x").digest()
        info = b"d6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:" + pieces + b"e"
        torrent = self.root / "sample.torrent"
        torrent.write_bytes(b"d4:info" + info + b"e")
        sources = [
            self.import_source(torrent),
            dict(kind="public_magnet", directory=str(self.root),
                 uri="magnet:?xt=urn:btih:" + hashlib.sha1(info).hexdigest()),
            dict(kind="ed2k", link="ed2k://|file|a|1|BDE52CB31DE33E46245E05FBDBD6FB24|/",
                 output=str(self.root / "a")),
        ]
        for source in sources:
            self.assertIsNone(self.call("tasks/lookup", dict(source=source)))
            key = self.call("tasks/add", dict(source=source, paused=True))
            self.assertEqual(self.call("tasks/lookup", dict(source=source)), key)
            key = dict(task_id=key["task_id"])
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
