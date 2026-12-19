"""Exercise the release library exactly through the exported ABI and loopback API."""
import ctypes
import hashlib
import http.client
import http.server
import json
from pathlib import Path
import secrets
import sys
import tempfile
import threading
import time
import unittest

PAYLOAD = b"native download sample\n" * 1500


class Origin(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Length", str(len(PAYLOAD)))
        self.end_headers()
        self.wfile.write(PAYLOAD)

    def log_message(self, *_):
        pass


class NativeTest(unittest.TestCase):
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

    def call(self, path, data=None, *, token=None, code=0):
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
            time.sleep(0.02)
        self.fail("command did not drain")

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
        self.command({"Purge": first["task_id"]})
        self.assertFalse(path.exists())
        self.assertEqual(self.call("tasks"), [])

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
