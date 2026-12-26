"""Isolated native hosts using the same lifecycle as Flutter. Loopback only."""
import ctypes
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

if __name__ == "__main__" and len(sys.argv) == 3 and sys.argv[1] == "--host":
    lib = ctypes.CDLL(sys.argv[2])
    lib.engine_stop.restype = None
    assert lib.engine_start() == 0
    print(lib.engine_get_port(), flush=True)
    sys.stdin.readline()
    lib.engine_stop()
    sys.exit(0)

from smoke_native import LoopbackApi
from gateway_codec import pb
from test_gateway_peers import PeerStreamChecks
from websockets.sync.client import connect


class DeviceLifecycle(PeerStreamChecks, unittest.TestCase):
    def setUp(self):
        path = os.environ.get("NATIVE_TEST_LIBRARY")
        if not path:
            self.skipTest("set NATIVE_TEST_LIBRARY to a matching native library")
        self.lib = str(Path(path).resolve(strict=True))
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()

    def launch(self, name, offline=False):
        root = self.root / name
        root.mkdir(exist_ok=True)
        p = subprocess.Popen([sys.executable, "-B", __file__, "--host", self.lib],
                             stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        def stop():
            if not p.stdin.closed:
                p.stdin.close()
                try:
                    self.assertEqual(p.wait(timeout=10), 0)
                finally:
                    if p.poll() is None:
                        p.kill()
                        p.wait()
                    p.stdout.close()
        self.addCleanup(stop)
        api = LoopbackApi()
        api.pid = p.pid
        api.stop = stop
        api.config = dict(client_id=name, document_path=str(root), loopback_only=True,
                          start_offline=offline)
        api.port = int(p.stdout.readline())
        api.call("engine/init", api.config)
        return api

    def wait_peer(self, local, name, online=True):
        end = time.monotonic()+16
        while time.monotonic()<end:
            for device in local.call("devices")["devices"]:
                if device["client_id"] == name and device["online"] == online:
                    return device
            time.sleep(.08)
        self.fail("device did not reach expected connection state")

    @unittest.skipUnless(sys.platform == "darwin" and os.getenv("CHECK_MEDIA_FDS") == "1",
                         "opt-in macOS sender file handle checks")
    def test_release_media_streams(self):
        import http.client
        import http.server
        import threading
        from smoke_native import Origin

        a, b = self.launch("A"), self.launch("B")
        x, y = (host.call("devices/start", {}) for host in (a, b))
        a.call("devices/pair", dict(y, allow=["view", "play"]))
        b.call("devices/pair", dict(x, allow=["view"]))
        self.wait_peer(b, "A")
        chunk = bytes(range(256)) * 4096
        size = 128 * len(chunk)

        class Video(Origin):
            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Length", str(size))
                self.end_headers()
                for _ in range(size // len(chunk)):
                    self.wfile.write(chunk)

        origin = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Video)
        self.addCleanup(origin.server_close)
        self.addCleanup(origin.shutdown)
        threading.Thread(target=origin.serve_forever, daemon=True).start()
        path = self.root / "A" / "large.mp4"
        source = dict(kind="http", url=f"http://127.0.0.1:{origin.server_port}/large", output=str(path))
        task = a.call("tasks/add", dict(source=source))["task_id"]
        for _ in range(400):
            if a.call("tasks/detail", dict(task_id=task))["state"] == "Completed":
                break
            time.sleep(.05)
        else:
            self.fail("test video did not finish")
        uri = "/api/A/files/" + ".".join(map(str, task)) + ".-1/content"

        def opened(expected):
            start = time.monotonic()
            while True:
                result = subprocess.run(["/usr/sbin/lsof", "-nP", "-a", "-p", str(a.pid),
                                         "-o", "-Ffo", "--", str(path)], text=True, capture_output=True)
                self.assertIn(result.returncode, (0, 1), result.stderr)
                handles = [line for line in result.stdout.splitlines() if line.startswith("f")]
                if len(handles) == expected and (expected or result.returncode == 1):
                    print(f"sender open files={len(handles)}, observed after {time.monotonic()-start:.3f}s", flush=True)
                    return
                if time.monotonic() - start > 4:
                    self.fail(f"expected {expected} open media handles, got {result.stdout!r} {result.stderr!r}")
                time.sleep(.05)

        def play(start):
            conn = http.client.HTTPConnection("127.0.0.1", b.port, timeout=6)
            self.addCleanup(conn.close)
            conn.request("GET", uri, headers={"Range": f"bytes={start}-"})
            body = conn.getresponse()
            self.addCleanup(body.close)
            self.assertEqual(body.status, 206)
            self.assertEqual(body.read(1024), chunk[:1024])
            return conn, body

        opened(0)
        first, old = play(0)
        second, new = play(size // 2)
        opened(2)
        old.close()
        first.close()
        opened(1)
        self.assertEqual(new.read(len(chunk)), chunk[1024:] + chunk[:1024])
        new.close()
        second.close()
        opened(0)
        third, body = play(0)
        opened(1)
        b.call("online", {"online": False, "network_disabled": True})
        opened(0)
        body.close()
        third.close()
        b.call("online", {"online": True, "network_disabled": False})
        self.wait_peer(b, "A")
        last, replay = play(0)
        replay.close()
        last.close()
        opened(0)

    def test_growing_media(self):
        import concurrent.futures
        import http.client
        import http.server
        import threading
        from smoke_native import Origin

        a, b = self.launch("A"), self.launch("B")
        x, y = (host.call("devices/start", {}) for host in (a, b))
        a.call("devices/pair", dict(y, allow=["view", "play"]))
        b.call("devices/pair", dict(x, allow=["view"]))
        self.wait_peer(b, "A")
        remote = LoopbackApi()
        remote.port, remote.config = b.port, a.config
        self.assertEqual(set(remote.call("devices/permissions")), {"view", "play"})
        opened, release = threading.Event(), threading.Event()
        prefix = bytes(range(256)) * 2048
        suffix = b"end!" * 32768
        size = len(prefix) + len(suffix)

        class Video(Origin):
            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Length", str(size))
                self.end_headers()
                self.wfile.write(prefix)
                self.wfile.flush()
                opened.set()
                release.wait(45)
                self.wfile.write(suffix)

        origin = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Video)
        self.addCleanup(origin.server_close)
        self.addCleanup(origin.shutdown)
        self.addCleanup(release.set)
        threading.Thread(target=origin.serve_forever, daemon=True).start()
        source = dict(kind="http", url=f"http://127.0.0.1:{origin.server_port}/video",
                      output=str(self.root / "A" / "growing.mp4"))
        task = a.call("tasks/add", dict(source=source))["task_id"]
        self.assertTrue(opened.wait(5))
        for _ in range(100):
            info = a.call("tasks/detail", dict(task_id=task))["view"]["task"]
            if info["written"] > 0:
                break
            time.sleep(.05)
        self.assertEqual(info["size"], size)
        self.assertTrue(0 < info["written"] < size)
        uri = "/api/A/files/" + ".".join(map(str, task)) + ".-1/content"

        def get(port, interval):
            from contextlib import closing
            with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=35)) as conn:
                conn.request("GET", uri, headers={"Range": interval})
                reply = conn.getresponse()
                self.assertEqual(reply.status, 206)
                return reply.read()

        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            try:
                for port in (a.port, b.port):
                    self.assertEqual(get(port, "bytes=0-4095"), prefix[:4096])
                future = pool.submit(get, b.port, "bytes=-4096")
                with self.assertRaises(concurrent.futures.TimeoutError):
                    future.result(.4)
                if os.environ.get("CHECK_MEDIA_TIMEOUT") == "1":
                    start = time.monotonic()
                    with self.assertRaises((http.client.IncompleteRead, ConnectionResetError, http.client.RemoteDisconnected)):
                        get(a.port, "bytes=-4096")
                    self.assertTrue(24 <= time.monotonic() - start < 33)
                    with self.assertRaises((http.client.IncompleteRead, ConnectionResetError, http.client.RemoteDisconnected)):
                        future.result(6)
                    future = pool.submit(get, b.port, "bytes=-4096")
                    time.sleep(.25)
            finally:
                release.set()
            self.assertEqual(future.result(8), suffix[-4096:])

    def test_native_streams(self):
        a, b = self.launch("A"), self.launch("B")
        x, y = (host.call("devices/start", {}) for host in (a, b))
        self.check_peer_streams(a, x, b, y, self.root / "A")

    def test_restore_and_disable(self):
        a, b = self.launch("A"), self.launch("B")
        x, y = (host.call("devices/start", {}) for host in (a, b))
        a.call("devices/pair", dict(y, allow=["view", "pause"]))
        b.call("devices/pair", dict(x, allow=["view"]))
        self.wait_peer(a, "B")
        a.call("config/get", {"key":"internal/iroh"}, code=3)
        a.call("config/set", {"key":"internal/iroh","value":None}, code=3)
        a.call("config/delete", {"key":"internal/iroh"}, code=3)
        a.stop()
        b.stop()
        a, b = self.launch("A", offline=True), self.launch("B")
        self.assertIsNone(a.call("devices")["addr"])
        a.call("devices/start", {}, code=2)
        a.call("online", {"online":True})
        self.assertEqual(a.call("devices")["addr"]["id"], x["addr"]["id"])
        self.assertEqual(set(self.wait_peer(a, "B")["allow"]), {"pause","view"})
        a.call("online", {"online":False,"network_disabled":True})
        self.assertIsNone(a.call("devices")["addr"])
        self.wait_peer(b, "A", False)
        a.call("online", {"online":True,"network_disabled":False})
        self.wait_peer(a, "B")
        a.call("devices/stop", {})
        a.stop()
        a = self.launch("A")
        self.assertFalse(a.call("devices")["enabled"])
        self.assertEqual(a.call("devices/start", {})["addr"]["id"],x["addr"]["id"])
        self.wait_peer(a, "B")
        a.call("devices/revoke", {"client_id":"B"})
        a.stop()
        a = self.launch("A")
        self.assertEqual(a.call("devices")["devices"], [])

    def test_no_forwarding(self):
        a,b,c = [self.launch(name) for name in "ABC"]
        x,y,z = [host.call("devices/start", {}) for host in (a,b,c)]
        for host,other in ((a,y),(b,x),(b,z),(c,y)):
            host.call("devices/pair", dict(other, allow=["view"]))
        self.wait_peer(b,"A")
        self.wait_peer(b,"C")
        with connect(f"ws://127.0.0.1:{c.port}/api/C/ws",proxy=None,close_timeout=1) as ws:
            self.assertEqual(pb.Event.FromString(ws.recv(timeout=4)).kind,pb.Event.READY)
            a.call("tasks/add",dict(link="http://127.0.0.1:12345/one",directory=a.config["document_path"],paused=True))
            with self.assertRaises(TimeoutError):
                ws.recv(timeout=.6)
            c.call("devices/pair",dict(x,allow=["view"]))
            a.call("devices/pair",dict(z,allow=["view"]))
            self.wait_peer(c,"A")
            deadline=time.monotonic()+5
            while True:
                event=pb.Event.FromString(ws.recv(timeout=max(0,deadline-time.monotonic())))
                if event.client_id=="A" and event.kind==pb.Event.READY:
                    break
            a.call("tasks/add",dict(link="http://127.0.0.1:12345/two",directory=a.config["document_path"],paused=True))
            event=pb.Event.FromString(ws.recv(timeout=5))
            self.assertEqual((event.client_id,event.kind),("A",pb.Event.CHANGED))
            self.assertEqual(b.call("tasks/list",{}),[])
            self.assertEqual(c.call("tasks/list",{}),[])


if __name__ == "__main__":
    unittest.main()
