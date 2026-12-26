"""Run with a debug download-engine binary and requirements-smoke.txt."""
import http.client
import http.server
import json
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import threading
import time
import unittest
from smoke_native import LoopbackApi, Origin, PAYLOAD
from websockets.sync.client import connect
from gateway_codec import pb, decode


class PeerStreamChecks:
    def check_peer_streams(self, a, addr_a, b, addr_b, root, *, origin=None):
        ws = connect(f"ws://127.0.0.1:{b.port}/api/B/ws", proxy=None, close_timeout=1,
                     origin=origin)
        self.addCleanup(ws.close)
        def event(kind, client):
            end = time.monotonic() + 12
            while True:
                e = pb.Event.FromString(ws.recv(timeout=max(0, end-time.monotonic())))
                if (e.kind, e.client_id) == (kind, client):
                    return
        event(pb.Event.READY, "B")
        a.call("devices/pair", dict(addr_b, allow=["view", "pause", "play"]))
        b.call("devices/pair", dict(addr_a, allow=["view"]))
        event(pb.Event.READY, "A")
        remote = LoopbackApi()
        remote.port, remote.config = b.port, a.config
        self.assertEqual(remote.call("tasks/list", {}), [])
        content = PAYLOAD * 384
        class Video(Origin):
            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                self.wfile.write(content)
        origin = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Video)
        self.addCleanup(origin.server_close)
        self.addCleanup(origin.shutdown)
        threading.Thread(target=origin.serve_forever, daemon=True).start()
        src = dict(kind="http", url=f"http://127.0.0.1:{origin.server_port}/clip", output=str(root / "clip.mp4"))
        task = a.call("tasks/add", dict(source=src))["task_id"]
        event(pb.Event.CHANGED, "A")
        self.assertEqual(b.call("tasks/list", {}), [])
        self.assertEqual(remote.call("tasks/list", {})[0]["task_id"], task)
        remote.call("commands", {"command":{"Purge":task}}, code=4)
        remote.call("online", {"online":False}, code=4)
        for _ in range(300):
            if remote.call("tasks/detail", dict(task_id=task))["state"] == "Completed":
                break
            time.sleep(.05)
        uri = "/api/A/files/" + ".".join(map(str, task)) + ".-1/content"
        conn = http.client.HTTPConnection("127.0.0.1", b.port, timeout=6)
        self.addCleanup(conn.close)
        abandoned = http.client.HTTPConnection("127.0.0.1", b.port, timeout=6)
        abandoned.request("GET", uri)
        body = abandoned.getresponse()
        self.assertEqual(body.read(1024), content[:1024])
        # A concurrent seek uses a different stream even for the same file.
        conn.request("GET", uri, headers={"Range":"bytes=10-20"})
        body.close()
        abandoned.close()
        reply = conn.getresponse()
        self.assertEqual(reply.status, 206)
        self.assertEqual(reply.read(), PAYLOAD[10:21])
        conn.request("GET", uri, headers={"Range":"bytes=-4096"})
        self.assertEqual(conn.getresponse().read(), content[-4096:])
        conn.request("HEAD", uri)
        head = conn.getresponse()
        self.assertEqual(int(head.getheader("Content-Length")), len(content))
        self.assertEqual(head.read(), b"")
        a.call("devices/revoke", {"client_id":"B"})
        event(pb.Event.OFFLINE, "A")
        remote.call("tasks/list", {}, code=2)
        self.assertEqual(b.call("tasks/list", {}), [])
        a.call("devices/pair", dict(addr_b, allow=["view"]))
        event(pb.Event.READY, "A")
        self.assertEqual(remote.call("tasks/list", {})[0]["task_id"], task)
        conn.request("GET", uri)
        self.assertEqual(conn.getresponse().status, 403)


class GatewayTest(PeerStreamChecks, unittest.TestCase):
    def start_server(self, name):
        import os
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name).resolve()
        settings = root / "settings.json"
        settings.write_text(json.dumps(dict(document_path=str(root), client_id=name, loopback_only=True)))
        (root / "web").mkdir()
        (root / "web" / "index.html").write_text("Flutter test page")
        api = LoopbackApi()
        api.config = {"client_id": name}
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            api.port = sock.getsockname()[1]
        proc = subprocess.Popen(["target/debug/download-engine"], env=dict(os.environ,
            ENGINE_SETTINGS=str(settings), ENGINE_BIND="127.0.0.1", ENGINE_HOST=f"127.0.0.1:{api.port}",
            UGAPP_PORT_HTTP=str(api.port), ENGINE_WEB=str(root / "web")))
        def stop():
            proc.send_signal(signal.SIGINT)
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise
        self.addCleanup(stop)
        for _ in range(100):
            try:
                return api, api.call("devices/start", {}), root
            except ConnectionRefusedError:
                time.sleep(.05)
        self.fail("server not ready")

    def test_peers(self):
        a, addr_a, root = self.start_server("A")
        b, addr_b, _ = self.start_server("B")
        browser = http.client.HTTPConnection("127.0.0.1", b.port, timeout=5)
        self.addCleanup(browser.close)
        browser.request("GET", "/")
        self.assertEqual(browser.getresponse().read(), b"Flutter test page")
        browser.request("GET", "/api/host")
        self.assertEqual(decode(browser.getresponse().read())["data"], "B")
        browser.request("POST", "/api/B/engine/init", b"", {"Content-Type":"application/x-protobuf"})
        self.assertEqual(browser.getresponse().status, 403)
        self.check_peer_streams(a, addr_a, b, addr_b, root, origin=f"http://127.0.0.1:{b.port}")


if __name__ == "__main__":
    unittest.main()
