"""Measure a Release native library under repeated loopback load on macOS or Linux."""
import argparse
import csv
import json
from pathlib import Path
import secrets
import select
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, contextmanager

import soak_peers as wire
from smoke_native import LoopbackApi, PAYLOAD

PEERS = 6  # With HTTP and ED2K this fills the per-IP cap of eight.


def exchange(host, command):
    host.stdin.write(command)
    host.stdin.flush()
    if not select.select([host.stdout], [], [], 15)[0]:
        raise TimeoutError("native host did not respond")
    line = host.stdout.readline()
    if not line:
        raise RuntimeError("native host ended unexpectedly")
    return [int(n) for n in line.split()]


@contextmanager
def launch(root, library, ed):
    binary = root / "soak_host"
    subprocess.run(["cc", "-std=gnu11", "-O2", "-Wall", "-Wextra", "-Werror",
                    str(Path(__file__).with_name("soak_host.c")), "-ldl", "-o", binary], check=True)
    api = LoopbackApi()
    with ExitStack() as probes:
        bt_port, ed_port = (wire.listener(probes).getsockname()[1] for _ in range(2))
        udp = probes.enter_context(socket.socket(type=socket.SOCK_DGRAM))
        udp.bind(("127.0.0.1", bt_port))
    api.config = dict(document_path=str(root), client_id="soak", loopback_only=True,
                      bt_port=bt_port, ed2k_port=ed_port,
                      bt_inbound=True, ed2k_inbound=True, ed2k_peers=[f"127.0.0.1:{ed}"])
    with subprocess.Popen([binary, library], stdin=subprocess.PIPE, stdout=subprocess.PIPE) as host:
        try:
            api.port, = exchange(host, json.dumps(api.config).encode() + b"\n")
            api.assertGreater(api.port, 0)
            api.call("engine/init", api.config)
            api.assertEqual(api.call("session")["kernel"]["api_version"], 7)
            api.assertTrue((root / "application" / "db" / "tasks.sqlite3").is_file())
            yield api, host
        finally:
            host.stdin.close()
            try:
                host.wait(timeout=15)
            except subprocess.TimeoutExpired:
                host.kill()
                raise
        api.assertEqual(host.returncode, 0)


def until(api, path, matches):
    deadline = time.monotonic() + 10
    while True:
        data = api.call(path)
        if matches(data):
            return data
        if time.monotonic() >= deadline:
            raise TimeoutError(f"{path} did not settle: {data}")
        time.sleep(0.01)


def remove(api, keys):
    for key in keys:
        api.command({"Remove": key["task_id"]})
    api.assertEqual(api.call("tasks"), [])


def batch(api, folder, count, url, sample):
    keys = []
    for i in range(count):
        name = f"file{i}"
        if i % 3 == 0:
            path, _ = wire.torrent(folder, name)
            request = dict(source=api.import_source(path))
        elif i % 3 == 1:
            request = dict(link=f"ed2k://|file|{name}|26|{i:032X}|/", directory=str(folder))
        else:
            request = dict(link=f"{url}/{name}", directory=str(folder))
        keys.append(api.call("tasks/add", dict(request, paused=True)))
    api.assertEqual(len(api.call("tasks")), count)
    sample("batch")
    remove(api, keys)
    sample("removed")


def drained(s):
    if any(s["active"].values()) or any(s["windows"].values()):
        return False
    for direction in ("control_upload", "control_download"):
        control = s[direction]
        if control["waiting"] or control["messages"]["held"] or control["bytes"]["held"]:
            return False
    return not any(v for k, v in s["network"].items() if k not in ("epoch", "recent_dials"))


def transfer(api, folder, ed, http, url, hold, payload, sample):
    keys = []
    expected = {}
    with ExitStack() as stack:
        tracker, pool = wire.listener(stack), wire.listener(stack)
        announce = f"http://127.0.0.1:{tracker.getsockname()[1]}/announce".encode()
        peers = []
        for i in range(PEERS):
            name = f"piece{i}"
            path, digest = wire.torrent(folder, name, announce, payload)
            source = api.import_source(path)
            keys.append(api.call("tasks/add", dict(source=source, paused=False)))
            expected[folder / name] = payload
            peers.append(wire.bt_peer(stack, api, tracker, pool, digest))

        link = f"ed2k://|file|sample.bin|26|{wire.ED_HASH.hex()}|/"
        for name, data, address in [
            ("sample.bin", wire.ED_DATA, link),
            ("origin", PAYLOAD, url + "/origin"),
        ]:
            expected[folder / name] = data
            keys.append(api.call("tasks/add", dict(link=address, directory=str(folder), paused=False)))
        ed_peer, origin = wire.accept(stack, ed), wire.accept(stack, http)
        until(api, "session", lambda s: s["network"]["occupied"] == PEERS + 2)
        sample("busy")
        time.sleep(hold)
        wire.http_reply(origin)
        wire.download_ed(api, ed_peer)
        wire.download_bt(api, peers, payload)

        def verified(rows):
            tasks = [row["view"]["task"] for row in rows]
            return len(tasks) == len(keys) and all(t["verified"] == t["size"] for t in tasks)

        until(api, "tasks", verified)
        for path, data in expected.items():
            api.assertTrue(path.read_bytes() == data, f"incorrect content for {path.name}")
        wire.upload_bt(api, peers, payload)
        sample("sharing")
        api.command({"Pause": "All"})
        until(api, "session", lambda s: not any(s["windows"].values()))
        sample("paused")
        api.command({"Resume": "All"})
        api.call("online", {"online": False, "network_disabled": True})
        for peer in peers:
            try:
                while peer.recv(1024):
                    pass
            except ConnectionResetError:
                pass
    for key in keys[:PEERS]:
        task = api.call("tasks/inspect", {"task_id": key["task_id"]})["view"]["task"]
        api.assertEqual((task["verified"], task["uploaded"]), (len(payload), len(payload)))
    remove(api, keys)
    until(api, "session", drained)


def run(args):
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        root = Path(tmp).resolve()
        http, ed = wire.listener(stack), wire.listener(stack)
        url = f"http://127.0.0.1:{http.getsockname()[1]}"
        api, host = stack.enter_context(launch(root, args.library.resolve(strict=True),
                                               ed.getsockname()[1]))
        out = csv.writer(sys.stdout)
        out.writerow(["round", "phase", "seconds", "rss_bytes", "peak_bytes", "footprint_bytes",
                      "fds", "sockets", "cpu_ms", "heap_in_use_bytes", "malloc_blocks",
                      "occupied", "streams", "requests", "window_bytes"])
        payload = wire.BT_DATA * (args.piece_kib * 1024 // len(wire.BT_DATA))
        start = time.monotonic()

        def sample(phase):
            session = api.call("session")
            network, windows = session["network"], session["windows"]
            time.sleep(0.01)  # Let the management RPC close before counting descriptors.
            stats = exchange(host, b"Q" if phase == "stopped" else b"M")
            out.writerow([index, phase, round(time.monotonic() - start, 3), *stats,
                          network["occupied"], network["streams"], windows["requests"], windows["bytes"]])
            sys.stdout.flush()
            if phase in ("idle", "stopped"):
                api.assertEqual(stats[4], int(phase == "idle"))

        index = 0
        sample("start")
        for index in range(1, args.rounds + 1):
            if index > 1:
                api.call("online", {"online": True, "network_disabled": False})
            api.assertEqual(api.call("session")["inbound"], {"bt": "listening", "bt_utp": "disabled", "ed2k": "listening"})
            with tempfile.TemporaryDirectory(dir=root) as tmp_round:
                folder = Path(tmp_round)
                batch(api, folder, args.tasks, url, sample)
                transfer(api, folder, ed, http, url, args.hold, payload, sample)
            sample("idle")
        sample("stopped")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("library", type=Path)
    parser.add_argument("--tasks", type=int, default=96, help="paused tasks per round")
    parser.add_argument("--rounds", type=int, default=10)
    parser.add_argument("--hold", type=float, default=0.25, help="seconds to hold all channels open")
    parser.add_argument("--piece-kib", type=int, choices=[256, 1024, 4096, 16384], default=256,
                        help="one verified piece per active BT task, in KiB")
    args = parser.parse_args()
    if min(args.tasks, args.rounds) <= 0 or not 0 <= args.hold <= 10:
        parser.error("use positive tasks and rounds, and a hold from 0 to 10 seconds")
    run(args)
