"""Loopback wire fixtures. Drive all sockets from one controller outside the measured process."""
import hashlib
import select
import socket
import struct

from smoke_native import PAYLOAD

BT_DATA = bytes(range(256)) * 1024
ED_DATA = b"abcdefghijklmnopqrstuvwxyz"
ED_HASH = bytes.fromhex("D79E1C308AA5BBCDEEA8ED63DF412DA9")


def listener(stack):
    sock = stack.enter_context(socket.socket())
    sock.bind(("127.0.0.1", 0))
    sock.listen()
    sock.settimeout(10)
    return sock


def accept(stack, server):
    sock = stack.enter_context(server.accept()[0])
    sock.settimeout(10)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return sock


def read(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise EOFError(f"peer closed after {len(buf)}/{n} bytes")
        buf.extend(chunk)
    return bytes(buf)


def torrent(folder, name, tracker=b"", payload=BT_DATA):
    def string(b):
        return str(len(b)).encode() + b":" + b

    size = str(len(payload)).encode()
    info = (b"d6:lengthi" + size + b"e4:name" + string(name.encode())
            + b"12:piece lengthi" + size + b"e6:pieces20:" + hashlib.sha1(payload).digest() + b"e")
    path = folder / (name + ".torrent")
    announce = b"8:announce" + string(tracker) if tracker else b""
    path.write_bytes(b"d" + announce + b"4:info" + info + b"e")
    source = dict(kind="torrent", torrent_path=str(path), outputs=[str(folder / name)])
    return source, hashlib.sha1(info).digest()


def http_reply(sock, data=PAYLOAD):
    with sock.makefile("rb") as reader:
        if not reader.readline(4096).startswith(b"GET "):
            raise ValueError("expected HTTP GET")
        for _ in range(100):
            if reader.readline(4096) == b"\r\n":
                break
        else:
            raise ValueError("missing header terminator")
    sock.sendall(b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: "
                 + str(len(data)).encode() + b"\r\n\r\n" + data)
    sock.close()


def bt_peer(stack, api, tracker, peers, digest):
    addr = b"\x7f\0\0\1" + peers.getsockname()[1].to_bytes(2, "big")
    http_reply(accept(stack, tracker), b"d8:intervali600e5:peers6:" + addr + b"e")
    sock = accept(stack, peers)
    api.assertEqual(read(sock, 68)[28:48], digest)
    sock.sendall(b"\x13BitTorrent protocol" + bytes(8) + digest + b"p" * 20)
    send_bt(sock, b"\x05\x80")
    send_bt(sock, b"\x01")
    message = receive_bt(sock)
    if message[:1] == b"\x05":
        message = receive_bt(sock)
    api.assertEqual(message, b"\x02")
    return sock


def receive_bt(sock):
    size = int.from_bytes(read(sock, 4), "big")
    if size > 16393:
        raise ValueError("oversized message")
    return read(sock, size)


def send_bt(sock, message):
    sock.sendall(len(message).to_bytes(4, "big") + message)


def download_bt(api, peers, payload):
    # One global disk queue can temporarily stall individual peers. Service any
    # ready request instead of holding the other five sockets behind that peer.
    offsets = dict.fromkeys(peers, 0)
    while offsets:
        ready, _, _ = select.select(list(offsets), [], [], 10)
        if not ready:
            raise TimeoutError(f"no BT requests at offsets {list(offsets.values())}")
        for sock in ready:
            start = offsets[sock]
            api.assertEqual(receive_bt(sock), struct.pack(">BIII", 6, 0, start, 16384))
            send_bt(sock, struct.pack(">BII", 7, 0, start) + payload[start:start + 16384])
            offsets[sock] += 16384
            if offsets[sock] == len(payload):
                del offsets[sock]
    for sock in peers:
        api.assertEqual(receive_bt(sock), b"\x04" + bytes(4))
        api.assertEqual(receive_bt(sock), b"\x03")
        send_bt(sock, b"\x02")
        api.assertEqual(receive_bt(sock), b"\x01")


def upload_bt(api, peers, payload):
    for start in range(0, len(payload), 16384):
        for sock in peers:
            send_bt(sock, struct.pack(">BIII", 6, 0, start, 16384))
        for sock in peers:
            api.assertEqual(receive_bt(sock),
                            struct.pack(">BII", 7, 0, start) + payload[start:start + 16384])


def download_ed(api, sock):
    def expect(op, payload=None):
        protocol, size, code = struct.unpack("<BIB", read(sock, 6))
        api.assertEqual((protocol, code), (0xe3, op))
        api.assertTrue(1 <= size <= 1024)
        data = read(sock, size - 1)
        if payload is not None:
            api.assertEqual(data, payload)
        return data

    def send(op, data):
        sock.sendall(struct.pack("<BIB", 0xe3, len(data) + 1, op) + data)

    api.assertEqual(expect(1)[:1], b"\x10")
    tags = [(0xfa, 0), (0xfb, 1024), (0xfe, 16)]
    hello = (b"\x02" * 16 + bytes(4) + b"\x36\x12" + struct.pack("<I", len(tags))
             + b"".join(struct.pack("<BHBI", 3, 1, tag, v) for tag, v in tags) + bytes(6))
    send(0x4c, hello)
    expect(0x58, ED_HASH)
    send(0x59, ED_HASH + b"\x01\x00x")
    expect(0x54, ED_HASH)
    send(0x55, b"")
    expect(0x47, ED_HASH + struct.pack("<6I", 0, 0, 0, len(ED_DATA), 0, 0))
    send(0x46, ED_HASH + struct.pack("<2I", 0, len(ED_DATA)) + ED_DATA)
    sock.close()
