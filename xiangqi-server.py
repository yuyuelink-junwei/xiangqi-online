#!/usr/bin/env python3
"""Xiangqi site + online relay on one port (80).

Serves index.html over HTTP and relays WebSocket room messages
(ws://host/?room=CODE) between the two players in a room.
Stdlib only. Single port because the VPS provider firewall
only lets common ports (80/443) through from outside.
"""
import base64
import hashlib
import os
import socket
import struct
import threading
from urllib.parse import urlparse, parse_qs

HOST = '0.0.0.0'
PORT = 80
GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11'
BASE = os.path.dirname(os.path.abspath(__file__))

rooms = {}
rooms_lock = threading.Lock()


def ws_accept_key(key):
    digest = hashlib.sha1((key + GUID).encode()).digest()
    return base64.b64encode(digest).decode()


def send_frame(conn, payload, opcode=0x1):
    data = payload if isinstance(payload, bytes) else payload.encode()
    header = bytearray()
    header.append(0x80 | opcode)
    if len(data) < 126:
        header.append(len(data))
    elif len(data) < 65536:
        header.append(126)
        header += struct.pack('>H', len(data))
    else:
        header.append(127)
        header += struct.pack('>Q', len(data))
    conn.sendall(bytes(header) + data)


def recv_exact(conn, n):
    buf = b''
    while len(buf) < n:
        chunk = conn.recv(n - len(buf))
        if not chunk:
            raise ConnectionError('closed')
        buf += chunk
    return buf


def read_frame(conn):
    b1, b2 = recv_exact(conn, 2)
    opcode = b1 & 0x0F
    masked = b2 & 0x80
    length = b2 & 0x7F
    if length == 126:
        length = struct.unpack('>H', recv_exact(conn, 2))[0]
    elif length == 127:
        length = struct.unpack('>Q', recv_exact(conn, 8))[0]
    mask = recv_exact(conn, 4) if masked else b'\x00' * 4
    payload = bytearray(recv_exact(conn, length)) if length else bytearray()
    for i in range(len(payload)):
        payload[i] ^= mask[i % 4]
    return opcode, bytes(payload)


def serve_http(conn, path):
    if path in ('/', '/index.html', '/xiangqi.html'):
        try:
            with open(os.path.join(BASE, 'index.html'), 'rb') as f:
                body = f.read()
        except OSError:
            body = b'not found'
            conn.sendall(b'HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\n\r\n' + body)
            return
        head = (
            'HTTP/1.1 200 OK\r\n'
            'Content-Type: text/html; charset=utf-8\r\n'
            f'Content-Length: {len(body)}\r\n'
            'Cache-Control: no-cache\r\n\r\n'
        )
        conn.sendall(head.encode() + body)
    else:
        conn.sendall(b'HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\n\r\nnot found')


def handle(conn, addr):
    room = None
    try:
        req = b''
        while b'\r\n\r\n' not in req:
            chunk = conn.recv(4096)
            if not chunk:
                return
            req += chunk
            if len(req) > 16384:
                return
        text = req.decode('latin1')
        lines = text.split('\r\n')
        parts = lines[0].split(' ')
        path = parts[1] if len(parts) > 1 else '/'
        headers = {}
        for line in lines[1:]:
            if ':' in line:
                k, v = line.split(':', 1)
                headers[k.strip().lower()] = v.strip()
        key = headers.get('sec-websocket-key')
        if not key:
            serve_http(conn, urlparse(path).path)
            return
        qs = parse_qs(urlparse(path).query)
        room = (qs.get('room') or [''])[0].upper()[:16]
        if not room:
            conn.sendall(b'HTTP/1.1 400 Bad Request\r\n\r\n')
            return
        resp = (
            'HTTP/1.1 101 Switching Protocols\r\n'
            'Upgrade: websocket\r\n'
            'Connection: Upgrade\r\n'
            f'Sec-WebSocket-Accept: {ws_accept_key(key)}\r\n\r\n'
        )
        conn.sendall(resp.encode())
        with rooms_lock:
            rooms.setdefault(room, set()).add(conn)
        while True:
            opcode, payload = read_frame(conn)
            if opcode == 0x8:
                try:
                    send_frame(conn, b'', opcode=0x8)
                except OSError:
                    pass
                break
            if opcode == 0x9:
                send_frame(conn, payload, opcode=0xA)
                continue
            if opcode in (0x1, 0x2):
                with rooms_lock:
                    peers = [c for c in rooms.get(room, set()) if c is not conn]
                for peer in peers:
                    try:
                        send_frame(peer, payload, opcode=opcode)
                    except OSError:
                        pass
    except (ConnectionError, OSError):
        pass
    finally:
        if room:
            with rooms_lock:
                if room in rooms:
                    rooms[room].discard(conn)
                    if not rooms[room]:
                        del rooms[room]
        try:
            conn.close()
        except OSError:
            pass


def main():
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((HOST, PORT))
    srv.listen(64)
    print(f'xiangqi site+relay listening on {HOST}:{PORT}', flush=True)
    while True:
        conn, addr = srv.accept()
        threading.Thread(target=handle, args=(conn, addr), daemon=True).start()


if __name__ == '__main__':
    main()
