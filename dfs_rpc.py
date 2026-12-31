"""Giao thức RPC đơn giản qua TCP socket (4-byte độ dài + JSON UTF-8)."""
import json
import socket
import socketserver
import threading

LIMIT = 1024 * 1024
TIMEOUT = 3


class RPCError(Exception):
    pass


def encode(value):
    payload = json.dumps(value, ensure_ascii=False, allow_nan=False).encode("utf-8")
    if len(payload) > LIMIT:
        raise ValueError("frame too large")
    return len(payload).to_bytes(4, "big") + payload


def read_exact(sock, count):
    data = bytearray()
    while len(data) < count:
        part = sock.recv(count - len(data))
        if not part:
            raise ConnectionError("incomplete frame")
        data.extend(part)
    return bytes(data)


def receive(sock):
    size = int.from_bytes(read_exact(sock, 4), "big")
    if not 0 < size <= LIMIT:
        raise ValueError("bad frame length")
    return json.loads(read_exact(sock, size).decode("utf-8"))


def call(address, method, params=None, timeout=TIMEOUT):
    """Client stub gửi yêu cầu RPC qua TCP socket."""
    request = {"method": method, "params": params or {}}
    frame = encode(request)
    with socket.create_connection(address, timeout=timeout) as sock:
        sock.sendall(frame)
        reply = receive(sock)
    if not isinstance(reply, dict) or set(reply) not in ({"result"}, {"error"}):
        raise RPCError("invalid reply")
    if "error" in reply:
        raise RPCError(reply["error"])
    return reply["result"]


class _Handler(socketserver.BaseRequestHandler):
    def handle(self):
        self.request.settimeout(TIMEOUT)
        try:
            req = receive(self.request)
            method = req.get("method")
            params = req.get("params", {})
            if method not in self.server.methods or not isinstance(params, dict):
                raise ValueError(f"unknown or invalid method: {method}")
            result = self.server.methods[method](**params)
            reply = encode({"result": result})
        except (ValueError, TypeError, KeyError, FileNotFoundError) as exc:
            reply = encode({"error": str(exc)})
        except OSError:
            return
        try:
            self.request.sendall(reply)
        except OSError:
            return


class ThreadingRPCServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    daemon_threads = True
    allow_reuse_address = True


class RPCEndpoint:
    def __init__(self, methods, host="127.0.0.1", port=0):
        self.server = ThreadingRPCServer((host, port), _Handler)
        self.server.methods = methods
        self.address = self.server.server_address[:2]
        self.thread = threading.Thread(target=self.server.serve_forever, args=(0.02,), daemon=True)
        self.thread.start()

    def close(self):
        if self.thread.is_alive():
            self.server.shutdown()
            self.thread.join()
        self.server.server_close()
