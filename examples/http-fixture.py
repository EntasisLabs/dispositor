#!/usr/bin/env python3
"""Loopback-only 100-record source and two sinks; B rejects its first request.

GET /stats distinguishes requests from unique destination idempotency keys.
GET /received shows the last accepted JSON body per destination. Synthetic data only.
This fixture does NOT deduplicate accepted effects; it is not a durable sink.
"""
import json
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlsplit

requests = {"a": [], "b": []}
received = {}
fail_b = True


class Fixture(BaseHTTPRequestHandler):
    def reply(self, status, body):
        encoded = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def do_GET(self):
        url = urlsplit(self.path)
        if url.path == "/stats":
            self.reply(200, {k: {"requests": len(v), "unique_keys": len(set(v))}
                             for k, v in requests.items()})
        elif url.path == "/received":
            self.reply(200, received)
        elif url.path == "/records":
            second = parse_qs(url.query).get("cursor") == ["page-2"]
            start = 50 if second else 0
            self.reply(200, {"records": [{"id": str(i), "payload": {"id": i}}
                                         for i in range(start, start + 50)],
                             "next_cursor": None if second else "page-2"})
        else:
            self.reply(404, {})

    def do_POST(self):
        global fail_b
        destination = urlsplit(self.path).path.lstrip("/")
        if destination not in requests:
            return self.reply(404, {})
        length = int(self.headers.get("Content-Length", "0"))
        if length > 1024 * 1024:
            return self.reply(413, {})
        body = self.rfile.read(length)
        key = self.headers.get("Idempotency-Key")
        if not key:
            return self.reply(400, {})
        requests[destination].append(key)
        if destination == "b" and fail_b:
            fail_b = False
            return self.reply(503, {"retry": True})
        try:
            received[destination] = json.loads(body)
        except (ValueError, RecursionError):
            received.pop(destination, None)
        self.reply(200, {"accepted": True})

    def log_message(self, *_):
        pass  # Do not log request payloads or URLs.


if __name__ == "__main__":
    print("fixture listening at 127.0.0.1:9010", flush=True)
    HTTPServer(("127.0.0.1", 9010), Fixture).serve_forever()
