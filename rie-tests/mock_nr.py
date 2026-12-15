"""Fake New Relic backend for the RIE tests (stdlib only, listens inside the container).

Kinds: "handshake" (collector preconnect/connect), "collector" (every other collector method),
"metric", "log", "telemetry". Each answers 200/202 until told otherwise.
  POST /__mode  {"collector": 503, "log": "reset", ...}   (only the keys you send change)
      value = an HTTP status, or one of the actions below
  GET  /__requests -> [{"kind","method","bytes","status","key","tags"}...]
      "key": how the license key arrived; "tags": request ids found in a fake-agent payload
  POST /__reset    -> clears the request list and restores all-success
Every request is also appended to /tmp/requests.jsonl, so it can be read after the container stops.
Actions: reset (close the connection), hang (never answer), nonjson (200 + HTML), wrongshape (200 + {"x":1}),
echo (500 whose body repeats the request path and query), redirect (302 to itself).
"""
import gzip
import json
import re
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, quote, urlparse

PORT = 9999
OK = {"handshake": 200, "collector": 200, "metric": 202, "log": 202, "telemetry": 202}
mode = dict(OK)
requests = []
lock = threading.Lock()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):  # keep the container log for the extension, not the mock
        pass

    @staticmethod
    def _sanitize_header_part(value):
        """Remove CR/LF and other control chars to prevent header injection/splitting."""
        return "".join(ch for ch in str(value) if ch >= " " and ch != "\x7f")

    @staticmethod
    def _own_location(path):
        """The request's own path for a redirect loop, percent-encoded so it cannot carry CR/LF into a header."""
        return quote(path, safe="/?=&:%").replace("\r", "").replace("\n", "")

    def _reply(self, status, body=b"{}", headers=None):
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for name, value in (headers or {}).items():
            self.send_header(self._sanitize_header_part(name), self._sanitize_header_part(value))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/__requests":
            with lock:
                self._reply(200, json.dumps(requests).encode())
        else:
            self._reply(404)

    @staticmethod
    def _tags(raw):
        """The request ids the test's fake agent put in a collector payload (tag fields), if any."""
        try:
            return sorted(set(re.findall(r'"tag": ?"([0-9a-f-]{36})"', gzip.decompress(raw).decode())))
        except (OSError, EOFError, UnicodeDecodeError):
            return []

    def _record(self, kind, method, raw, status, url):
        size = len(raw)
        key = "query" if "license_key=" in url.query else "header" if (
            self.headers.get("Api-Key") or self.headers.get("X-License-Key")) else None
        entry = {"kind": kind, "method": method, "bytes": size, "status": status, "key": key, "tags": self._tags(raw)}
        with lock:
            requests.append(entry)
            with open("/tmp/requests.jsonl", "a") as out:
                out.write(json.dumps(entry) + "\n")

    def _act(self, action, url):
        if action == "reset":
            self.connection.close()
        elif action == "hang":
            time.sleep(120)
        elif action == "nonjson":
            self._reply(200, b"<html>not json</html>")
        elif action == "wrongshape":
            self._reply(200, b'{"x": 1}')
        elif action == "echo":
            self._reply(500, f"upstream failed for {self.path}".encode())
        elif action == "redirect":
            self._reply(302, b"", {"Location": self._own_location(self.path)})
        return action

    def do_POST(self):
        url = urlparse(self.path)
        raw = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if url.path == "/__mode":
            with lock:
                mode.update(json.loads(raw))
            return self._reply(200)
        if url.path == "/__telemetry":  # RIE has no Telemetry API: play it by posting events to the extension's listener
            port = parse_qs(url.query)["port"][0]
            req = urllib.request.Request(f"http://127.0.0.1:{port}/telemetry", data=raw, method="POST")
            return self._reply(urllib.request.urlopen(req, timeout=10).status)
        if url.path == "/__agent":  # play the language agent: write its payload into the extension's named pipe
            with open("/tmp/newrelic-telemetry", "wb") as pipe:
                pipe.write(raw)
            return self._reply(200)
        if url.path == "/__reset":
            with lock:
                requests.clear()
                mode.update(OK)
            return self._reply(200)

        if url.path == "/agent_listener/invoke_raw_method":
            method = parse_qs(url.query).get("method", ["?"])[0]
            kind = "handshake" if method in ("preconnect", "connect") else "collector"
        else:
            method, kind = "POST", url.path.strip("/") or "?"
        setting = mode.get(kind, 404)
        if isinstance(setting, str):
            self._record(kind, method, raw, setting, url)
            return self._act(setting, url)
        if kind == "handshake" and setting == 200:
            body = ({"return_value": {"redirect_host": f"http://127.0.0.1:{PORT}"}} if method == "preconnect"
                    else {"return_value": {"agent_run_id": "dummy-run-id", "entity_guid": "dummy-guid"}})
        else:
            body = {"return_value": None} if kind == "collector" else {}
        self._record(kind, method, raw, setting, url)
        self._reply(setting, json.dumps(body).encode())


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
