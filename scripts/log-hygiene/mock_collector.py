#!/usr/bin/env python3
"""Local HTTPS mock collector for the log-hygiene matrix (throwaway CA + leaf, sentinel ids only).

usage: mock_collector.py [BASE_PORT=18460]   one 127.0.0.1 port per mode, in MODES order.
Prints `ready <ca_pem> <mode>=<port> ...` when listening.
"""
import atexit, http.server, json, os, shutil, signal, socketserver, ssl, subprocess, sys, tempfile, threading, time

MODES = ["ok", "nonjson", "h500", "h401", "h429", "reset", "redirect", "hang", "wrongshape", "echo"]
RUN_ID = "SENTINELRUNID-7f3c91"


def make_certs(d):
    def sh(*a):
        subprocess.run(a, cwd=d, check=True, capture_output=True)
    sh("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", "ca.key", "-out", "ca.pem",
       "-days", "2", "-subj", "/CN=log-hygiene-test-ca", "-addext", "basicConstraints=critical,CA:TRUE")
    sh("openssl", "req", "-newkey", "rsa:2048", "-nodes", "-keyout", "leaf.key", "-out", "leaf.csr", "-subj", "/CN=127.0.0.1")
    with open(os.path.join(d, "ext.cnf"), "w") as f:
        f.write("subjectAltName=IP:127.0.0.1\nbasicConstraints=CA:FALSE\nextendedKeyUsage=serverAuth\n")
    sh("openssl", "x509", "-req", "-in", "leaf.csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial",
       "-out", "leaf.pem", "-days", "2", "-extfile", "ext.cnf")
    return [os.path.join(d, n) for n in ("ca.pem", "leaf.pem", "leaf.key")]


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def send(self, code, body=b"", hdr=None):
        self.send_response(code)
        for k, v in (hdr or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def handle_any(self):
        n = int(self.headers.get("Content-Length", 0) or 0)
        if n:
            self.rfile.read(n)
        m, p = self.server.mode, self.path
        if m == "ok":
            if "method=preconnect" in p:
                return self.send(200, json.dumps({"return_value": {"redirect_host": "127.0.0.1:%d" % self.server.server_address[1]}}).encode())
            if "method=connect" in p:
                return self.send(200, json.dumps({"return_value": {"agent_run_id": RUN_ID, "entity_guid": "GUIDTEST"}}).encode())
            if p.startswith("/agent_listener"):
                return self.send(200, b'{"return_value":null}')
            return self.send(202, b'{"requestId":"mock"}')
        if m == "nonjson": return self.send(200, b"<html>not json</html>")
        if m == "h500": return self.send(500, b"internal boom")
        if m == "h401": return self.send(401, b'{"error":"bad key"}')
        if m == "h429": return self.send(429, b"slow down", {"Retry-After": "1"})
        if m == "reset": self.connection.close(); return
        if m == "redirect": return self.send(302, b"", {"Location": "/loop"})  # constant: never build a header from request data
        if m == "hang": time.sleep(30); return
        if m == "wrongshape": return self.send(200, b"{}")
        if m == "echo":
            hdrs = "\n".join(f"{k}: {v}" for k, v in self.headers.items())
            return self.send(500, f"echo {self.command} {p} {self.request_version}\n{hdrs}".encode())

    do_GET = do_POST = do_PUT = handle_any


class Server(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True


def main():
    base = int(sys.argv[1]) if len(sys.argv) > 1 else 18460
    d = tempfile.mkdtemp(prefix="log-hygiene-ca-")
    atexit.register(shutil.rmtree, d, ignore_errors=True)  # throwaway CA + leaf keys
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))  # run-local.sh stops us with SIGTERM; let atexit run
    ca, leaf, key = make_certs(d)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2  # no TLS 1.0/1.1
    ctx.load_cert_chain(leaf, key)
    ports = []
    for i, mode in enumerate(MODES):
        s = Server(("127.0.0.1", base + i), Handler)
        s.mode = mode
        s.socket = ctx.wrap_socket(s.socket, server_side=True)
        threading.Thread(target=s.serve_forever, daemon=True).start()
        ports.append(f"{mode}={base + i}")
    print("ready", ca, *ports, flush=True)
    time.sleep(3600)


if __name__ == "__main__":
    main()
