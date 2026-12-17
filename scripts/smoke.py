"""Run a prebuilt gateway against a local receiver, with no platform credentials."""
import contextlib
import hmac
import http.client
import http.server
import json
import os
from pathlib import Path
import queue
import sqlite3
import subprocess
import tempfile
import threading
import time

ROOT = Path(__file__).resolve().parents[1]
received = queue.Queue()


class Consumer(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        assert self.headers["Authorization"] == "Bearer smoke"
        assert self.headers["Idempotency-Key"] == data["delivery_id"]
        assert data["event"]["reply_to"] is None
        assert not data["can_reply"]
        received.put(data)
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b'{"receipt":"turn-1","reply":"not authorized"}')


@contextlib.contextmanager
def gateway(database, receiver):
    target = Path(os.getenv("CARGO_TARGET_DIR", ROOT / "target"))
    binary = target / "debug" / ("threadport-gateway.exe" if os.name == "nt" else "threadport-gateway")
    env = dict(os.environ, PORT="0", CONSUMER_TOKEN="smoke",
               CONSUMER_URL=f"http://127.0.0.1:{receiver.server_port}/submit",
               GITHUB_WEBHOOK_SECRET="fixture", GITHUB_BOT_LOGIN="helper", GITHUB_BOT_ID="55",
               NO_PROXY="127.0.0.1", no_proxy="127.0.0.1")
    with subprocess.Popen([binary, ROOT / "examples/gateway/bindings.json", database],
                          env=env, stderr=subprocess.PIPE, text=True,
                          creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0)) as proc:
        try:
            line = proc.stderr.readline()
            assert line.startswith("Listening on 127.0.0.1:"), line
            yield int(line.rsplit(":", 1)[1])
        finally:
            proc.terminate()
            try:
                proc.wait(3)
            except subprocess.TimeoutExpired:
                proc.kill()


def post(port, number, valid=True, actor=123):
    body = json.dumps({"action": "created", "repository": {"full_name": "org/repo", "id": 100},
                       "issue": {"number": number}, "sender": {"id": actor, "type": "User"},
                       "comment": {"user": {"id": actor}, "id": number, "body": "@helper test"}}).encode()
    signature = hmac.digest(b"fixture", body, "sha256").hex() if valid else "00"
    client = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    client.request("POST", "/hooks/github", body, {"X-GitHub-Event": "issue_comment",
                   "X-Hub-Signature-256": "sha256=" + signature})
    status = client.getresponse().status
    client.close()
    assert status == (200 if valid else 401), status


with tempfile.TemporaryDirectory() as folder, http.server.HTTPServer(("127.0.0.1", 0), Consumer) as server:
    threading.Thread(target=server.serve_forever, daemon=True).start()
    db = Path(folder) / "queue.sqlite"
    with gateway(db, server) as port:
        post(port, 42, valid=False)
        post(port, 42)
        post(port, 42)
        post(port, 43)
        post(port, 44, actor=999)
        actual = {received.get(timeout=5)["target"] for _ in range(2)}
        assert actual == {"session:review", "inbox:project"}, actual
        with contextlib.closing(sqlite3.connect(db)) as conn:
            for _ in range(100):
                if conn.execute("SELECT count(*) FROM inbox WHERE state='done'").fetchone()[0] == 2:
                    break
                time.sleep(0.02)
            else:
                raise RuntimeError("deliveries did not settle")
            assert conn.execute("SELECT count(*) FROM outbox").fetchone()[0] == 0
            assert conn.execute("SELECT count(*) FROM inbox WHERE state='denied' AND event IS NULL").fetchone()[0] == 1
    with gateway(db, server) as port:
        post(port, 42)
        post(port, 45)
        assert received.get(timeout=5)["event"]["path"] == ["100", "45"]
        assert received.empty()
    server.shutdown()
print("PASS: signed ingress, scoped routing, denial, deduplication, input-only policy and restart")
