#!/usr/bin/env python3
"""Synthetic, loopback-only restart and offline SQLite restore drill."""
import contextlib
import hashlib
import json
from http.server import BaseHTTPRequestHandler, HTTPServer
import os
from pathlib import Path
import re
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.request


TERMINAL = {"Succeeded", "DeadLetter", "Canceled"}
PAYLOAD = {"synthetic": True, "total_cents": 2499}
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def emit(kind, **values):
    print(kind, json.dumps(values, sort_keys=True), flush=True)


def eventually(label, probe, seconds=30):
    deadline = time.monotonic() + seconds
    last = None
    while time.monotonic() < deadline:
        try:
            last = probe()
            if last:
                return last
        except OSError as exc:
            last = repr(exc)
        time.sleep(0.04)
    raise RuntimeError(f"timeout: {label}, last={last!r}")


def request(addr, path, key=None):
    url = f"http://{addr}{path}"
    data = None if key is None else json.dumps({"id": key, "payload": PAYLOAD}).encode()
    headers = {} if key is None else {"Content-Type": "application/json", "Idempotency-Key": key}
    with OPENER.open(urllib.request.Request(url, data=data, headers=headers), timeout=2) as response:
        return response.status, json.load(response)


class Sink:
    def __init__(self):
        self.records = []
        self.lock = threading.Lock()
        self.healthy = False
        sink = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                target = self.path.strip("/")
                assert target in {"a", "b"}
                key = self.headers.get("Idempotency-Key")
                with sink.lock:
                    status = 200 if target == "a" or sink.healthy else 503
                    sink.records.append({"target": target, "status": status, "key": key, "body": body})
                self.send_response(status)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *_):
                pass

        self.server = HTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_port
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(2)

    def restore_service(self):
        with self.lock:
            self.healthy = True

    def events(self):
        with self.lock:
            return list(self.records)


def jobs(inspection):
    assert not inspection.get("next_after"), inspection
    deliveries = [job for job in inspection["jobs"] if job["destination"] is not None]
    return {job["destination"]: job for job in deliveries} if len(deliveries) == 2 else {}


class Daemon:
    def __init__(self, binary, docket, db, log, crash_on_stop=False):
        self.log = log
        self.crash_on_stop = crash_on_stop
        self.args = [str(binary), "run-native-fixture", str(docket), str(db), "127.0.0.1:0", "1"]
        self.proc = None

    def __enter__(self):
        with self.log.open("wb") as log:
            self.proc = subprocess.Popen(self.args, stdout=log, stderr=subprocess.STDOUT)
        try:
            def started():
                text = self.log.read_text(errors="replace")
                if self.proc.poll() is not None:
                    raise RuntimeError(f"daemon exited {self.proc.returncode}: {text}")
                found = re.search(r"dispositord fixture listening on (127\.0\.0\.1:\d+)", text)
                return found.group(1) if found else None

            self.addr = eventually("daemon listen", started, seconds=10)
            emit("DAEMON_START", pid=self.proc.pid, addr=self.addr, db=self.args[3])
            return self
        except BaseException:
            self.__exit__(*sys.exc_info())
            raise

    def __exit__(self, typ, *_):
        crash = typ is None and self.crash_on_stop
        if self.proc.poll() is None:
            if crash:
                self.proc.kill()
            else:
                self.proc.terminate()
            try:
                self.proc.wait(timeout=12)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        emit("DAEMON_STOP", pid=self.proc.pid, exit=self.proc.returncode, intentional_sigkill=crash)
        expected = -signal.SIGKILL if crash else 0
        if typ is None and self.proc.returncode != expected:
            raise RuntimeError(self.log.read_text(errors="replace"))

    def inspect(self):
        status, body = request(self.addr, "/inspect")
        assert status == 200, (status, body)
        return body


def offline_inspect(binary, db):
    return json.loads(subprocess.check_output([str(binary), "ops", "inspect", str(db), "--limit", "50"], timeout=5))


def backup(source, snapshot):
    assert not snapshot.exists()
    uri = source.as_uri() + "?mode=ro"
    with contextlib.closing(sqlite3.connect(uri, uri=True)) as s, contextlib.closing(sqlite3.connect(snapshot)) as d:
        s.backup(d, pages=-1)
        assert d.execute("PRAGMA integrity_check").fetchall() == [("ok",)]


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def scenario(binary, root, mode, admission_binary=None):
    admission_binary = admission_binary or binary
    work = root / mode
    work.mkdir(mode=0o700)
    original = work / "source.db"
    docket = work / "docket.yaml"
    ingress_key = f"drb-{mode}-event-1"
    route = "/webhooks/drb/" + mode
    with Sink() as sink:
        # JSON is valid YAML and avoids templating/third-party Python dependencies.
        config = {"version": 1, "tenant": "drb", "integration": mode, "webhook": True,
                  "transform": {"entrypoint": "echo", "artifact_digest": "native-fixture"},
                  "destinations": [{"id": k, "url": f"http://127.0.0.1:{sink.port}/{k}"} for k in ("a", "b")]}
        docket.write_text(json.dumps(config))
        with Daemon(admission_binary, docket, original, work / "source.log", crash_on_stop=(mode == "restart")) as host:
            status, result = request(host.addr, route, ingress_key)
            assert status == 202 and result.get("job_id"), (status, result)
            root_id = result["job_id"]
            emit("ADMISSION", mode=mode, http=status, job=root_id, ingress_key=ingress_key, sink_port=sink.port)

            def pending():
                page = host.inspect()
                j = jobs(page)
                if (set(j) == {"a", "b"} and j["a"]["state"] == "Succeeded"
                        and j["b"]["state"] in {"Enqueued", "Failed"}
                        and j["b"]["outcomes"] == ["RetryableFailure"]
                        and any(e["target"] == "b" and e["status"] == 503 for e in sink.events())):
                    assert any(item["id"] == root_id for item in page["jobs"]), page
                    return j
                if j.get("b", {}).get("state") in TERMINAL:
                    raise RuntimeError(f"B reached terminal state during outage: {j}")
                return None

            before = eventually("A accepted and B has a persisted retry", pending, seconds=12)
            emit("LIVE_PENDING", mode=mode, jobs=before, sink=sink.events())
        legacy = offline_inspect(admission_binary, original)
        stopped = jobs(offline_inspect(binary, original))
        assert stopped == jobs(legacy), "pending jobs changed across binary upgrade"
        assert all(item["kind"] != "mapping" for item in legacy["jobs"])
        if admission_binary != binary:
            with sqlite3.connect(original) as ledger:
                retained = ledger.execute("SELECT revision FROM dispositor_active").fetchone()[0]
            old = json.loads(subprocess.check_output([admission_binary, "plan", docket]))
            new = json.loads(subprocess.check_output([binary, "plan", docket]))
            assert old == new and old["revision"] == retained, (old, new, retained)
            emit("LEGACY_COMPATIBILITY", revision=retained, admission_binary=str(admission_binary), pending_jobs=len(legacy["jobs"]))
        interrupted = stopped["b"]
        assert interrupted["id"] == before["b"]["id"], stopped
        assert interrupted["state"] in {"Enqueued", "Failed"}, stopped
        assert interrupted["outcomes"] == ["RetryableFailure"], stopped
        assert all(j["run"] == root_id for j in stopped.values()), stopped
        assert stopped["a"]["state"] == "Succeeded" and stopped["a"]["id"] == before["a"]["id"], stopped
        outage = sink.events()
        assert [e["status"] for e in outage if e["target"] == "a"] == [200], outage
        assert [e["status"] for e in outage if e["target"] == "b"] == [503], outage
        emit("OFFLINE_PENDING", mode=mode, jobs=stopped)

        target_db = original
        if mode == "restore":
            snapshot = work / "snapshot.db"
            backup(original, snapshot)
            fresh = work / "fresh"
            fresh.mkdir(mode=0o700)
            target_db = fresh / "restored.db"
            backup(snapshot, target_db)
            restored = jobs(offline_inspect(binary, target_db))
            assert restored == stopped, (restored, stopped)
            emit("RESTORE", integrity_check="ok", snapshot_sha256=digest(snapshot), source=str(original), restored=str(target_db), jobs=restored)

        # Bring B back only once the stopped SQLite state has been captured.
        # Never POST to the new process to trigger recovery.
        sink.restore_service()
        with Daemon(binary, docket, target_db, work / "recovery.log") as host:
            def completed():
                j = jobs(host.inspect())
                if j.get("b", {}).get("state") == "DeadLetter":
                    raise RuntimeError(f"retry exhausted: {j}")
                return j if len(j) == 2 and all(item["state"] == "Succeeded" for item in j.values()) else None

            after = eventually("both destination jobs succeeded", completed, seconds=45)
        final = sink.events()
        assert len(final) == 3, final
        for target, statuses in (("a", [200]), ("b", [503, 200])):
            events = [e for e in final if e["target"] == target]
            assert [e["status"] for e in events] == statuses, final
            assert after[target]["id"] == stopped[target]["id"], after
            assert after[target]["run"] == root_id and after[target]["completed_attempts"] == len(statuses), after
            expected_outcomes = ["RetryableFailure", "Succeeded"] if target == "b" else ["Succeeded"]
            assert after[target]["outcomes"] == expected_outcomes, after
            assert all(e["key"] == after[target]["id"] and e["body"] == PAYLOAD for e in events), final
        if mode == "restore":
            assert jobs(offline_inspect(binary, original)) == stopped, "original unexpectedly advanced"
        emit("RECONCILED", mode=mode, submitted_roots=1, accepted={"a": 1, "b": 1},
             attempts={"a": 1, "b": 2}, jobs=after, sink=final)


def finish_on_term(_sig, _frame):
    raise SystemExit("drill terminated; stopping owned children")


if __name__ == "__main__":
    os.umask(0o077)
    signal.signal(signal.SIGTERM, finish_on_term)
    paths = [Path(a).resolve(strict=True) for a in sys.argv[1:]]
    binary, root = paths[:2]
    admission_binary = paths[2] if len(paths) == 3 else binary
    for mode in ("restart", "restore"):
        scenario(binary, root, mode, admission_binary)
