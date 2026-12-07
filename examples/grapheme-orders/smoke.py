#!/usr/bin/env python3
"""Publish edited scripts and verify their deliveries using disposable loopback sinks."""
import argparse
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
from threading import Thread
import time
from urllib.error import URLError
from urllib.request import ProxyHandler, Request, build_opener

HERE = Path(__file__).resolve().parent
HTTP = build_opener(ProxyHandler({}))


def read_json(url, **kwargs):
    with HTTP.open(Request(url, **kwargs), timeout=2) as response:
        return response.status, json.load(response)


def wait_for(process, action, description):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"daemon exited while waiting for {description}")
        result = action()
        if result:
            return result
        time.sleep(0.1)
    raise RuntimeError(f"timed out waiting for {description}")


@contextmanager
def sink():
    deliveries = {"/billing": [], "/warehouse": []}

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            key = self.headers.get("Idempotency-Key")
            length = int(self.headers.get("Content-Length", "0"))
            if self.path not in deliveries or not key or not 0 < length <= 1024 * 1024:
                self.send_error(400)
                return
            # Capture the destination request as-is. No field mapping here.
            body = self.rfile.read(length)
            deliveries[self.path].append((key, body))
            self.send_response(204)
            self.end_headers()

        def log_message(self, *_):
            pass

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", deliveries
        finally:
            server.shutdown()
            worker.join()


def run_mapping(daemon, guest, work, destination, query, sink_url, deliveries):
    bundle_store = work / "bundles"
    published = json.loads(subprocess.check_output([
        daemon, "bundle-publish", bundle_store, HERE / f"{destination}.gr",
        query, "projection", "emit", guest,
    ]))
    print(f"{destination}: published {query} bundle {published['artifact_digest']}", flush=True)
    policy = work / "modules.json"
    policy.write_text(json.dumps({published["module_digest"]: ["projection.emit"]}))
    docket = work / f"{destination}.yaml"
    # JSON syntax is valid YAML. Generate only config, never transformed data.
    docket.write_text(json.dumps({
        "version": 1,
        "tenant": "fixture",
        "integration": destination,
        "webhook": True,
        "transform": {"entrypoint": query, "artifact_digest": published["artifact_digest"]},
        "destinations": [{"id": destination, "url": f"{sink_url}/{destination}"}],
    }, indent=2))
    subprocess.run([daemon, "validate", docket], check=True)
    env = {key: value for key, value in os.environ.items() if not key.lower().endswith("_proxy")}
    env.update(DISPOSITOR_BUNDLE_DIR=str(bundle_store), DISPOSITOR_MODULE_POLICY=str(policy))
    log_path = work / f"{destination}.log"
    with log_path.open("wb") as log, subprocess.Popen([
        daemon, "run", docket, work / f"{destination}.db", "127.0.0.1:0",
    ], env=env, stdout=log, stderr=subprocess.STDOUT) as process:
        try:
            def ready():
                match = re.search(r"fixture listening on (127\.0\.0\.1:\d+)", log_path.read_text())
                return match and f"http://{match[1]}"

            base = wait_for(process, ready, "HTTP listener")
            status, admission = read_json(
                f"{base}/webhooks/fixture/{destination}", data=(HERE / "order.json").read_bytes(),
                headers={"Content-Type": "application/json", "Idempotency-Key": "demo-order-1042"},
            )
            if status != 202 or not admission.get("job_id"):
                raise RuntimeError(f"{destination}: expected 202 with a job ID: {status} {admission}")
            print(f"{destination}: 202 Accepted (job {admission['job_id']}; delivery not yet verified)", flush=True)

            def delivered():
                try:
                    _, inspection = read_json(f"{base}/inspect")
                except (URLError, TimeoutError):
                    return False
                jobs = inspection["jobs"]
                if any(job["state"] in {"DeadLetter", "Canceled"} for job in jobs):
                    raise RuntimeError(f"{destination}: work became terminal: {jobs}")
                record = next((job for job in jobs if job["id"] == admission["job_id"]), None)
                delivery = next((job for job in jobs if job["destination"] == destination), None)
                return (len(jobs) == 2 and record and delivery
                        and record["state"] == delivery["state"] == "Succeeded")

            wait_for(process, delivered, "successful record and delivery jobs")
            expected = json.loads((HERE / f"{destination}.expected.json").read_text())
            actual = [json.loads(body) for _, body in deliveries]
            # Unlike Python equality this distinguishes JSON booleans from numbers.
            if json.dumps(actual, sort_keys=True) != json.dumps([expected], sort_keys=True):
                raise RuntimeError(f"{destination}: expected one delivery of {expected!r}; got {actual!r}")
            print(f"{destination}: delivered {json.dumps(actual[0], sort_keys=True)}", flush=True)
        except Exception:
            print(log_path.read_text(), flush=True)
            raise
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("daemon", type=Path, help="path to the built dispositord binary")
    parser.add_argument("guest", type=Path, help="path to the built WASI projection guest")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="dispositor-orders-") as directory, sink() as (url, seen):
        for destination, query in [("billing", "ToBilling"), ("warehouse", "ToWarehouse")]:
            run_mapping(args.daemon.resolve(), args.guest.resolve(), Path(directory),
                        destination, query, url, seen[f"/{destination}"])


if __name__ == "__main__":
    main()
