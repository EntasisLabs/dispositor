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
def sink(retry_warehouse=False):
    deliveries = {"/billing": [], "/warehouse": []}
    attempts = {"/billing": [], "/warehouse": []}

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
            status = (503 if retry_warehouse and self.path == "/warehouse"
                      and len(deliveries[self.path]) == 1 else (200 if retry_warehouse else 204))
            attempts[self.path].append(({k.lower(): v for k, v in self.headers.items()}, status))
            self.send_response(status)
            self.end_headers()

        def log_message(self, *_):
            pass

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", deliveries, attempts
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


def run_orders(daemon, guest, work, sink_url, deliveries, attempts, duplicate=False):
    store = work / "bundles"
    references = {}
    policy = {}
    for destination, query in [("billing", "ToBilling"), ("warehouse", "ToWarehouse")]:
        published = json.loads(subprocess.check_output([
            daemon, "bundle-publish", store, HERE / f"{destination}.gr",
            query, "projection", "emit", guest,
        ]))
        references[destination] = {"entrypoint": query, "artifact_digest": published["artifact_digest"]}
        policy[published["module_digest"]] = ["projection.emit"]
    policy_path = work / "modules.json"
    policy_path.write_text(json.dumps(policy))
    docket = work / "orders.yaml"
    docket.write_text(json.dumps({
        "version": 1, "tenant": "fixture", "integration": "orders", "webhook": True,
        "transform": references["billing"],
        "destinations": [
            {"id": "billing", "url": f"{sink_url}/billing"},
            {"id": "warehouse", "url": f"{sink_url}/warehouse", "transform": references["warehouse"]},
        ],
    }, indent=2))
    subprocess.run([daemon, "validate", docket], check=True)
    env = {key: value for key, value in os.environ.items() if not key.lower().endswith("_proxy")}
    env.update(DISPOSITOR_BUNDLE_DIR=str(store), DISPOSITOR_MODULE_POLICY=str(policy_path))
    log_path = work / "orders.log"
    with log_path.open("wb") as log, subprocess.Popen([
        daemon, "run", docket, work / "orders.db", "127.0.0.1:0",
    ], env=env, stdout=log, stderr=subprocess.STDOUT) as process:
        try:
            def ready():
                match = re.search(r"fixture listening on (127\.0\.0\.1:\d+)", log_path.read_text())
                return match and f"http://{match[1]}"

            base = wait_for(process, ready, "orders listener")
            def submit():
                status, admission = read_json(
                    f"{base}/webhooks/fixture/orders", data=(HERE / "order.json").read_bytes(),
                    headers={"Content-Type": "application/json", "Idempotency-Key": "demo-order-1042"},
                )
                assert status == 202 and admission.get("job_id"), (status, admission)
                return admission["job_id"]

            root = submit()
            def completed():
                try:
                    _, inspection = read_json(f"{base}/inspect")
                except (URLError, TimeoutError):
                    return False
                jobs = inspection["jobs"]
                if any(job["state"] in {"DeadLetter", "Canceled"} for job in jobs):
                    raise RuntimeError(f"orders: terminal failure: {jobs}")
                return jobs if len(jobs) == 5 and all(job["state"] == "Succeeded" for job in jobs) else False

            jobs = wait_for(process, completed, "one run and both mapping/delivery children")
            assert {job["run"] for job in jobs} == {root}, jobs
            assert {job["destination"] for job in jobs if job["kind"] == "delivery"} == {"billing", "warehouse"}, jobs
            assert len({job["id"] for job in jobs}) == 5, jobs
            if duplicate:
                assert submit() == root
                time.sleep(1)
                assert completed() == jobs
            keys = set()
            for destination, count in [("billing", 1), ("warehouse", 2)]:
                seen = deliveries[f"/{destination}"]
                expected = json.loads((HERE / f"{destination}.expected.json").read_text())
                assert len(seen) == count, seen
                assert len(set(seen)) == 1, seen  # exact body bytes AND delivery key
                key, body = seen[0]
                assert json.dumps(json.loads(body), sort_keys=True) == json.dumps(expected, sort_keys=True), body
                headers = attempts[f"/{destination}"]
                statuses = [status for _, status in headers]
                assert statuses == ([200] if destination == "billing" else [503, 200]), statuses
                assert all(h.get("X-Correlation-Id", h.get("x-correlation-id")) == root for h, _ in headers), headers
                delivery = next(j for j in jobs if j["kind"] == "delivery" and j["destination"] == destination)
                assert delivery["id"] == key and delivery["completed_attempts"] == count, delivery
                keys.add(key)
                print(f"run={root} destination={destination} attempts={count} statuses={statuses} unique_keys=1 body={body.decode()}", flush=True)
            assert len(keys) == 2
            if duplicate:
                print("duplicate admission returned original job; no added work", flush=True)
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
    parser.add_argument("--one-docket", action="store_true", help="run destination-specific orders and duplicate admission proof")
    args = parser.parse_args()
    if args.one_docket:
        for duplicate in [False, True]:
            with tempfile.TemporaryDirectory(prefix="dispositor-orders-") as directory, sink(True) as (url, seen, attempts):
                run_orders(args.daemon.resolve(), args.guest.resolve(), Path(directory), url, seen, attempts, duplicate)
        return
    with tempfile.TemporaryDirectory(prefix="dispositor-orders-") as directory, sink() as (url, seen, _attempts):
        for destination, query in [("billing", "ToBilling"), ("warehouse", "ToWarehouse")]:
            run_mapping(args.daemon.resolve(), args.guest.resolve(), Path(directory),
                        destination, query, url, seen[f"/{destination}"])


if __name__ == "__main__":
    main()
