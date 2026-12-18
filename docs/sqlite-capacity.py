#!/usr/bin/env python3
"""Bounded Linux single-owner native HTTP benchmark; synthetic data only."""
import argparse
import collections
import concurrent.futures
import hashlib
import http.server
import json
import math
import os
from pathlib import Path
import re
import subprocess
import threading
import time
import urllib.error
import urllib.request

TERMINAL = {'Succeeded', 'DeadLetter', 'Canceled'}
REF = {'entrypoint': 'echo', 'artifact_digest': 'native-fixture'}
CLOCK = time.monotonic


def request(addr, path, body=None, key=None):
    headers = {} if key is None else {'Content-Type': 'application/json', 'Idempotency-Key': key}
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(urllib.request.Request('http://' + addr + path, body, headers), timeout=4) as reply:
            return reply.status, json.load(reply)
    except urllib.error.HTTPError as exc:
        return exc.code, None


def percentiles(values):
    values = sorted(values)
    return {f'p{p}': round(values[math.ceil(len(values)*p/100)-1]*1000, 3) if values else None
            for p in (50, 95, 99)} | {'n': len(values)}


def run(binary, root, name, size, destinations, mapped, workers, clients, latency, pattern, count=24, guest=None):
    root.mkdir(mode=0o700)
    start = CLOCK()
    events, admissions, samples = [], [], []
    lock = threading.Lock()
    mode = 'healthy'
    attempts = collections.Counter()
    proc = None
    origin = None
    db = root / 'ledger.sqlite'
    deadline = start + 150
    failure = []
    epochs = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            nonlocal mode
            wire = self.rfile.read(int(self.headers['Content-Length']))
            key = self.headers.get('Idempotency-Key')
            run_id = self.headers.get('X-Correlation-Id')
            with lock:
                attempts[key] += 1
                current = mode
                status = 503 if current == 'outage' else 200
                ambiguous = current == 'ambiguous' and attempts[key] == 1
                delay = 11 if ambiguous else latency
                event = {'arrival': CLOCK()-start, 'target': self.path, 'key': key, 'run': run_id,
                         'sha256': hashlib.sha256(wire).hexdigest(), 'bytes': len(wire),
                         'body': json.loads(wire),
                         'status_planned': status, 'accepted_at': None, 'response_written_at': None,
                         'ambiguous': ambiguous, 'response_error': None}
                events.append(event)
                # Model a non-deduplicating receiver committing before the lost response.
                if ambiguous:
                    event['accepted_at'] = CLOCK()-start
            time.sleep(delay)
            with lock:
                if status == 200 and not ambiguous:
                    event['accepted_at'] = CLOCK()-start
            try:
                self.send_response(status)
                self.send_header('Content-Length', '0')
                self.end_headers()
                with lock:
                    event['response_written_at'] = CLOCK()-start
            except OSError as exc:
                with lock:
                    event['response_error'] = type(exc).__name__

        def log_message(self, *_):
            pass

    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    server.daemon_threads = False
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    config = {'version': 1, 'tenant': 'bench', 'integration': 'capacity', 'webhook': True,
              'transform': REF, 'destinations': [{'id': f'd{i}', 'url': f'http://127.0.0.1:{server.server_port}/d{i}',
                  **({'transform': REF} if mapped else {})} for i in range(destinations)]}
    docket = root / 'docket.json'
    env = {'PATH': os.defpath, 'HOME': str(root), 'LANG': 'C', 'NO_PROXY': '127.0.0.1'}
    command = 'run-native-fixture'
    if guest:
        script = root/'echo.gr'
        script.write_text('import projection from "example/projection"\nquery BenchEcho($input: Any) { projection.emit(value: $input.payload) }\n')
        published = json.loads(subprocess.check_output([str(binary), 'bundle-publish', str(root/'bundles'),
                               str(script), 'BenchEcho', 'projection', 'emit', str(guest)], env=env, timeout=30))
        config['transform'] = {'entrypoint': 'BenchEcho', 'artifact_digest': published['artifact_digest']}
        policy = root/'policy.json'
        policy.write_text(json.dumps({published['module_digest']: ['projection.emit']}))
        env.update(DISPOSITOR_BUNDLE_DIR=str(root/'bundles'), DISPOSITOR_MODULE_POLICY=str(policy))
        command = 'run'
    docket.write_text(json.dumps(config))

    def launch():
        nonlocal proc, origin
        log = root / f'daemon-{len(epochs)}.log'
        with log.open('wb') as out:
            proc = subprocess.Popen([str(binary), command, str(docket), str(db),
                                     '127.0.0.1:0', str(workers)], env=env, stdout=out, stderr=subprocess.STDOUT)
        epochs.append({'pid': proc.pid, 'start': CLOCK()-start})
        until = CLOCK()+10
        while CLOCK() < until:
            match = re.search(r'fixture listening on (127\.0\.0\.1:\d+)', log.read_text(errors='replace'))
            if proc.poll() is not None:
                raise RuntimeError(f'daemon exited {proc.returncode}; see {log}')
            if match:
                origin = match[1]
                return
            time.sleep(.03)
        raise TimeoutError('daemon startup')

    def halt(crash=False):
        nonlocal proc
        if proc is None:
            return
        if proc.poll() is None:
            proc.kill() if crash else proc.terminate()
            try:
                proc.wait(12)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(5)
        epochs[-1].update(exit=proc.returncode, end=CLOCK()-start, intentional_kill=crash)
        proc = None
        if epochs[-1]['exit'] != (-9 if crash else 0):
            raise RuntimeError(f'unexpected daemon exit {epochs[-1]}')

    def inspect():
        status, page = request(origin, '/inspect')
        if status != 200 or page.get('next_after'):
            raise RuntimeError(f'incomplete inspection: {status}')
        jobs = page['jobs']
        return jobs

    def sample():
        jobs = inspect()
        stat = Path(f'/proc/{proc.pid}/stat').read_text().rsplit(')', 1)[1].split()
        rss = int(stat[21])*os.sysconf('SC_PAGE_SIZE')
        cpu = (int(stat[11])+int(stat[12]))/os.sysconf('SC_CLK_TCK')
        samples.append({'at': CLOCK()-start, 'pid': proc.pid, 'cpu_seconds': cpu, 'rss_bytes': rss,
                        'ledger_bytes': sum(p.stat().st_size for p in root.glob('ledger.sqlite*') if p.is_file()),
                        'states': dict(collections.Counter(j['state'] for j in jobs)),
                        'pending_jobs': sum(j['state'] not in TERMINAL for j in jobs)})
        return jobs

    def submit(i):
        key = f'{name}-{i}'
        payload = {'record': key, 'padding': 'x'*size}
        body = json.dumps({'id': key, 'payload': payload}).encode()
        sent = CLOCK()-start
        try:
            status, result = request(origin, '/webhooks/bench/capacity', body, key)
            rid = result.get('job_id') if result else None
            error = None
        except Exception as exc:
            status, rid, error = None, None, type(exc).__name__
        with lock:
            admissions.append({'input': key, 'sent': sent, 'finished': CLOCK()-start, 'http': status,
                               'run': rid, 'error': error, 'input_bytes': len(body),
                               'expected_output': payload})

    def wait_complete(expected, allow_dead=False):
        while CLOCK() < deadline:
            jobs = sample()
            delivery = [j for j in jobs if j['kind'] == 'delivery']
            if len(delivery) == expected and all(j['state'] in TERMINAL for j in jobs):
                if not allow_dead and any(j['state'] != 'Succeeded' for j in jobs):
                    raise RuntimeError('unexpected terminal failures')
                return jobs
            time.sleep(.1)
        raise TimeoutError('drain deadline')

    final_jobs = []
    recovery_at = None
    workload_start = None
    workload_end = None
    try:
        launch()
        submit(-1)
        wait_complete(destinations)
        with lock:
            mode = 'outage' if pattern in ('outage', 'recover') else 'ambiguous' if pattern == 'ambiguous' else 'healthy'
        workload_start = CLOCK()-start
        with concurrent.futures.ThreadPoolExecutor(max_workers=clients) as pool:
            futures = []
            for i in range(count):
                futures.append(pool.submit(submit, i))
                if pattern in ('steady', 'outage'):
                    # Offered rate, not a throughput target or open-loop infinite producer.
                    time.sleep(.15)
                if i % 4 == 0:
                    sample()
            for f in futures:
                f.result(timeout=8)
        workload_end = CLOCK()-start
        if pattern in ('outage', 'recover'):
            until = CLOCK()+(3 if pattern == 'outage' else 0)
            while CLOCK() < until:
                sample()
                time.sleep(.1)
            with lock:
                mode = 'healthy'
            recovery_at = CLOCK()-start
        elif pattern == 'restart':
            # Slow sink creates in-flight work; crash while backlog is observed.
            snapshot = sample()
            if not any(j['state'] not in TERMINAL for j in snapshot):
                raise RuntimeError('restart did not observe backlog')
            halt(crash=True)
            recovery_at = CLOCK()-start
            launch()
        else:
            recovery_at = workload_end
        final_jobs = wait_complete((count+1)*destinations, allow_dead=pattern in ('outage', 'recover'))
    except Exception as exc:
        failure.append(repr(exc))
    finally:
        if proc is not None:
            try:
                halt()
            except Exception as exc:
                failure.append(repr(exc))
        server.shutdown()
        server.server_close()
        thread.join(2)
    measured = [a for a in admissions if not a['input'].endswith('--1')]
    by_run = {a['run']: a for a in measured if a['http'] == 202 and a['run']}
    observed = [e for e in events if e['run'] in by_run]
    effects = [e for e in observed if e['accepted_at'] is not None]
    first = {}
    for e in sorted(effects, key=lambda e: e['accepted_at']):
        first.setdefault(e['key'], e)
    expected = count*destinations
    logical = [j for j in final_jobs if j['kind'] == 'delivery' and j['run'] in by_run]
    # Receiver keys must be stable per logical run and destination; bytes must be stable across retries.
    groups = collections.defaultdict(list)
    for e in observed:
        groups[(e['run'], e['target'])].append(e)
    for (rid, target), rows in groups.items():
        if any(e['body'] != by_run[rid]['expected_output'] for e in rows):
            failure.append(f'payload mismatch {rid}/{target}')
        if len({(e['key'], e['sha256']) for e in rows}) != 1 or not rows[0]['key']:
            failure.append(f'unstable wire identity {rid}/{target}')
    if len(measured) != count or len(by_run) != count or len(logical) != expected:
        failure.append('incomplete admission or inspection')
    if pattern != 'outage' and len(first) != expected:
        failure.append('missing accepted receiver effects')
    if pattern == 'ambiguous' and (len(effects) <= len(first) or not any(
            a['delivery_evidence'] == 'unknown_remote_outcome' for j in logical for a in j['attempt_history'])):
        failure.append('missing ambiguous retry effect or durable evidence')
    if pattern in ('outage', 'recover') and not any(e['status_planned'] == 503 for e in observed):
        failure.append('no observed outage')
    done = samples[-1]['at'] if samples else None
    elapsed = done-workload_start if done and workload_start is not None else None
    result = {'scenario': name, 'configuration': {'padding_bytes': size, 'destinations': destinations,
              'independent_native_echo': mapped, 'transform': 'Grapheme/WASI echo' if guest else 'native echo', 'workers': workers, 'clients': clients,
              'receiver_latency_s': latency, 'pattern': pattern, 'records': count, 'warmup_records': 1},
              'errors': failure, 'offered_inputs': count, 'admitted_inputs': len(by_run),
              'expected_logical_deliveries': expected, 'inspected_logical_deliveries': len(logical),
              'delivery_states': dict(collections.Counter(j['state'] for j in logical)),
              'observed_wire_attempts': len(observed), 'unattributed_wire_attempts': len([e for e in events if e['run'] not in by_run and e['run'] != next((a['run'] for a in admissions if a['input'].endswith('--1')), None)]),
              'observed_503': sum(e['status_planned'] == 503 for e in observed),
              'accepted_effects': len(effects), 'unique_effect_keys': len(first), 'repeat_effects': len(effects)-len(first),
              'without_observed_acceptance': expected-len(first), 'without_wire_observation': expected-len(groups),
              'admission_ms': percentiles([a['finished']-a['sent'] for a in measured if a['http']==202]),
              'first_effect_e2e_ms': percentiles([e['accepted_at']-by_run[e['run']]['sent'] for e in first.values()]),
              'elapsed_s': elapsed, 'workload_start': workload_start, 'workload_end': workload_end, 'recovery_at': recovery_at, 'admitted_records_per_s': len(by_run)/elapsed if elapsed else None,
              'unique_effects_per_s': len(first)/elapsed if elapsed else None,
              'drain_s': done-recovery_at if done and recovery_at is not None else None,
              'peak_sampled_pending_jobs': max((s['pending_jobs'] for s in samples), default=None),
              'peak_sampled_rss_bytes': max((s['rss_bytes'] for s in samples), default=None),
              'sampled_daemon_cpu_seconds': sum(max(s['cpu_seconds'] for s in samples if s['pid']==pid) for pid in {s['pid'] for s in samples}),
              'peak_sampled_ledger_bytes': max((s['ledger_bytes'] for s in samples), default=None),
              'final_ledger_bytes': sum(p.stat().st_size for p in root.glob('ledger.sqlite*') if p.is_file()),
              'epochs': epochs, 'admissions': admissions, 'receiver_events': events, 'samples': samples,
              'final_jobs': final_jobs}
    (root/'result.json').write_text(json.dumps(result, indent=2))
    print(json.dumps({k: v for k,v in result.items() if k not in ('admissions','receiver_events','samples','final_jobs')}), flush=True)
    if failure:
        raise RuntimeError(f'{name}: {failure}')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('binary', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('--guest', type=Path, required=True, help='exact-head packaged WASI projection guest')
    parser.add_argument('--repetitions', type=int, choices=(1,2,3), default=2)
    args = parser.parse_args()
    if os.uname().sysname != 'Linux':
        parser.error('Linux only')
    binary = args.binary.resolve(strict=True)
    guest = args.guest.resolve(strict=True)
    out = args.output.resolve()
    out.mkdir(mode=0o700)
    source = Path(__file__).resolve().parent.parent
    def cmd(*argv):
        return subprocess.check_output(argv, cwd=source, text=True, timeout=10).strip()
    if cmd('git','status','--porcelain'):
        raise RuntimeError('source must be clean')
    metadata = {'head': cmd('git','rev-parse','HEAD'), 'tree': cmd('git','rev-parse','HEAD^{tree}'),
                'binary_sha256': cmd('sha256sum',str(binary)), 'guest_sha256': cmd('sha256sum',str(guest)), 'lock_sha256': cmd('sha256sum','Cargo.lock'),
                'uname': cmd('uname','-a'), 'cpu': cmd('lscpu'), 'memory': cmd('free','-b'),
                'filesystem': cmd('findmnt','-T',str(out),'-o','SOURCE,FSTYPE,OPTIONS'),
                'os': Path('/etc/os-release').read_text(), 'rustc': cmd('rustc','-vV'),
                'cargo': cmd('cargo','-V'), 'python': cmd('python3','--version'),
                'repetitions': args.repetitions, 'profile': 'caller supplied binary; baseline builds dev profile'}
    (out/'metadata.json').write_text(json.dumps(metadata, indent=2))
    matrix = [
        ('steady', 128, 2, False, 4, 2, .005, 'steady', 24),
        ('burst', 128, 2, False, 4, 8, .005, 'burst', 24),
        ('large', 65536, 2, False, 4, 8, .005, 'burst', 24),
        ('fanout', 128, 4, False, 4, 8, .005, 'burst', 24),
        ('mapped', 128, 4, True, 4, 8, .005, 'burst', 24),
        ('serial', 128, 2, False, 1, 1, .005, 'burst', 24),
        ('slow', 128, 2, False, 4, 8, .15, 'burst', 24),
        ('wasm', 128, 2, False, 4, 8, .005, 'burst', 24, guest),
        ('recover', 128, 2, False, 4, 8, .15, 'recover', 24),
        ('outage', 128, 2, False, 4, 8, .005, 'outage', 24),
        ('ambiguous', 128, 2, False, 4, 4, .005, 'ambiguous', 4),
        ('restart', 128, 2, False, 2, 8, .5, 'restart', 16),
    ]
    for rep in range(args.repetitions):
        for name, *settings in matrix:
            label = f'{name}-{rep+1}'
            run(binary, out/label, label, *settings)


if __name__ == '__main__':
    main()
