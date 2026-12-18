"""Disposable private-CA HTTPS -> isolated loopback signed ingress proof."""
import hashlib
import hmac
import http.client
import json
import os
from pathlib import Path
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BIN = sys.argv[1]
ROOT = Path(__file__).resolve().parents[3]
ROUTE = '/webhooks/fixture/sample'
KEY_A = b'fixture-signing-key-A-1234567890'
KEY_B = b'fixture-signing-key-B-1234567890'
API = 'fixture-compiled-api-key-123456'
assert len(KEY_A) == len(KEY_B) == 32
BODY = b'{"id":"record","payload":{"name":" example "}}'


def request(address, path, body=None, headers=None, context=None):
    cls = http.client.HTTPSConnection if context else http.client.HTTPConnection
    conn = cls(address, timeout=5, **({'context': context} if context else {}))
    try:
        conn.request('POST' if body is not None else 'GET', path, body, headers or {})
        res = conn.getresponse()
        return res.status, res.read()
    finally:
        conn.close()


def signed(key=KEY_A, body=BODY, route=ROUTE, event='event-1', when=None):
    ts = str(int(time.time()) if when is None else when)
    tag = hmac.new(key, f'dispositor-webhook-v1\nPOST\n{route}\n{ts}\n{event}\n'.encode() + body, hashlib.sha256).hexdigest()
    return {'Content-Type': 'application/json', 'Idempotency-Key': event,
            'X-Dispositor-Timestamp': ts, 'X-Dispositor-Signature': 'v1=' + tag,
            'X-API-Key': API}


class Quiet(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass


def start_server(handler, tls=None):
    server = ThreadingHTTPServer(('127.0.0.1', 0), handler)
    if tls:
        server.socket = tls.wrap_socket(server.socket, server_side=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


def addr(server):
    return f'127.0.0.1:{server.server_port}'


def run(directory):
    d = Path(directory)
    subprocess.run(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1', '-subj', '/CN=localhost', '-addext', 'subjectAltName=IP:127.0.0.1', '-keyout', str(d/'tls.key'), '-out', str(d/'tls.crt')], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_tls.load_cert_chain(d/'tls.crt', d/'tls.key')
    client_tls = ssl.create_default_context(cafile=str(d/'tls.crt'))
    seen = []
    backend = None
    lost = []
    class Sink(Quiet):
        def do_POST(self):
            data = self.rfile.read(int(self.headers['Content-Length']))
            seen.append((data, dict(self.headers)))
            self.send_response(204)
            self.end_headers()
    class Proxy(Quiet):
        def do_GET(self):
            self.send_error(404)
        def do_POST(self):
            # Exact route allowlist, no management, no forwarding/rewrite headers.
            if self.path != ROUTE:
                self.send_error(404)
                return
            length = int(self.headers.get('Content-Length', '0'))
            if not 0 <= length <= 1024*1024:
                self.send_error(413)
                return
            body = self.rfile.read(length)
            headers = {}
            for name in ('Content-Type', 'Idempotency-Key', 'X-Dispositor-Timestamp', 'X-Dispositor-Signature', 'X-API-Key'):
                values = self.headers.get_all(name, [])
                if len(values) > 1:
                    self.send_error(400)
                    return
                if values:
                    headers[name] = values[0]
            status, result = request(backend, self.path, body, headers)
            if self.headers.get('Idempotency-Key') == 'lost' and not lost:
                lost.append((status, result))
                self.close_connection = True
                return
            self.send_response(status)
            self.end_headers()
            self.wfile.write(result)
    sink = start_server(Sink)
    proxy = start_server(Proxy, server_tls)
    host = None
    try:
        fixture = ROOT/'crates/dispositor-grapheme/fixtures'
        bundles = d/'bundles'
        published = json.loads(subprocess.check_output([BIN, 'bundle-publish', str(bundles), str(fixture/'normalize-a.gr'), 'Normalize', 'core', 'echo', str(fixture/'normalize-a.wasm')]))
        policy = d/'policy.json'
        policy.write_text(json.dumps({published['module_digest']: ['core.echo']}))
        docket = (ROOT/'examples/keryx/p01-receiver.yaml').read_text().replace('127.0.0.1:8091/a', addr(sink)+'/a').replace('  endpoint:', '  authentication: {type: api_key, secret_env: WEBHOOK_KEY}\n  endpoint:')
        package = d/'receiver.json'
        package.write_text(json.dumps({'docket_yaml': docket, 'binding': {'version': 1, 'tenant': 'fixture', 'entrypoint': 'Normalize', 'bundle_digest': published['artifact_digest']}}))
        secret = d/'secret'
        def rotate(key):
            tmp = d/'new-secret'
            tmp.write_bytes(key)
            tmp.chmod(0o600)
            tmp.replace(secret)
        rotate(KEY_A)
        scope = hashlib.sha256(b'["fixture","sample"]').hexdigest().upper()
        env = dict(os.environ, DISPOSITOR_SIGNED_LISTEN='127.0.0.1:0', DISPOSITOR_BUNDLE_DIR=str(bundles), DISPOSITOR_MODULE_POLICY=str(policy), DISPOSITOR_INGRESS_66697874757265_WEBHOOK_KEY=API)
        env['DISPOSITOR_SIGNED_FILE_'+scope] = str(secret)
        db = d/'receiver.db'
        logs = []
        def boot():
            nonlocal host, backend
            log = d/f'host-{len(logs)}.log'
            logs.append(log)
            with log.open('wb') as f:
                host = subprocess.Popen([BIN, 'run-keryx', str(package), str(db), '127.0.0.1:0', '1'], env=env, stdout=f, stderr=f)
            deadline = time.monotonic()+20
            while time.monotonic()<deadline:
                lines = log.read_text().splitlines()
                management = next((l.split()[-1] for l in lines if l.startswith('dispositord fixture listening on ')), None)
                backend = next((l.split()[-1] for l in lines if l.startswith('signed webhook listener on ')), None)
                if management and backend:
                    return management
                assert host.poll() is None, 'host startup failed'
                time.sleep(.05)
            raise AssertionError('host startup timed out')
        def stop():
            nonlocal host
            host.kill()
            host.wait(timeout=10)
            host = None
        management = boot()
        def post(headers, body=BODY, path=ROUTE):
            return request(addr(proxy), path, body, headers, client_tls)
        def inspect():
            status, data = request(management, '/inspect')
            assert status == 200
            for key in (KEY_A, KEY_B, API.encode()):
                assert key not in data
            return json.loads(data)
        assert request(backend, '/inspect')[0] == 404
        assert request(addr(proxy), '/inspect', context=client_tls)[0] == 404
        assert request(management, ROUTE, BODY, signed())[0] == 404
        assert post({'Idempotency-Key':'unsigned','X-API-Key':API,'Content-Type':'application/json'})[0] == 401
        assert post(signed(key=KEY_B))[0] == 401
        assert post(signed(when=int(time.time())-301))[0] == 401
        assert post(signed(when=int(time.time())+31))[0] == 401
        assert post(signed(), BODY+b' ')[0] == 401
        assert post(signed(route='/webhooks/fixture/other'))[0] == 401
        assert post(signed(), path='/webhooks/fixture/other')[0] == 404
        wrong = signed(); wrong['Idempotency-Key'] = 'changed-key'
        assert post(wrong)[0] == 401
        wrong = signed(); wrong.pop('X-API-Key')
        assert post(wrong)[0] == 401
        assert request(backend, ROUTE+'?query=1', BODY, signed())[0] == 404
        assert not inspect()['jobs'] and not seen
        status, reply = post(signed())
        assert status == 202
        assert post(signed()) == (202, reply)
        changed = b'{"id":"record","payload":{"name":"changed"}}'
        assert post(signed(body=changed), changed)[0] == 400
        try:
            post(signed(event='lost'))
            raise AssertionError('expected lost response')
        except http.client.RemoteDisconnected:
            pass
        assert lost[0][0] == 202
        # Wait for the admitted jobs to settle before hard restart; the client
        # still has no acknowledgement for the lost request.
        deadline = time.monotonic()+20
        while time.monotonic()<deadline:
            jobs = inspect()['jobs']
            if len(jobs)==4 and all(j['state']=='Succeeded' for j in jobs):
                break
            time.sleep(.05)
        else:
            raise AssertionError('expected two roots and two deliveries before restart')
        stop()
        management = boot()
        assert post(signed(event='lost')) == lost[0]
        assert post(signed()) == (202, reply)
        assert post(signed(body=changed), changed)[0] == 400
        rotate(KEY_B)
        assert post(signed())[0] == 401
        assert post(signed(key=KEY_B)) == (202, reply)
        assert post(signed(key=KEY_B, event='rotated'))[0] == 202
        deadline = time.monotonic()+20
        while time.monotonic()<deadline:
            jobs = inspect()['jobs']
            if len(jobs)==6 and all(j['state']=='Succeeded' for j in jobs):
                break
            time.sleep(.05)
        else:
            raise AssertionError('expected exactly three roots and three deliveries')
        # Crash could duplicate a delivery; all captured headers must exclude ingress auth.
        assert seen
        for data, headers in seen:
            assert not any(k.lower() in ('x-dispositor-signature','x-dispositor-timestamp','x-api-key') for k in headers)
            for key in (KEY_A, KEY_B, API.encode()):
                assert key not in data
        stop()
        for path in logs + list(d.glob('receiver.db*')):
            if path.is_file():
                data = path.read_bytes()
                for key in (KEY_A, KEY_B, API.encode()):
                    assert key not in data
        print('signed TLS ingress: invalid/freshness/route/body/key, compiled policy, isolated management, no unauthorized jobs, duplicate/conflict/lost-ack/restart/rotation, redaction passed')
    finally:
        if host is not None:
            host.kill(); host.wait(timeout=10)
        proxy.shutdown(); proxy.server_close()
        sink.shutdown(); sink.server_close()


with tempfile.TemporaryDirectory(prefix='dispositor-signed-') as work:
    run(work)
