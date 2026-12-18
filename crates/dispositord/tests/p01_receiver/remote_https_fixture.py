"""Disposable TLS fixture; only synthetic markers, no credential values in events."""
import http.server
import json
import pathlib
import ssl
import subprocess
import sys
import threading
import time
import urllib.parse

root = pathlib.Path(sys.argv[1])
source_scheme, dest_scheme = sys.argv[2:]

def openssl(*args):
    subprocess.run(['openssl', *args], cwd=root, check=True,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

openssl('req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '2',
        '-subj', '/CN=Disposable Test Root', '-keyout', 'ca.key', '-out', 'ca.pem',
        '-addext', 'basicConstraints=critical,CA:TRUE')
openssl('req', '-new', '-newkey', 'rsa:2048', '-nodes', '-subj', '/CN=127.0.0.1',
        '-keyout', 'server.key', '-out', 'server.csr')
(root / 'ext').write_text('subjectAltName=IP:127.0.0.1\n'
                          'basicConstraints=critical,CA:FALSE\nextendedKeyUsage=serverAuth\n')
openssl('x509', '-req', '-in', 'server.csr', '-CA', 'ca.pem', '-CAkey', 'ca.key',
        '-CAcreateserial', '-days', '2', '-extfile', 'ext', '-out', 'server.pem')
context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
context.load_cert_chain(root / 'server.pem', root / 'server.key')
# Separate bad leaves signed by the same trusted CA: isolate name and expiry.
def bad_leaf(name, san, days):
    (root / 'ext').write_text(f'subjectAltName={san}\n'
                              'basicConstraints=critical,CA:FALSE\nextendedKeyUsage=serverAuth\n')
    openssl('x509', '-req', '-in', 'server.csr', '-CA', 'ca.pem', '-CAkey', 'ca.key',
            '-CAcreateserial', '-days', days, '-extfile', 'ext', '-out', f'{name}.pem')
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(root / f'{name}.pem', root / 'server.key')
    return ctx

bad_contexts = {'wrong-name': bad_leaf('wrong-name', 'IP:127.0.0.2', '2'),
                'expired': bad_leaf('expired', 'IP:127.0.0.1', '0')}
time.sleep(1.1)  # zero-day leaf must be past its notAfter second

def select_cert(sock, _name, _context):
    mode = (root / 'mode').read_text()
    if mode in bad_contexts:
        sock.context = bad_contexts[mode]

context.sni_callback = select_cert
lock = threading.Lock()

class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def reply(self, status, body=b'', **headers):
        self.send_response(status)
        for name, value in headers.items():
            self.send_header(name, value)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def event(self, event, **values):
        with lock, (root / 'events').open('a') as f:
            f.write(json.dumps(dict(event=event, **values)) + '\n')

    def do_GET(self):
        if self.server != source or urllib.parse.urlsplit(self.path).path != '/poll':
            self.event('denied-target')
            return self.reply(403)
        mode = (root / 'mode').read_text()
        expected = 'REMOTE-SYNTHETIC-SOURCE-ROTATED' if mode == 'rotated-source' else 'REMOTE-SYNTHETIC-API'
        if source_scheme == 'bearer':
            ok = self.headers.get('Authorization') == f'Bearer {expected}' and not self.headers.get('X-API-Key')
        else:
            ok = self.headers.get('X-API-Key') == expected and not self.headers.get('Authorization')
        self.event('poll', auth_ok=ok, query=urllib.parse.urlsplit(self.path).query)
        if not ok:
            return self.reply(403)
        if mode == 'source-redirect':
            return self.reply(307, Location=trap_url)
        if mode == 'cross-link':
            return self.reply(200, b'{"records":[]}', Link=f'<{trap_url}>; rel="next"')
        if mode == 'path-link':
            return self.reply(200, b'{"records":[]}', Link='</other?size=1>; rel="next"')
        if 'page=2' not in self.path:
            return self.reply(200, b'{"records":[{"id":"first","payload":{"id":1}}]}',
                              Link=f'<{source_url}?page=2>; rel="next"')
        return self.reply(200, b'{"records":[{"id":"second","payload":{"id":2}}]}')

    def do_POST(self):
        if self.server != source or self.path != '/sink':
            self.event('denied-target')
            return self.reply(403)
        body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        if dest_scheme == 'bearer':
            auth = self.headers.get('Authorization')
            prefix = 'Bearer '
            other_absent = not self.headers.get('X-API-Key')
        else:
            auth = self.headers.get('X-API-Key')
            prefix = ''
            other_absent = not self.headers.get('Authorization')
        old = auth == prefix + 'REMOTE-SYNTHETIC-OLD'
        fresh = auth == prefix + 'REMOTE-SYNTHETIC-NEW'
        mode = (root / 'mode').read_text()
        self.event('sink', old=old, fresh=fresh, other_auth_absent=other_absent,
                   key=self.headers.get('Idempotency-Key'), body=body)
        if mode == 'dest-redirect':
            return self.reply(307, Location=trap_url)
        if old:
            return self.reply(401, b'REMOTE-SYNTHETIC-OLD')
        return self.reply(204 if fresh else 403)

def server():
    s = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    s.socket = context.wrap_socket(s.socket, server_side=True)
    return s

source, trap = server(), server()
source_url = f'https://127.0.0.1:{source.server_port}/poll'
trap_url = f'https://127.0.0.1:{trap.server_port}/trap'
threading.Thread(target=trap.serve_forever, daemon=True).start()
(root / 'ready').write_text(source_url)
source.serve_forever()
