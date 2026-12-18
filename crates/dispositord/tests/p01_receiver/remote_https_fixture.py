"""Disposable TLS fixture; only synthetic markers, no credential values in events."""
import http.server
import json
import pathlib
import ssl
import subprocess
import sys
import threading
import urllib.parse

root = pathlib.Path(sys.argv[1])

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
        ok = self.headers.get('X-API-Key') == 'REMOTE-SYNTHETIC-API' and not self.headers.get('Authorization')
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
        auth = self.headers.get('Authorization')
        old = auth == 'Bearer REMOTE-SYNTHETIC-OLD'
        fresh = auth == 'Bearer REMOTE-SYNTHETIC-NEW'
        mode = (root / 'mode').read_text()
        self.event('sink', old=old, fresh=fresh, api_absent=not self.headers.get('X-API-Key'),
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
