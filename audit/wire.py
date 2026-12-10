"""Minimal JSON wire used by the independent acceptance drill.

The drill talks only to the public HTTP contract; it never imports the
production package. Every call records the client send and receive instants so
that the verifier can reason about which line was current when a claim was
issued.
"""
import json
import socket
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

POOLS = ('reed', 'mist')


class Wire:
    def __init__(self, desk, pools=None, timeout=3.0):
        self.desk = desk.rstrip('/')
        self.pools = dict(pools or {pool: f'http://{pool}:8080' for pool in POOLS})
        self.timeout = timeout

    @staticmethod
    def now_ms():
        return time.time_ns() // 1_000_000

    def call(self, name, data=None):
        return self._exchange(self.desk + '/api/' + name, data)

    def get(self, path):
        return self._exchange(self.desk + path, None)

    def pool_witness(self, pool, fence):
        url = self.pools[pool] + f'/witness?fence={fence}'
        return self._exchange(url, None)['body']

    def _exchange(self, url, data):
        sent = self.now_ms()
        body = None if data is None else json.dumps(data).encode()
        request = Request(url, data=body, headers={'Content-Type': 'application/json'})
        try:
            response = urlopen(request, timeout=self.timeout)
        except HTTPError as error:
            response = error
        except URLError as error:
            raise RuntimeError(f'{url}: {error.reason}') from None
        with response:
            try:
                payload = json.load(response)
            except ValueError:
                payload = {}
            status = response.status
        return {'status': status, 'body': payload,
                'sent_at': sent, 'received_at': self.now_ms()}


    def blind_settle(self, token, outcome='done'):
        """Commit a settlement without ever reading the response.

        The request is written in full and the socket is closed unread, so the
        client genuinely does not obtain a receipt. A later retry with the same
        token must return the original result.
        """
        parts = urlsplit(self.desk)
        body = json.dumps({'token': token, 'outcome': outcome}).encode()
        payload = (b'POST /api/settle HTTP/1.1\r\nHost: ' + parts.hostname.encode()
                   + b'\r\nContent-Type: application/json\r\nContent-Length: '
                   + str(len(body)).encode() + b'\r\nConnection: close\r\n\r\n' + body)
        with socket.create_connection((parts.hostname, parts.port or 80), timeout=self.timeout) as link:
            link.sendall(payload)
            time.sleep(0.05)      # let the handler commit before the socket dies
        return True
