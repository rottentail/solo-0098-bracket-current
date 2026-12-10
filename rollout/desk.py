"""Thin client for the desk's public API, used by the rolling entry."""
import json
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from current.errors import Fault


class Desk:
    def __init__(self, origin, timeout=3.0):
        self.origin = origin.rstrip('/')
        self.timeout = timeout

    def exchange(self, method, path, data=None, timeout=None):
        body = None if data is None else json.dumps(data).encode()
        request = Request(self.origin + path, data=body, method=method,
                          headers={'Content-Type': 'application/json'})
        started = time.monotonic_ns()
        try:
            response = urlopen(request, timeout=timeout or self.timeout)
        except HTTPError as error:
            response = error
        with response:
            payload = json.load(response)
            elapsed = (time.monotonic_ns() - started) / 1_000_000
            return response.status, payload, elapsed

    def get(self, path, timeout=None):
        return self.exchange('GET', path, timeout=timeout)

    def post(self, path, data=None, timeout=None):
        return self.exchange('POST', path, data if data is not None else {}, timeout=timeout)

    def state(self):
        status, payload, _ = self.get('/api/state')
        if status != 200:
            raise Fault(status, payload.get('code'), payload.get('message'))
        return payload

    def routes(self):
        return {row['band']: row for row in self.state()['routes']}

    def check(self, band):
        status, payload, _ = self.post('/api/check', {'band': band})
        return status, payload

    def reconcile(self):
        return self.get('/api/reconcile')

    def frozen_reconcile(self):
        """Counts pinned to the journal prefix, safe while intake continues."""
        return self.get('/api/reconcile/frozen')

    def crossing(self, band, target):
        status, payload, _ = self.post('/api/crossings', {'band': band, 'target': target})
        if status not in (200, 201):
            raise Fault(status, payload.get('code'), payload.get('message'))
        return payload

    def activate(self, crossing_id):
        return self.post(f'/api/crossings/{crossing_id}/activate')

    def intake(self, sender, key, band, item):
        status, payload, _ = self.post('/api/intake', {'sender':sender,'key':key,
                                                       'band':band,'item':item})
        if status != 200:
            raise Fault(status, payload.get('code'), payload.get('message'))
        return payload

    def claim(self, band, lease_ms=3000):
        status, payload, _ = self.post('/api/claim', {'band':band,'lease_ms':lease_ms})
        return status, payload

    def settle(self, token, outcome='done', delay=0, timeout=None):
        return self.post('/api/settle', {'token':token,'outcome':outcome,'delay_ms':delay},
                         timeout=timeout)
