"""Minimal HTTP client for the lab harness (stdlib only)."""
import json
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


class HttpResult:
    __slots__ = ('status', 'payload', 'raw', 'elapsed_ms')

    def __init__(self, status, payload, raw, elapsed_ms):
        self.status = status
        self.payload = payload
        self.raw = raw
        self.elapsed_ms = elapsed_ms

    def __getitem__(self, key):
        if key == 'status':
            return self.status
        if key == 'payload':
            return self.payload
        if key == 'raw':
            return self.raw
        if key in ('elapsed_ms', 'elapsed'):
            return self.elapsed_ms
        raise KeyError(key)

    def code(self):
        if isinstance(self.payload, dict):
            return self.payload.get('code')
        return None


def request(method, url, body=None, timeout=5.0, raw=None, headers=None):
    """Perform one HTTP call. Never raises for HTTP error statuses."""
    data = None
    hdrs = {'Content-Type': 'application/json'}
    if headers:
        hdrs.update(headers)
    if raw is not None:
        data = raw if isinstance(raw, bytes) else str(raw).encode()
    elif body is not None:
        data = json.dumps(body, ensure_ascii=False).encode()
    req = Request(url, data=data, headers=hdrs, method=method)
    start = time.monotonic_ns()
    try:
        try:
            response = urlopen(req, timeout=timeout)
        except HTTPError as error:
            response = error
        raw_bytes = response.read()
        status = response.status
    except (URLError, OSError, TimeoutError) as error:
        elapsed = (time.monotonic_ns() - start) / 1_000_000
        return HttpResult(0, {'code': 'transport_error', 'message': str(error)}, b'', round(elapsed, 3))
    elapsed = (time.monotonic_ns() - start) / 1_000_000
    try:
        payload = json.loads(raw_bytes.decode()) if raw_bytes else None
    except (ValueError, UnicodeDecodeError):
        payload = {'_raw': raw_bytes.decode('utf-8', 'replace')}
    return HttpResult(status, payload, raw_bytes, round(elapsed, 3))


class LabClient:
    def __init__(self, base_url, timeout=5.0):
        self.base = base_url.rstrip('/')
        self.timeout = timeout

    def call(self, path, body=None, method='POST', timeout=None, raw=None):
        if path.startswith('http://') or path.startswith('https://'):
            url = path
        else:
            url = self.base + ('/' + path.lstrip('/'))
        return request(method, url, body, timeout=timeout or self.timeout, raw=raw)

    def api(self, path, body=None, method='POST', timeout=None, raw=None):
        return self.call('api/' + path.lstrip('/'), body, method, timeout, raw)

    def health(self):
        return self.call('/health', method='GET', timeout=2.0)
