"""Prepare verified TLS connections alongside an order's independent preflight reads."""
from concurrent.futures import ThreadPoolExecutor
import http.client
import ssl
import threading
import time


class PreparedHTTPS:
    """Each connected socket carries a single HTTP exchange. Priming sends no HTTP data."""

    def __init__(self, timeout, context=None):
        self.timeout = timeout
        self.context = context or ssl.create_default_context()
        self.lock = threading.Lock()
        self.pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="broker-tls")
        self.pending = {}
        self.closed = False

    def _new(self, host, timeout):
        return http.client.HTTPSConnection(host, timeout=timeout, context=self.context)

    def _connect(self, host):
        connection = self._new(host, self.timeout)
        try:
            connection.connect()
            return time.monotonic(), connection
        except BaseException:
            connection.close()
            raise

    def _discard_expired(self, slots):
        for future in tuple(slots):
            if not future.done():
                continue
            if future.cancelled() or future.exception() is not None:
                slots.remove(future)
            elif time.monotonic() - future.result()[0] > 3:
                slots.remove(future)
                future.result()[1].close()

    def prime(self, host, count=1):
        with self.lock:
            if self.closed:
                return
            slots = self.pending.setdefault(host, [])
            self._discard_expired(slots)
            for _ in range(min(2, count) - len(slots)):
                slots.append(self.pool.submit(self._connect, host))

    def take(self, host, timeout):
        with self.lock:
            slots = self.pending.get(host, [])
            self._discard_expired(slots)
            for future in slots:
                if future.done():
                    slots.remove(future)
                    connection = future.result()[1]
                    connection.timeout = timeout
                    connection.sock.settimeout(timeout)
                    return connection
        return self._new(host, timeout)

    def close(self):
        with self.lock:
            self.closed = True
            pending = self.pending
            self.pending = {}
        self.pool.shutdown(wait=True, cancel_futures=True)
        for slots in pending.values():
            for future in slots:
                if not future.cancelled() and future.exception() is None:
                    future.result()[1].close()

def prepared_opener(connections):
    from urllib.request import HTTPSHandler, ProxyHandler, build_opener
    from .legacy_holdings import NoRedirect

    class DirectHTTPS(HTTPSHandler):
        def https_open(self, request):
            return self.do_open(connections.take, request)

    return build_opener(ProxyHandler({}), NoRedirect(), DirectHTTPS())


class ReadOnlyHTTPS:
    """Reuse fully drained HTTPS connections only for the broker's named read operations."""

    def __init__(self, host, routes, context, maximum):
        self.host = host
        self.routes = frozenset(routes)
        self.context = context
        self.maximum = maximum
        self.lock = threading.Lock()
        self.idle = []
        self.closed = False

    def open(self, request, *, timeout):
        from io import BytesIO
        from urllib.error import HTTPError
        from urllib.parse import urlsplit
        import select

        url = urlsplit(request.full_url)
        method = request.get_method()
        if url.scheme != "https" or url.netloc != self.host or (method, url.path) not in self.routes:
            raise ValueError("Request is outside the read-only broker routes")
        connection = None
        with self.lock:
            while self.idle and connection is None:
                stamp, candidate = self.idle.pop()
                if (time.monotonic() - stamp <= 10 and candidate.sock is not None
                        and not select.select([candidate.sock], [], [], 0)[0]):
                    connection = candidate
                else:
                    candidate.close()
        if connection is None:
            connection = http.client.HTTPSConnection(self.host, timeout=timeout, context=self.context)
        else:
            connection.sock.settimeout(timeout)
        keep = False
        try:
            path = url.path + ("?" + url.query if url.query else "")
            connection.request(method, path, body=request.data, headers=dict(request.header_items()))
            response = connection.getresponse()
            data = response.read(self.maximum + 1)
            if not 200 <= response.status < 300:
                raise HTTPError(url.path, response.status, "Broker read failed", response.headers, BytesIO(data))
            if len(data) <= self.maximum and response.isclosed() and not response.will_close:
                with self.lock:
                    if not self.closed and len(self.idle) < 6:
                        self.idle.append((time.monotonic(), connection))
                        keep = True
            return BytesIO(data)
        finally:
            if not keep:
                connection.close()

    def close(self):
        with self.lock:
            self.closed = True
            for _, connection in self.idle:
                connection.close()
            self.idle.clear()
