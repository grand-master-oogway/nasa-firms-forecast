"""
The forecast map's web server: the static page, and the newest forecast read from the serving bucket.

Runs on Cloud Run behind IAP (only allowed Google accounts reach it) as the `map` service account, which may read
`latest/` of the serving bucket and nothing else. Standard library plus `google-cloud-storage`, so the image stays small.

Environment: `SERVING_BUCKET`, `PORT` (default 8080), `CACHE_SECONDS` (default 300). For a local preview set
`FORECAST_FILE` to a downloaded `forecast.json` instead of `SERVING_BUCKET`.
"""

import gzip
import logging
import os
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Final

from google.cloud import storage

LOG = logging.getLogger("map")
STATIC: Final = Path(__file__).parent / "static"
FORECAST_KEY: Final = "latest/forecast.json"
FILES: Final = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/app.js": ("app.js", "text/javascript; charset=utf-8"),
    "/style.css": ("style.css", "text/css; charset=utf-8"),
}


@dataclass(frozen=True, slots=True)
class Cached:
    """
    The gzipped forecast and when it was read.
    """

    body: bytes
    read_at: float


class Forecast:
    """
    The newest forecast, re-read at most every `ttl` seconds.
    """

    def __init__(self, read: Callable[[], bytes], ttl: float) -> None:
        """
        Keep the reader (bucket object or local file); nothing is read until the first request.
        """
        self._read = read
        self._ttl = ttl
        self._lock = threading.Lock()
        self._cached: Cached | None = None

    def gzipped(self) -> bytes:
        """
        Return the gzipped JSON document, reading it again once the cached copy is older than the TTL.
        """
        with self._lock:
            now = time.monotonic()
            if self._cached is None or now - self._cached.read_at > self._ttl:
                raw = self._read()
                self._cached = Cached(body=gzip.compress(raw, compresslevel=6), read_at=now)
            return self._cached.body


def handler(forecast: Forecast) -> type[BaseHTTPRequestHandler]:
    """
    Build the request handler class bound to `forecast`.
    """

    class Handler(BaseHTTPRequestHandler):
        """
        GET only: the page, its assets, `/api/forecast` and `/healthz`.
        """

        server_version = "firms-ua-map"

        def do_GET(self) -> None:
            """
            Serve one GET request.
            """
            path = self.path.split("?", 1)[0]
            if path == "/healthz":
                self._send(HTTPStatus.OK, b"ok", "text/plain")
            elif path == "/api/forecast":
                self._forecast()
            elif path in FILES:
                name, content_type = FILES[path]
                self._send(HTTPStatus.OK, (STATIC / name).read_bytes(), content_type, cache="no-cache")
            else:
                self._send(HTTPStatus.NOT_FOUND, b"not found", "text/plain")

        def _forecast(self) -> None:
            try:
                body = forecast.gzipped()
            except Exception:
                LOG.exception("reading %s failed", FORECAST_KEY)
                self._send(HTTPStatus.SERVICE_UNAVAILABLE, b"forecast not available", "text/plain")
                return
            if "gzip" in self.headers.get("Accept-Encoding", ""):
                self._send(HTTPStatus.OK, body, "application/json", encoding="gzip", cache="private, max-age=300")
            else:
                self._send(HTTPStatus.OK, gzip.decompress(body), "application/json", cache="private, max-age=300")

        def _send(self, status: HTTPStatus, body: bytes, content_type: str, *, encoding: str = "", cache: str = "no-store") -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", cache)
            self.send_header("X-Content-Type-Options", "nosniff")
            if encoding:
                self.send_header("Content-Encoding", encoding)
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002  (the base class names it so)
            """
            Log requests through `logging` (Cloud Run collects stderr); no user identity is logged.
            """
            LOG.info("%s %s", self.address_string(), format % args)

    return Handler


def main() -> None:
    """
    Serve until the container is stopped.
    """
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    if local := os.environ.get("FORECAST_FILE"):
        read = Path(local).read_bytes
    else:
        blob = storage.Client().bucket(os.environ["SERVING_BUCKET"]).blob(FORECAST_KEY)
        read = blob.download_as_bytes
    forecast = Forecast(read, ttl=float(os.environ.get("CACHE_SECONDS", "300")))
    port = int(os.environ.get("PORT", "8080"))
    LOG.info("listening on %s", port)
    ThreadingHTTPServer(("", port), handler(forecast)).serve_forever()


if __name__ == "__main__":
    main()
