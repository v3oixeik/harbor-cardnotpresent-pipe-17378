"""Real HTTP service for the pipeline.

The service listens on a real TCP port through
ThreadingHTTPServer. GET /health reports live database and
cache health. POST /events runs the injected pipeline entry
and returns its summary. GET /summary runs the same entry
over an empty input. The pipeline entry is injected as a
callback, so the alternative implementation drives the same
HTTP behavior through the same path.
"""
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def health_payload(db_ok, cache_ok):
    return {"status": "ok" if (db_ok and cache_ok) else "degraded",
            "db_ok": bool(db_ok), "cache_ok": bool(cache_ok),
            "service": "cnp-pipeline"}


def make_handler(process_events, health_check):
    class PipelineHandler(BaseHTTPRequestHandler):
        def _send_json(self, status, payload):
            body = json.dumps(payload, sort_keys=True).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path == "/health":
                self._send_json(200, health_check())
            elif self.path == "/summary":
                self._send_json(200, process_events([]))
            else:
                self._send_json(404, {"error": "not_found"})

        def do_POST(self):
            if self.path != "/events":
                self._send_json(404, {"error": "not_found"})
                return
            length = int(self.headers.get("Content-Length", "0") or 0)
            raw = self.rfile.read(length) if length > 0 else b"[]"
            try:
                rows = json.loads(raw.decode())
            except Exception:
                self._send_json(400, {"error": "bad_json"})
                return
            if not isinstance(rows, list):
                self._send_json(400, {"error": "bad_input"})
                return
            self._send_json(200, process_events(rows))

        def log_message(self, *args):
            pass

    return PipelineHandler


def create_server(host, port, handler):
    return ThreadingHTTPServer((host, port), handler)


def main():
    from .cache_store import cache_health
    from .config import PipelineConfig
    from .db_store import health_check_db
    from .service import run_summary
    host = os.environ.get("API_HOST", "0.0.0.0")
    port = int(os.environ.get("API_PORT", "8080"))

    def health_check():
        return health_payload(health_check_db(), cache_health())

    def process_events(rows):
        return run_summary(rows, [], PipelineConfig())

    handler = make_handler(process_events, health_check)
    server = create_server(host, port, handler)
    print("cnp-pipeline listening on %s:%d" % (host, port), flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
