#!/usr/bin/env python3
"""Tiny web server: serves console/ and a JSON API from out/.  No login.

    python server.py            # then open http://localhost:8000
"""
import json, os, sys
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

HANDOVER_REF = "NOC-4087"
ROOT = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(ROOT, "out")
API = {"summary", "incidents", "sleeping", "traffic", "heatmap"}


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *a, **kw):
        super().__init__(*a, directory=os.path.join(ROOT, "console"), **kw)

    def send_json(self, doc, code=200):
        doc = {"handover_ref": HANDOVER_REF, **doc}      # every JSON doc carries it
        body = json.dumps(doc).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = self.path.split("?")[0]
        if path.startswith("/api/"):
            name = path[5:].strip("/")
            if name == "health":
                return self.send_json({"status": "ok"})
            if name not in API:
                return self.send_json({"error": "unknown endpoint", "available": sorted(API)}, 404)
            fp = os.path.join(OUT, name + ".json")
            if not os.path.exists(fp):
                return self.send_json({"error": "run pipeline.py first"}, 503)
            with open(fp) as fh:
                return self.send_json(json.load(fh))
        return super().do_GET()

    def log_message(self, *a):
        pass


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8000
    print(f"Console on http://localhost:{port}")
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
