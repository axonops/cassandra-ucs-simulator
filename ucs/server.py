"""A dependency-free HTTP server for the viewer.

Standard library only, matching the rest of the project: one self-contained
page plus a small JSON API.  No build step, no package manager, no CDN.
"""

import gzip
import json
import os
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

VIEWER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "viewer.html")


def materialise(doc, tick):
    """Replay the event log up to `tick` and return the live SSTable ids."""
    live = set()
    groups = {}
    for f in doc["frames"]:
        if f["t"] > tick:
            break
        live.difference_update(f.get("del", ()))
        live.update(f.get("add", ()))
        for sid, g in f.get("mv", ()):
            groups[sid] = g
    return sorted(live), groups


class Handler(BaseHTTPRequestHandler):
    doc = None
    quiet = True

    def log_message(self, fmt, *args):
        if not self.quiet:
            BaseHTTPRequestHandler.log_message(self, fmt, *args)

    def _send(self, body, content_type, status=200):
        gz = "gzip" in (self.headers.get("Accept-Encoding") or "") and len(body) > 1400
        if gz:
            body = gzip.compress(body, 6)
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        if gz:
            self.send_header("Content-Encoding", "gzip")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _json(self, obj, status=200):
        self._send(json.dumps(obj, separators=(",", ":")).encode("utf-8"),
                   "application/json; charset=utf-8", status)

    def do_GET(self):
        path = self.path.split("?", 1)[0].rstrip("/") or "/"
        if path == "/":
            try:
                with open(VIEWER, "rb") as f:
                    self._send(f.read(), "text/html; charset=utf-8")
            except OSError as e:
                self._send(("viewer.html is missing: %s" % e).encode(), "text/plain", 500)
        elif path == "/favicon.ico":
            # A telescope, inline, so the console stays clean without an asset.
            svg = ('<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 16 16">'
                   '<text y="13" font-size="13">&#128301;</text></svg>')
            self._send(svg.encode("utf-8"), "image/svg+xml")
        elif path == "/api/run":
            self._json(self.doc)
        elif path == "/api/meta":
            self._json(self.doc["meta"])
        elif path.startswith("/api/frame/"):
            try:
                tick = int(path.rsplit("/", 1)[1])
            except ValueError:
                self._json({"error": "frame must be an integer tick"}, 400)
                return
            live, groups = materialise(self.doc, tick)
            self._json({"t": tick, "live": live, "groups": groups})
        else:
            self._json({"error": "no such endpoint: %s" % path}, 404)


def serve(doc, port=8765, host="127.0.0.1", open_browser=True, quiet=True):
    """Serve a recording until interrupted.  Returns nothing; blocks."""
    handler = type("BoundHandler", (Handler,), {"doc": doc, "quiet": quiet})
    httpd = ThreadingHTTPServer((host, port), handler)
    url = "http://%s:%d/" % (host, httpd.server_address[1])
    frames = len(doc["frames"])
    print("UCS scope serving %s" % url)
    print("  %s: %d sstables, %d frame%s, %d compaction group%s"
          % (doc["meta"]["title"], len(doc["sst"]), frames, "" if frames == 1 else "s",
             len(doc["meta"]["groups"]), "" if len(doc["meta"]["groups"]) == 1 else "s"))
    print("  Ctrl-C to stop")
    if open_browser:
        try:
            webbrowser.open(url)
        except Exception:
            pass
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nstopped")
    finally:
        httpd.server_close()
