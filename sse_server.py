#!/usr/bin/env python3
"""
Matrix Pulse - SSE server (Pass 3: prove the contract over the network hop).

Runs the pipeline internally:
    journalctl -u <unit> -f  ->  collector_v2.py  ->  aggregator.py
reads the aggregator's four-card JSONL on a background thread, and pushes each
card to connected browsers as Server-Sent Events.

SECURITY POSTURE (deliberate, do not loosen without review):
  - binds 127.0.0.1 ONLY (never 0.0.0.0). Reachable only from this host.
  - serves exactly two routes: GET / (index.html) and GET /events (SSE).
    Every other path -> 404. No arbitrary file serving, no path traversal.
  - spawns the pipeline with explicit argv lists, never shell=True.
  - bounded per-client queue: slow/dead clients drop oldest events past a cap,
    never buffer unbounded into memory.
  - read-only: only reads the journal + serves one static page.

stdlib only (http.server, subprocess, threading, queue).
"""
import argparse, json, os, queue, subprocess, sys, threading, time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
INDEX_PATH = os.path.join(HERE, "index.html")

# --- global fan-out: each connected SSE client gets its own bounded queue ---
_clients = set()
_clients_lock = threading.Lock()
_hello_snapshot = None
QUEUE_MAX = 1000  # per-client cap; past this we drop oldest (bounded memory)

def _snapshot_hello_line(line):
    try:
        card = json.loads(line)
    except Exception:
        return None
    if not isinstance(card, dict) or card.get("type") != "hello":
        return None
    snapshot = card.copy()
    snapshot.pop("seq", None)
    snapshot["snapshot"] = True
    return json.dumps(snapshot, separators=(",", ":"))

def register_client(q):
    with _clients_lock:
        _clients.add(q)
        if _hello_snapshot is not None:
            q.put_nowait(_hello_snapshot)

def broadcast(line):
    global _hello_snapshot
    snapshot = _snapshot_hello_line(line)
    with _clients_lock:
        if snapshot is not None:
            _hello_snapshot = snapshot
        dead = []
        for q in _clients:
            try:
                if q.qsize() >= QUEUE_MAX:
                    try: q.get_nowait()   # drop oldest
                    except queue.Empty: pass
                q.put_nowait(line)
            except Exception:
                dead.append(q)
        for q in dead:
            _clients.discard(q)

def pipeline_reader(unit, window_ms):
    """Spawn journalctl|collector|aggregator with explicit argv, fan out stdout."""
    jc = ["journalctl", "-u", unit, "-f", "--no-pager"]
    col = [sys.executable, os.path.join(HERE, "collector_v2.py")]
    agg = [sys.executable, os.path.join(HERE, "aggregator.py"), "--window-ms", str(window_ms)]
    p1 = subprocess.Popen(jc, stdout=subprocess.PIPE)
    p2 = subprocess.Popen(col, stdin=p1.stdout, stdout=subprocess.PIPE)
    p3 = subprocess.Popen(agg, stdin=p2.stdout, stdout=subprocess.PIPE, text=True)
    p1.stdout.close(); p2.stdout.close()
    for line in p3.stdout:
        line = line.rstrip("\n")
        if line:
            broadcast(line)


_info_seq = [0]
def info_poller(port_node, interval):
    """Poll the node's /info every <interval>s and broadcast an 'info' card.
    Best-effort: a failed/timed-out poll emits available=False and never disturbs
    the log-driven stream. Info cards carry their own 'infoSeq' and are out-of-band:
    the browser does NOT include them in frame-stream gap detection."""
    url = "http://127.0.0.1:%d/info" % port_node
    FIELDS = ("appVersion", "network", "fullHeight", "headersHeight",
              "peersCount", "unconfirmedCount", "bestInputBlock",
              "stateType", "isMining", "difficulty")
    while True:
        card = {"type": "info", "infoSeq": _info_seq[0]}
        _info_seq[0] += 1
        try:
            with urllib.request.urlopen(url, timeout=3) as r:
                d = json.loads(r.read().decode("utf-8", "replace"))
            card["available"] = True
            for k in FIELDS:
                card[k] = d.get(k)
            card["nodeName"] = d.get("name")
            params = d.get("parameters") or {}
            card["subblocksPerBlock"] = params.get("subblocksPerBlock")
        except Exception as e:
            card["available"] = False
            card["error"] = str(e)[:80]
        broadcast(json.dumps(card, separators=(",", ":")))
        time.sleep(interval)

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass  # quiet

    def _send_headers(self, code, ctype, extra=None):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        if extra:
            for k, v in extra.items():
                self.send_header(k, v)
        self.end_headers()

    def do_GET(self):
        # exactly two routes; everything else 404. no path-derived file reads.
        path = self.path.split("?", 1)[0]
        if path == "/":
            try:
                with open(INDEX_PATH, "rb") as f:
                    body = f.read()
            except OSError:
                self._send_headers(500, "text/plain"); self.wfile.write(b"index missing"); return
            self._send_headers(200, "text/html; charset=utf-8")
            self.wfile.write(body)
        elif path == "/events":
            self._send_headers(200, "text/event-stream", {
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            })
            q = queue.Queue()
            register_client(q)
            try:
                while True:
                    line = q.get()  # blocks
                    self.wfile.write(("data: " + line + "\n\n").encode("utf-8"))
                    self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError):
                pass
            finally:
                with _clients_lock:
                    _clients.discard(q)
        else:
            self._send_headers(404, "text/plain")
            self.wfile.write(b"not found")

def main():
    ap = argparse.ArgumentParser(description="Matrix Pulse SSE server (Pass 3)")
    ap.add_argument("--unit", default="matrix-devnet")
    ap.add_argument("--port", type=int, default=8347)
    ap.add_argument("--window-ms", type=int, default=100)
    ap.add_argument("--node-port", type=int, default=9052, help="node REST port for /info")
    ap.add_argument("--info-every", type=float, default=2.0, help="seconds between /info polls")
    args = ap.parse_args()

    t = threading.Thread(target=pipeline_reader, args=(args.unit, args.window_ms), daemon=True)
    t.start()
    ti = threading.Thread(target=info_poller, args=(args.node_port, args.info_every), daemon=True)
    ti.start()

    # SECURITY: bind loopback only.
    srv = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    print("Matrix Pulse SSE server on http://127.0.0.1:%d  (unit=%s, window=%dms)"
          % (args.port, args.unit, args.window_ms))
    print("Routes: GET /  GET /events   |  bound to 127.0.0.1 only  |  Ctrl-C to stop")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        print("\nstopped.")

if __name__ == "__main__":
    main()
