"""
monitor.py - Live Distributed Network Dashboard.

Run:   python monitor.py        then open  http://localhost:8080

This is a SEPARATE program. It watches every server over RMI (one polling
thread per server, every second) and shows everything in the browser:
servers and their health, users and which server they are on, groups,
message traffic, and replication status. Because it is separate, it keeps
working when a server crashes - and shows that server as DEAD.
"""
import argparse
import collections
import json
import os
import queue
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import Pyro5.api

from protocol import setup_console, load_cluster

MISSED_LIMIT = 3


class Monitor:
    def __init__(self, cluster):
        self.cluster = cluster
        self.lock = threading.Lock()
        self.nodes = {n: {"status": "UNKNOWN", "missed": 0, "data": None,
                          "last_seq": 0, "boot_id": None}
                      for n in sorted(cluster["nodes"])}
        self.subscribers = set()
        self.recent = collections.deque(maxlen=400)

    # ---------- polling (one thread per server) ----------
    def poll_loop(self, node):
        cfg = self.cluster["nodes"][node]
        proxy = None
        while True:
            t0 = time.time()
            with self.lock:
                since = self.nodes[node]["last_seq"]
            try:
                if proxy is None:
                    proxy = Pyro5.api.Proxy(f"PYRO:chatnode@{cfg['host']}:{cfg['rmi_port']}")
                    proxy._pyroTimeout = 0.9
                data = proxy.get_status(since)
                self.on_data(node, data)
            except Exception:
                if proxy is not None:
                    try:
                        proxy._pyroRelease()
                    except Exception:
                        pass
                proxy = None
                self.on_missed(node)
            time.sleep(max(0.0, 1.0 - (time.time() - t0)))

    def on_data(self, node, data):
        events = data.pop("events")
        with self.lock:
            st = self.nodes[node]
            restarted = st["boot_id"] not in (None, data["boot_id"])
            came_back = st["status"] == "DEAD"
            st.update(status="ALIVE", missed=0, data=data, boot_id=data["boot_id"])
            if restarted:
                st["last_seq"] = 0          # new process: read its log from the start next time
                events = []
            else:
                st["last_seq"] = data["last_seq"]
        if came_back or restarted:
            self.publish({"time": time.strftime("%Y-%m-%d %H:%M:%S"), "node": node,
                          "thread": "monitor", "kind": "recovery",
                          "text": f"{node} is responding again"})
        for e in events:
            self.publish(e)

    def on_missed(self, node):
        with self.lock:
            st = self.nodes[node]
            st["missed"] += 1
            was = st["status"]
            if st["missed"] >= MISSED_LIMIT:
                st["status"] = "DEAD"
            elif was == "ALIVE":
                st["status"] = "SUSPECT"
            now_status = st["status"]
        if was != "DEAD" and now_status == "DEAD":
            self.publish({"time": time.strftime("%Y-%m-%d %H:%M:%S"), "node": node,
                          "thread": "monitor", "kind": "dead",
                          "text": f"{node} is not responding ({MISSED_LIMIT} missed checks) -> DEAD"})

    def snapshot(self):
        with self.lock:
            return {n: {"status": s["status"], "missed": s["missed"], "data": s["data"]}
                    for n, s in self.nodes.items()}

    # ---------- live push to browsers ----------
    def publish(self, event):
        with self.lock:
            self.recent.append(event)
            subs = list(self.subscribers)
        for q in subs:
            try:
                q.put_nowait(event)
            except queue.Full:
                pass

    def start(self, port):
        for n in self.nodes:
            threading.Thread(target=self.poll_loop, args=(n,), name=f"poll-{n}",
                             daemon=True).start()
        mon = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                if self.path == "/":
                    body = PAGE.encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "text/html; charset=utf-8")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                elif self.path == "/events":
                    self.stream()
                else:
                    self.send_error(404)

            def push(self, name, data):
                self.wfile.write(f"event: {name}\ndata: {json.dumps(data)}\n\n".encode("utf-8"))
                self.wfile.flush()

            def stream(self):
                q = queue.Queue(maxsize=2000)
                with mon.lock:
                    mon.subscribers.add(q)
                    backlog = list(mon.recent)
                try:
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Cache-Control", "no-cache")
                    self.end_headers()
                    self.push("config", {"nodes": sorted(mon.cluster["nodes"])})
                    self.push("cluster", mon.snapshot())     # fill the page at once
                    for e in backlog:
                        self.push("log", e)
                    last = 0.0
                    while True:
                        try:
                            self.push("log", q.get(timeout=0.25))
                        except queue.Empty:
                            pass
                        if time.time() - last >= 1.0:
                            self.push("cluster", mon.snapshot())
                            last = time.time()
                except OSError:
                    pass
                finally:
                    with mon.lock:
                        mon.subscribers.discard(q)

        ThreadingHTTPServer.allow_reuse_address = os.name != "nt"   # no shared port on Windows
        try:
            httpd = ThreadingHTTPServer(("0.0.0.0", port), Handler)
        except OSError:
            sys.exit(f"ERROR: port {port} is already in use. Is the monitor already running?")
        httpd.daemon_threads = True
        print(f"Network dashboard: http://localhost:{port}", flush=True)
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            pass


# The dashboard page (HTML/CSS/JS) is in its own file, next to this program.
with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "monitor_ui.html"),
          encoding="utf-8") as _f:
    PAGE = _f.read()


def main():
    setup_console()
    parser = argparse.ArgumentParser(description="Live network dashboard")
    parser.add_argument("--cluster", default="cluster.json")
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--server", default=None,
                        help="IP of the laptop running the servers (when this is another laptop)")
    args = parser.parse_args()
    cluster = load_cluster(args.cluster, args.server)
    Monitor(cluster).start(args.port or cluster.get("monitor_port", 8080))


if __name__ == "__main__":
    main()
