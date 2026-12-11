"""
client.py - Chat client. Opens the chat window in your web browser.

Run:   python client.py          (run it 3 times for 3 users)

HOW IT WORKS
  This Python program is the real client: it talks to a chat server with a
  TCP socket. The browser window is only the screen. It talks to this
  program on your own computer (localhost).

  THREADS
    * Network/listener thread - connects to a server, then waits for messages
      from it. If the server dies, it reconnects to another one by itself.
    * Sender thread  - sends our messages from a queue, so the window never
      freezes (e.g. while a file is being sent).
    * Web threads    - serve the window (one thread per browser request).

  LOAD BALANCING: on connect, the client asks a server "where should I go?"
  ("hello"), and the server answers with the least busy server.
  FAILOVER: if the server dies, the client connects to another live server
  and logs in again automatically. Missed messages arrive then.
"""
import argparse
import base64
import collections
import json
import os
import queue
import socket
import sys
import threading
import time
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from protocol import send_json, read_json, setup_console, load_cluster, MAX_FILE_BYTES


class ChatClient:
    def __init__(self, cluster):
        self.servers = [(n, cluster["nodes"][n]) for n in sorted(cluster["nodes"])]
        self.sock = None
        self.node = None
        self.me = None
        self.creds = None              # saved after login, used to log in again
        self.pending_creds = None
        self.send_lock = threading.Lock()
        self.connected = threading.Event()
        self.outbox = queue.Queue()
        self.files = {}                # message id -> saved file path
        # Events for the browser window (kept, so a page refresh can rebuild).
        self.ui_lock = threading.Lock()
        self.ui_log = collections.deque(maxlen=5000)
        self.ui_subs = set()

    # ---------- talking to the browser ----------
    def to_ui(self, event, keep=True):
        with self.ui_lock:
            if keep:                  # kept events are replayed after a page refresh
                self.ui_log.append(event)
            subs = list(self.ui_subs)
        for q in subs:
            q.put(event)

    def status(self, state, text):
        self.to_ui({"type": "conn", "state": state, "node": self.node, "text": text})

    # ---------- network ----------
    def start(self):
        threading.Thread(target=self.network_loop, name="listener", daemon=True).start()
        threading.Thread(target=self.sender_loop, name="sender", daemon=True).start()

    def connect_balanced(self):
        """Try the servers one by one. Ask the first live one where to go."""
        for sid, cfg in self.servers:
            try:
                sock = socket.create_connection((cfg["host"], cfg["chat_port"]), timeout=2)
                reader = sock.makefile("r", encoding="utf-8")
                send_json(sock, self.send_lock, {"type": "hello"})
                answer = read_json(reader)
            except (OSError, ValueError):
                continue
            if not answer or answer.get("type") != "assign":
                sock.close()
                continue
            if answer["node"] == sid:
                sock.settimeout(None)
                return sock, reader, sid, f"{sid} at {cfg['host']} (chosen by the load balancer)"
            sock.close()          # the load balancer sent us to a less busy server
            try:
                # use OUR address for that server (from cluster.json / --server)
                cfg2 = dict(self.servers).get(answer["node"], {"host": answer["host"], "chat_port": answer["port"]})
                sock = socket.create_connection((cfg2["host"], cfg2["chat_port"]), timeout=2)
                sock.settimeout(None)
                return (sock, sock.makefile("r", encoding="utf-8"), answer["node"],
                        f"{answer['node']} at {cfg2['host']} (load balancer: {sid} sent us there)")
            except OSError:
                continue
        return None

    def network_loop(self):
        lost_from = None
        while True:
            result = self.connect_balanced()
            if result is None:
                self.status("offline", "No server is reachable. Trying again...")
                time.sleep(1.5)
                continue
            self.sock, reader, self.node, how = result
            if self.creds:                                   # FAILOVER: log in again
                send_json(self.sock, self.send_lock, dict(self.creds, type="login"))
            self.connected.set()
            if lost_from and self.creds:
                self.status("reconnected", f"Server {lost_from} is down. "
                                           f"Moved to {self.node} automatically.")
            else:
                self.status("connected", f"Connected to {how}")
            try:
                while True:                                  # LISTENER
                    msg = read_json(reader)
                    if msg is None:
                        break
                    self.on_server_message(msg)
            except (OSError, ValueError):
                pass
            self.connected.clear()
            lost_from = self.node
            try:
                self.sock.close()
            except OSError:
                pass
            if self.creds:
                self.status("reconnecting", f"Lost connection to {lost_from}. Reconnecting...")
            time.sleep(0.5)

    def on_server_message(self, msg):
        kind = msg["type"]
        if kind == "login_ok":
            self.me = msg["username"]
            self.creds = self.pending_creds or self.creds
        elif kind == "error" and msg.get("kicked"):
            self.creds = None         # do not auto-login again (we were replaced)
        elif kind == "logged_out":
            self.me = None
            self.creds = None
            with self.ui_lock:
                self.ui_log.clear()   # a fresh login screen, no old chats
            self.to_ui(msg, keep=False)
            self.status("connected", f"Logged out. Still connected to {self.node}.")
            return
        elif kind in ("pm", "group_msg", "file"):
            if msg["from"] != self.me or msg.get("to") == self.me:
                # ACK: "I received it" -> sender sees ✓✓
                try:
                    send_json(self.sock, self.send_lock, {"type": "ack", "ids": [msg["id"]]})
                except OSError:
                    pass
            if kind == "file" and "data" in msg:
                msg = dict(msg)
                path = self.save_file(msg.pop("data"), msg["filename"])
                self.files[msg["id"]] = path
                msg["saved_to"] = path
        if kind == "file" and msg["id"] in self.files:
            msg["url"] = f"/file/{msg['id']}"
        if kind == "history":
            for item in msg["items"]:
                if item["type"] == "file" and item["id"] in self.files:
                    item["url"] = f"/file/{item['id']}"
                    item["saved_to"] = self.files[item["id"]]
        self.to_ui(msg, keep=kind != "typing")   # typing is live-only, never replayed

    def save_file(self, data, filename):
        folder = os.path.join("downloads", self.me or "unknown")
        os.makedirs(folder, exist_ok=True)
        base, ext = os.path.splitext(os.path.basename(filename))
        path = os.path.join(folder, base + ext)
        n = 1
        while os.path.exists(path):
            path = os.path.join(folder, f"{base}({n}){ext}")
            n += 1
        with open(path, "wb") as f:
            f.write(base64.b64decode(data))
        return path

    def sender_loop(self):
        while True:
            obj = self.outbox.get()
            while True:
                self.connected.wait()          # during failover, wait for the new server
                try:
                    send_json(self.sock, self.send_lock, obj)
                    break
                except OSError:
                    time.sleep(0.3)

    def send(self, obj):
        if obj.get("type") == "logout":
            self.creds = None         # no automatic login after a failover
        if obj.get("type") in ("login", "register"):
            self.pending_creds = {"username": obj.get("username", ""),
                                  "password": obj.get("password", "")}
        self.outbox.put(obj)

    # ---------- web window ----------
    def serve(self, port, open_browser):
        client = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                if self.path == "/":
                    self.reply(200, "text/html; charset=utf-8", PAGE.encode("utf-8"))
                elif self.path == "/events":
                    self.stream()
                elif self.path.startswith("/file/"):
                    try:
                        path = client.files[int(self.path[6:])]
                        with open(path, "rb") as f:
                            data = f.read()
                    except (ValueError, KeyError, OSError):
                        self.send_error(404)
                        return
                    self.send_response(200)
                    self.send_header("Content-Type", "application/octet-stream")
                    self.send_header("Content-Disposition",
                                     f'attachment; filename="{os.path.basename(path)}"')
                    self.send_header("Content-Length", str(len(data)))
                    self.end_headers()
                    self.wfile.write(data)
                else:
                    self.send_error(404)

            def do_POST(self):
                if self.path != "/send":
                    self.send_error(404)
                    return
                length = int(self.headers.get("Content-Length", 0))
                if length > MAX_FILE_BYTES * 2:
                    self.reply(413, "text/plain", b"too big")
                    return
                try:
                    obj = json.loads(self.rfile.read(length))
                except ValueError:
                    self.reply(400, "text/plain", b"bad json")
                    return
                client.send(obj)
                self.reply(204, "text/plain", b"")

            def reply(self, code, ctype, body):
                self.send_response(code)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                if body:
                    self.wfile.write(body)

            def stream(self):
                q = queue.Queue()
                with client.ui_lock:
                    client.ui_subs.add(q)
                    backlog = list(client.ui_log)
                try:
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Cache-Control", "no-cache")
                    self.end_headers()
                    for e in backlog:
                        self.push(e)
                    while True:
                        try:
                            self.push(q.get(timeout=15))
                        except queue.Empty:
                            self.wfile.write(b": keep-alive\n\n")
                            self.wfile.flush()
                except OSError:
                    pass
                finally:
                    with client.ui_lock:
                        client.ui_subs.discard(q)

            def push(self, event):
                self.wfile.write(f"data: {json.dumps(event)}\n\n".encode("utf-8"))
                self.wfile.flush()

        httpd = ThreadingHTTPServer(("127.0.0.1", port), Handler)
        httpd.daemon_threads = True
        url = f"http://127.0.0.1:{httpd.server_address[1]}"
        print(f"Chat window: {url}   (keep this program running)", flush=True)
        if open_browser:
            threading.Timer(0.5, webbrowser.open, args=(url,)).start()
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            pass


# The chat window (HTML/CSS/JS) is in its own file, next to this program.
with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "client_ui.html"),
          encoding="utf-8") as _f:
    PAGE = _f.read()


def main():
    setup_console()
    parser = argparse.ArgumentParser(description="Chat client (opens in your browser)")
    parser.add_argument("--cluster", default="cluster.json")
    parser.add_argument("--port", type=int, default=0, help="local port for the window (0 = any free)")
    parser.add_argument("--no-browser", action="store_true")
    parser.add_argument("--server", default=None,
                        help="IP of the laptop running the servers (when this is another laptop)")
    args = parser.parse_args()
    cluster = load_cluster(args.cluster, args.server)
    client = ChatClient(cluster)
    client.start()
    client.serve(args.port, not args.no_browser)


if __name__ == "__main__":
    main()
