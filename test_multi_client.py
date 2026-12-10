"""
test_multi_client.py - Automatic test of the 3-server cluster with many clients.

Run:   python test_multi_client.py
It starts its own 3 servers (test ports, temp data folder), checks every
feature, kills a server, restarts it, and checks recovery.
"""
import base64
import json
import os
import queue
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time

import Pyro5.api

from protocol import send_json, read_json

NODES = {"S1": {"host": "127.0.0.1", "chat_port": 5101, "rmi_port": 6101},
         "S2": {"host": "127.0.0.1", "chat_port": 5102, "rmi_port": 6102},
         "S3": {"host": "127.0.0.1", "chat_port": 5103, "rmi_port": 6103}}


class Bot:
    """A client without a window, used for testing."""

    def __init__(self, name, node=None, port=None, auto_ack=True):
        self.name = name
        self.auto_ack = auto_ack
        port = port or NODES[node]["chat_port"]
        self.sock = socket.create_connection(("127.0.0.1", port))
        self.lock = threading.Lock()
        self.inbox = queue.Queue()
        threading.Thread(target=self._listen, daemon=True).start()

    @classmethod
    def balanced(cls, name):
        """Ask S1's load balancer where to go, then connect there."""
        b = cls(name, "S1")
        b.send(type="hello")
        a = b.expect(lambda m: m["type"] == "assign")
        if a["node"] == "S1":
            b.node = "S1"
            return b
        b.close()
        nb = cls(name, a["node"])
        nb.node = a["node"]
        return nb

    def _listen(self):
        reader = self.sock.makefile("r", encoding="utf-8")
        try:
            while True:
                msg = read_json(reader)
                if msg is None:
                    break
                if (self.auto_ack and msg["type"] in ("pm", "group_msg", "file")
                        and msg["from"] != self.name):
                    self.send(type="ack", ids=[msg["id"]])
                self.inbox.put(msg)
        except (OSError, ValueError):
            pass

    def send(self, **obj):
        send_json(self.sock, self.lock, obj)

    def expect(self, check, timeout=6):
        end = time.time() + timeout
        while time.time() < end:
            try:
                msg = self.inbox.get(timeout=max(0.01, end - time.time()))
            except queue.Empty:
                break
            if check(msg):
                return msg
        raise AssertionError(f"{self.name}: expected message did not arrive")

    def register(self):
        self.send(type="register", username=self.name, password="pass")
        self.expect(lambda m: m["type"] == "ok")

    def login(self):
        self.send(type="login", username=self.name, password="pass")
        return self.expect(lambda m: m["type"] == "login_ok")

    def close(self):
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.sock.close()


def ok(text):
    print(f"  PASS  {text}", flush=True)


def status(node):
    p = Pyro5.api.Proxy(f"PYRO:chatnode@127.0.0.1:{NODES[node]['rmi_port']}")
    p._pyroTimeout = 3
    with p:
        return p.get_status(10**9)


def wait_until(check, timeout=10, what="condition"):
    end = time.time() + timeout
    while time.time() < end:
        try:
            if check():
                return
        except Exception:
            pass
        time.sleep(0.2)
    raise AssertionError(f"timeout waiting for: {what}")


def main():
    tmp = tempfile.mkdtemp(prefix="chat_cluster_test_")
    cluster_file = os.path.join(tmp, "cluster.json")
    with open(cluster_file, "w") as f:
        json.dump({"nodes": NODES, "monitor_port": 8199}, f)
    procs = {}

    def start(node):
        procs[node] = subprocess.Popen(
            [sys.executable, "server.py", node, "--cluster", cluster_file,
             "--data", os.path.join(tmp, "data")],
            stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)

    try:
        for n in NODES:
            start(n)
        wait_until(lambda: all(all(p["status"] == "ALIVE" for p in status(n)["peers"].values())
                               for n in NODES), 15, "all servers see each other")
        ok("3 servers running, heartbeats OK (RMI)")

        # ---------- load balancing ----------
        ali = Bot.balanced("ali")
        sara = Bot.balanced("sara")
        ahmed = Bot.balanced("ahmed")
        nodes_used = [ali.node, sara.node, ahmed.node]
        assert sorted(nodes_used) == ["S1", "S2", "S3"], nodes_used
        ok(f"load balancer spread 3 users over 3 servers: "
           f"ali->{ali.node}, sara->{sara.node}, ahmed->{ahmed.node}")

        ali.register()          # registered on ali's server only...
        sara.register()
        ahmed.register()
        for b in (ali, sara, ahmed):
            b.login()           # ...but users are replicated, so login works anywhere
        ok("register on one server, users replicated to all")

        sara_users = sara.expect(lambda m: m["type"] == "users" and
                                 sum(u["online"] for u in m["users"]) == 3)
        where = {u["name"]: u["node"] for u in sara_users["users"]}
        assert where == {"ali": ali.node, "sara": sara.node, "ahmed": ahmed.node}, where
        ok(f"routing table on every server: {where}")

        # ---------- routing across servers + ticks ----------
        ali.send(type="pm", to="sara", text="hello across servers")
        m = sara.expect(lambda m: m["type"] == "pm")
        assert m["text"] == "hello across servers" and m["origin"] == ali.node
        ok(f"private message routed {ali.node} -> {sara.node}")
        echo = ali.expect(lambda m: m["type"] == "pm" and m["id"] == m["id"])
        if echo["status"] != "delivered":
            ali.expect(lambda x: x["type"] == "status" and x["id"] == echo["id"]
                       and x["status"] == "delivered")
        sara.send(type="read", ids=[echo["id"]])
        ali.expect(lambda x: x["type"] == "status" and x["id"] == echo["id"]
                   and x["status"] == "read")
        ok("ticks work across servers: sent -> delivered -> read (blue)")

        # ---------- group across 3 servers ----------
        ali.send(type="create_group", group="pdc")
        sara.expect(lambda m: m["type"] == "groups" and any(g["name"] == "pdc" for g in m["groups"]))
        sara.send(type="join_group", group="pdc")
        ahmed.expect(lambda m: m["type"] == "groups" and any(g["name"] == "pdc" for g in m["groups"]))
        ahmed.send(type="join_group", group="pdc")
        ali.expect(lambda m: m["type"] == "groups" and
                   any(g["name"] == "pdc" and g["members"] == 3 for g in m["groups"]))
        ali.send(type="group_msg", group="pdc", text="hi group")
        for b in (sara, ahmed):
            b.expect(lambda m: m["type"] == "group_msg" and m["text"] == "hi group")
        ok("group broadcast reaches members on all 3 servers")

        payload = os.urandom(40_000)
        ahmed.send(type="file", to="ali", filename="notes.bin",
                   data=base64.b64encode(payload).decode())
        f = ali.expect(lambda m: m["type"] == "file")
        assert base64.b64decode(f["data"]) == payload
        ok(f"file shared {ahmed.node} -> {ali.node} (bytes identical)")

        # ---------- typing indicators (publish-subscribe across servers) ----------
        ali.send(type="typing", to="sara")
        t = sara.expect(lambda m: m["type"] == "typing")
        assert t["from"] == "ali" and "subscribers" not in t
        ok(f"typing indicator: ali ({ali.node}) is typing -> shown to sara ({sara.node})")
        ali.send(type="typing", group="pdc")
        for b in (sara, ahmed):
            b.expect(lambda m: m["type"] == "typing" and m.get("group") == "pdc")
        ok("group typing indicator reaches members on the other servers")

        # ---------- logout ----------
        sara.send(type="logout")
        sara.expect(lambda m: m["type"] == "logged_out")
        ali.expect(lambda m: m["type"] == "users" and
                   any(u["name"] == "sara" and not u["online"] and u["last_seen"]
                       for u in m["users"]))
        wait_until(lambda: all("sara" not in status(n)["routing"] for n in NODES), 5,
                   "sara removed from all routing tables")
        ali.send(type="pm", to="sara", text="after logout")
        ali.expect(lambda m: m["type"] == "info")          # "sara is offline, saved"
        sara.login()                                       # same app, log in again
        sara.expect(lambda m: m["type"] == "pm" and m["text"] == "after logout" and m.get("offline"))
        ok("logout: sara shown OFFLINE on all servers, message stored, delivered on next login")

        # ---------- replication ----------
        wait_until(lambda: len({status(n)["messages"] for n in NODES}) == 1, 5,
                   "same message count everywhere")
        counts = {n: status(n)["messages"] for n in NODES}
        ok(f"every server holds the same messages (replication): {counts}")

        # ---------- offline + login on ANOTHER server ----------
        ahmed_node = ahmed.node
        ahmed.close()
        ali.expect(lambda m: m["type"] == "users" and
                   any(u["name"] == "ahmed" and not u["online"] for u in m["users"]))
        ali.send(type="pm", to="ahmed", text="are you there?")
        ali.expect(lambda m: m["type"] == "info")
        other = next(n for n in NODES if n != ahmed_node)
        ahmed = Bot("ahmed", other)
        ahmed.login()
        a = ahmed.expect(lambda m: m["type"] == "pm" and m.get("offline"))
        assert a["text"] == "are you there?"
        ahmed.node = other
        ok(f"store-and-forward: sent while offline, delivered when ahmed logged in on {other}")

        # ---------- FAILURE: kill sara's server ----------
        dead = sara.node
        survivors = [n for n in NODES if n != dead]
        t0 = time.time()
        procs[dead].kill()
        procs[dead].wait()
        wait_until(lambda: all(status(n)["peers"][dead]["status"] == "DEAD" for n in survivors),
                   10, f"{dead} marked DEAD")
        ok(f"killed {dead}: other servers marked it DEAD after "
           f"{time.time() - t0:.1f}s (3 missed heartbeats)")

        ali.send(type="group_msg", group="pdc", text="sent while sara's server is down")
        # sara's app reconnects to a live server (what the real client does automatically)
        sara.close()
        sara = Bot("sara", survivors[0])
        sara.login()
        sara.expect(lambda m: m["type"] == "group_msg" and
                    m["text"] == "sent while sara's server is down")
        ok(f"sara reconnected to {survivors[0]} and got the message sent during the failure")

        sara.send(type="history", kind="user", target="ali")
        h = sara.expect(lambda m: m["type"] == "history")
        assert any(i.get("text") == "hello across servers" for i in h["items"])
        ok(f"old history still available from replica {survivors[0]}")

        # ---------- RECOVERY: restart the dead server ----------
        for k in range(3):
            ali.send(type="group_msg", group="pdc", text=f"missed {k}")
        start(dead)
        wait_until(lambda: status(dead)["messages"] == status(survivors[0])["messages"], 15,
                   f"{dead} caught up")
        wait_until(lambda: all(status(n)["peers"][dead]["status"] == "ALIVE" for n in survivors),
                   10, f"{dead} ALIVE again")
        ok(f"{dead} restarted and pulled all missed messages "
           f"({status(dead)['messages']} = {status(survivors[0])['messages']})")
        late = Bot("late", dead)
        late.register()
        late.login()
        sara.expect(lambda m: m["type"] == "users" and
                    any(u["name"] == "late" and u["online"] for u in m["users"]))
        ok(f"restarted {dead} is part of the cluster again (new user there is seen everywhere)")
        for b in (ali, sara, ahmed, late):
            b.close()

        # ---------- concurrency ----------
        n_clients, n_msgs = 9, 20
        print(f"\nConcurrency test: {n_clients} clients on 3 servers each send {n_msgs} "
              f"group messages AT THE SAME TIME", flush=True)
        bots = [Bot(f"user{i}", f"S{i % 3 + 1}") for i in range(n_clients)]
        for b in bots:
            b.register()
            b.login()
        bots[0].send(type="create_group", group="load")
        for b in bots[1:]:
            b.expect(lambda m: m["type"] == "groups" and any(g["name"] == "load" for g in m["groups"]))
            b.send(type="join_group", group="load")
        for b in bots:
            b.expect(lambda m: m["type"] == "groups" and
                     any(g["name"] == "load" and g["members"] == n_clients for g in m["groups"]),
                     timeout=15)
        barrier = threading.Barrier(n_clients)

        def spam(bot):
            barrier.wait()          # all clients start together
            for k in range(n_msgs):
                bot.send(type="group_msg", group="load", text=f"{bot.name}-{k}")

        t0 = time.time()
        for b in bots:
            threading.Thread(target=spam, args=(b,)).start()
        expected = n_clients * n_msgs
        for b in bots:
            seen = set()
            while len(seen) < expected:
                m = b.expect(lambda m: m["type"] == "group_msg" and m["from"] != "SYSTEM",
                             timeout=30)
                seen.add(m["id"])
        ok(f"every client got all {expected} messages from 3 servers, none lost "
           f"({time.time() - t0:.2f}s)")
        print("\nALL TESTS PASSED")
    finally:
        for p in procs.values():
            if p.poll() is None:
                p.terminate()
                p.wait()
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
