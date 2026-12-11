"""
server.py - One chat server (node) in a cluster of 3.

Run (each in its own terminal):
    python server.py S1
    python server.py S2
    python server.py S3
Server addresses are in cluster.json.

HOW THE SERVERS WORK TOGETHER
  * Clients talk to a server with TCP sockets (JSON lines, see protocol.py).
  * Servers talk to each other with RMI (Pyro5 remote objects): every server
    publishes one remote object (NodeService) and calls methods on the others,
    e.g.  peer.replicate_message(msg)  or  peer.heartbeat("S1", info).
  * REPLICATION (primary-backup): the server where a message is sent is its
    primary. It saves the message, then copies it to all live backups in
    parallel and waits for them. Every server holds the full chat history.
  * ROUTING: every server keeps a routing table  user -> server
    (e.g. ali -> S1, sara -> S3). A server delivers a message to its own
    connected users; the copy sent to other servers is delivered by them.
  * FAILURE DETECTION: every server sends a heartbeat (RMI call) to every
    other server each second. 3 missed heartbeats -> that server is DEAD.
  * FAULT RECOVERY: clients of a dead server reconnect to another one.
    A restarted server pulls all messages it missed from its peers
    (in parallel; a Barrier waits until every pull is done).
  * LOAD BALANCING: a new client is sent to the server with the fewest
    connections (loads are shared in the heartbeats).
  * MESSAGE IDs use a LAMPORT CLOCK: id = clock * 10 + server number.
    So ids are unique across servers and follow the order of events.

THREADS: main (accept), client pool, broadcast/replication pool,
         one heartbeat thread per peer, RMI daemon + its worker threads,
         saver thread, sync threads during recovery.

LOCK ORDER RULE (prevents deadlock):
    users -> groups -> online -> data -> peers -> stats -> events -> send_lock
  And: NO lock is ever held while making an RMI call. So two servers can
  never wait for each other (no DISTRIBUTED deadlock either).

TICKS:  ✓ saved on the servers   ✓✓ delivered (client ACK)   blue ✓✓ read
"""
import argparse
import base64
import collections
import hashlib
import json
import os
import re
import secrets
import socket
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, wait
from datetime import datetime

import Pyro5.api
import Pyro5.errors

from protocol import send_json, read_json, setup_console, listen_socket, MAX_FILE_BYTES

MAX_CLIENTS = 50
BROADCAST_WORKERS = 16
HEARTBEAT_INTERVAL = 1.0     # seconds
MISSED_LIMIT = 3             # missed heartbeats before a server is DEAD
RMI_TIMEOUT = 3.0
NAME_RULE = re.compile(r"^[A-Za-z0-9_]{2,20}$")
Pyro5.config.THREADPOOL_SIZE = 200   # RMI worker threads (one per open RMI connection)
Pyro5.config.SOCK_REUSE = False      # a second copy of a server must not share the port


def now():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def hash_password(password, salt):
    return hashlib.sha256((salt + password).encode("utf-8")).hexdigest()


def load_json(path, default):
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    return default


def save_json(path, data):
    tmp = path + ".tmp"       # write a temp file, then rename: never half-written
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=1)
    os.replace(tmp, path)


def load_cluster(path):
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def rmi_uri(cfg):
    return f"PYRO:chatnode@{cfg['host']}:{cfg['rmi_port']}"


class ClientConnection:
    """One connected client (one TCP socket)."""

    def __init__(self, sock, addr):
        self.sock = sock
        self.addr = addr
        self.username = None
        self.send_lock = threading.RLock()   # one writer at a time on this socket

    def send(self, obj):
        try:
            send_json(self.sock, self.send_lock, obj)
            return True
        except OSError:
            return False

    def kick(self, reason):
        self.send({"type": "error", "msg": reason, "kicked": True})
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


@Pyro5.api.expose
class NodeService:
    """THE REMOTE OBJECT (RMI). Other servers and the monitor call these
    methods over the network as if they were local method calls."""

    def __init__(self, node):
        self.node = node

    def heartbeat(self, from_id, info):
        return self.node.on_heartbeat(from_id, info)

    def replicate_message(self, msg, recipients):
        return self.node.on_replicated_message(msg, recipients)

    def replicate_receipt(self, ids, user, read):
        self.node.apply_receipts(ids, user, read, from_peer=True)
        return True

    def replicate_user(self, name, record):
        return self.node.on_replicated_user(name, record)

    def replicate_group_op(self, op, group, user):
        return self.node.apply_group_op(op, group, user, from_peer=True)

    def user_location(self, user, node_id, from_node, when=None):
        self.node.on_user_location(user, node_id, from_node, when)
        return True

    def relay_typing(self, event):
        return self.node.deliver_typing(event)

    def sync_dump(self, known_ids):
        return self.node.sync_dump(known_ids)

    def get_status(self, since_seq):
        return self.node.get_status(since_seq)


class ChatNode:
    def __init__(self, node_id, cluster, data_root):
        self.id = node_id
        self.cluster = cluster
        self.cfg = cluster["nodes"][node_id]
        names = sorted(cluster["nodes"])
        self.num = names.index(node_id) + 1          # used in Lamport message ids
        self.peer_ids = [p for p in names if p != node_id]
        self.boot_id = secrets.token_hex(4)          # changes on every restart
        self.started = time.time()

        data_dir = os.path.join(data_root, node_id)
        os.makedirs(data_dir, exist_ok=True)
        self.users_file = os.path.join(data_dir, "users.json")
        self.groups_file = os.path.join(data_dir, "groups.json")
        self.history_file = os.path.join(data_dir, "history.jsonl")
        self.receipts_file = os.path.join(data_dir, "receipts.json")

        # ---- locks ----
        self.users_lock = threading.Lock()
        self.groups_lock = threading.Lock()
        self.online_lock = threading.Lock()
        self.data_lock = threading.Lock()     # messages, receipts, pending, clock
        self.peers_lock = threading.Lock()
        self.stats_lock = threading.Lock()
        self.events_lock = threading.Lock()

        # ---- shared data ----
        self.users = load_json(self.users_file, {})
        self.groups = {g: set(m) for g, m in load_json(self.groups_file, {}).items()}
        self.online = {}          # user -> ClientConnection (users on THIS server)
        self.locations = {}       # ROUTING TABLE: user -> server id (whole cluster)
        self.last_seen = {}       # PRESENCE: user -> time they went offline
        self.messages = {}        # id -> message (this server's replica)
        self.receipts = {}        # id -> {"from", "to", "delivered", "read"}
        self.pending = collections.defaultdict(set)   # user -> ids not yet delivered
        self.clock = 0            # Lamport clock
        self.receipts_dirty = False
        self._load_messages()

        self.peers = {p: {"status": "UNKNOWN", "missed": 0, "info": {}, "boot_id": None}
                      for p in self.peer_ids}
        self.recent_assign = collections.defaultdict(list)   # load balancer memory
        self.stats = collections.Counter()
        self.events = collections.deque(maxlen=500)
        self.event_seq = 0

        self.slots = threading.BoundedSemaphore(MAX_CLIENTS)
        self.client_pool = ThreadPoolExecutor(MAX_CLIENTS, thread_name_prefix="client")
        self.broadcast_pool = ThreadPoolExecutor(BROADCAST_WORKERS, thread_name_prefix="broadcast")
        self._local = threading.local()   # each thread keeps its own RMI proxies

    def _load_messages(self):
        saved = load_json(self.receipts_file, {})
        if os.path.exists(self.history_file):
            with open(self.history_file, "r", encoding="utf-8") as f:
                for line in f:
                    if not line.strip():
                        continue
                    item = json.loads(line)
                    msg = item["msg"]
                    self.messages[msg["id"]] = msg
                    self.clock = max(self.clock, msg["id"] // 10)
                    if item["to"] is not None:
                        old = saved.get(str(msg["id"]), {})
                        self.receipts[msg["id"]] = {
                            "from": msg["from"], "to": set(item["to"]),
                            "delivered": set(old.get("delivered", [])),
                            "read": set(old.get("read", []))}
        for mid, r in self.receipts.items():
            for u in r["to"] - r["delivered"]:
                self.pending[u].add(mid)

    # ------------------------------------------------------------------
    # Logging (console + events for the monitor dashboard)
    # ------------------------------------------------------------------
    def log(self, text, kind="info"):
        thread = threading.current_thread().name
        stamp = now()
        print(f"[{stamp}] [{self.id}] [{thread}] {text}", flush=True)
        with self.events_lock:
            self.event_seq += 1
            self.events.append({"seq": self.event_seq, "time": stamp, "node": self.id,
                                "thread": thread, "kind": kind, "text": text})

    def count(self, name, n=1):
        with self.stats_lock:
            self.stats[name] += n

    # ------------------------------------------------------------------
    # RMI helpers
    # ------------------------------------------------------------------
    def rmi_call(self, pid, method, *args, timeout=RMI_TIMEOUT):
        """Call a method on another server's remote object.
        Each thread reuses its own open connection (proxy). If that connection
        is broken (e.g. the peer restarted), we open a new one and try once
        more. This is safe because every replicated update is idempotent
        (applying it twice changes nothing)."""
        cache = self._local.__dict__.setdefault("proxies", {})
        for attempt in (1, 2):
            reused = pid in cache
            if not reused:
                cache[pid] = Pyro5.api.Proxy(rmi_uri(self.cluster["nodes"][pid]))
            proxy = cache[pid]
            proxy._pyroTimeout = timeout
            try:
                return getattr(proxy, method)(*args)
            except Exception as e:
                cache.pop(pid, None)
                try:
                    proxy._pyroRelease()
                except Exception:
                    pass
                stale = (reused and isinstance(e, Pyro5.errors.CommunicationError)
                         and not isinstance(e, Pyro5.errors.TimeoutError))
                if attempt == 2 or not stale:
                    raise

    def peer_status(self, pid):
        with self.peers_lock:
            return self.peers[pid]["status"]

    def replicate(self, method, *args):
        """Call the same RMI method on ALL live peers IN PARALLEL, then wait
        for all of them. Returns the list of peers that succeeded."""
        targets = [p for p in self.peer_ids if self.peer_status(p) != "DEAD"]
        futures = {p: self.broadcast_pool.submit(self.rmi_call, p, method, *args)
                   for p in targets}
        wait(futures.values())
        ok = [p for p, f in futures.items() if f.exception() is None]
        if ok:
            self.count("replicated_out", len(ok))
        return ok

    # ------------------------------------------------------------------
    # Startup
    # ------------------------------------------------------------------
    def start(self):
        try:
            # 0.0.0.0 = listen on every network card, so other laptops can reach us too
            daemon = Pyro5.api.Daemon(host="0.0.0.0", port=self.cfg["rmi_port"])
        except OSError:
            sys.exit(f"ERROR: RMI port {self.cfg['rmi_port']} is already in use. "
                     f"Is server {self.id} already running?")
        daemon.register(NodeService(self), objectId="chatnode")
        threading.Thread(target=daemon.requestLoop, name="rmi-daemon", daemon=True).start()
        self.log(f"RMI object published at {rmi_uri(self.cfg)}", "rmi")

        # Recovery: before serving clients, pull what we missed while we were down.
        self.sync_from(self.peer_ids, startup=True)

        for pid in self.peer_ids:
            threading.Thread(target=self.heartbeat_loop, args=(pid,),
                             name=f"heartbeat-{pid}", daemon=True).start()
        threading.Thread(target=self.saver_loop, name="saver", daemon=True).start()
        self.accept_loop()

    def accept_loop(self):
        server_sock = listen_socket(self.cfg["chat_port"])
        server_sock.settimeout(1.0)   # so Ctrl+C works on Windows
        self.log(f"Chat server {self.id} ready on TCP port {self.cfg['chat_port']}", "conn")
        try:
            while True:
                try:
                    sock, addr = server_sock.accept()
                except socket.timeout:
                    continue
                sock.settimeout(None)
                conn = ClientConnection(sock, addr)
                if not self.slots.acquire(blocking=False):     # semaphore: free slot?
                    conn.send({"type": "error", "msg": "Server is full. Try later."})
                    sock.close()
                    continue
                self.client_pool.submit(self.handle_client, conn)
        except KeyboardInterrupt:
            self.log("Server stopping.")
        finally:
            server_sock.close()
            self.save_receipts()

    def saver_loop(self):
        while True:
            time.sleep(2)
            self.save_receipts()

    def save_receipts(self):
        with self.data_lock:
            if not self.receipts_dirty:
                return
            data = {str(k): {"delivered": sorted(r["delivered"]), "read": sorted(r["read"])}
                    for k, r in self.receipts.items()}
            self.receipts_dirty = False
        save_json(self.receipts_file, data)   # slow disk work outside the lock

    # ------------------------------------------------------------------
    # FAILURE DETECTION: heartbeats
    # ------------------------------------------------------------------
    def my_info(self):
        with self.online_lock:
            users = len(self.online)
        with self.data_lock:
            clock, count = self.clock, len(self.messages)
        return {"node": self.id, "boot_id": self.boot_id, "users": users,
                "connections": MAX_CLIENTS - self.slots._value,
                "clock": clock, "messages": count}

    def heartbeat_loop(self, pid):
        while True:
            t0 = time.time()
            try:
                info = self.rmi_call(pid, "heartbeat", self.id, self.my_info(), timeout=0.8)
                self.peer_alive(pid, info)
            except Exception:
                self.peer_missed(pid)
            time.sleep(max(0.0, HEARTBEAT_INTERVAL - (time.time() - t0)))

    def on_heartbeat(self, from_id, info):
        self.count("heartbeats_in")
        return self.my_info()

    def peer_alive(self, pid, info):
        with self.peers_lock:
            st = self.peers[pid]
            before, old_boot = st["status"], st["boot_id"]
            st.update(status="ALIVE", missed=0, info=info, boot_id=info["boot_id"],
                      info_time=time.time())
        restarted = old_boot is not None and old_boot != info["boot_id"]
        if before == "DEAD" or restarted:
            self.log(f"{pid} is ALIVE again -> syncing with it", "recovery")
            self.forget_users_on(pid)
            threading.Thread(target=self.sync_from, args=([pid],),
                             name=f"sync-{pid}", daemon=True).start()
        elif before == "UNKNOWN":
            self.log(f"Heartbeat OK: connected to {pid}", "health")

    def peer_missed(self, pid):
        with self.peers_lock:
            st = self.peers[pid]
            st["missed"] += 1
            missed, before = st["missed"], st["status"]
            if missed >= MISSED_LIMIT:
                st["status"] = "DEAD"
        if before == "ALIVE" and missed < MISSED_LIMIT:
            self.log(f"Missed heartbeat from {pid} ({missed}/{MISSED_LIMIT})", "warn")
        elif before != "DEAD" and missed >= MISSED_LIMIT:
            self.log(f"{pid} missed {MISSED_LIMIT} heartbeats -> marked DEAD", "dead")
            self.forget_users_on(pid)

    def forget_users_on(self, pid):
        """Users of a dead (or restarted) server are not online there any more."""
        with self.online_lock:
            gone = [u for u, n in self.locations.items() if n == pid]
            for u in gone:
                del self.locations[u]
                self.last_seen[u] = now()
        if gone:
            self.log(f"Routing table: removed {', '.join(gone)} (were on {pid})", "route")
            self.send_user_list()

    # ------------------------------------------------------------------
    # FAULT RECOVERY: pull missed data from peers
    # ------------------------------------------------------------------
    def sync_dump(self, known_ids):
        """RMI: give a peer everything it does not have yet."""
        known = set(known_ids)
        with self.users_lock:
            users = dict(self.users)
        with self.groups_lock:
            groups = {g: sorted(m) for g, m in self.groups.items()}
        with self.online_lock:
            locations = dict(self.locations)
        with self.data_lock:
            msgs = [{"msg": m, "to": sorted(self.receipts[i]["to"]) if i in self.receipts else None}
                    for i, m in self.messages.items() if i not in known]
            receipts = [[i, sorted(r["delivered"]), sorted(r["read"])]
                        for i, r in self.receipts.items()]
            count = len(self.messages)
        return {"users": users, "groups": groups, "locations": locations,
                "messages": msgs, "receipts": receipts, "message_count": count}

    def sync_from(self, pids, startup=False):
        """Pull from several peers AT THE SAME TIME (one thread each).
        A Barrier makes us wait until every pull has finished, then we merge."""
        with self.data_lock:
            known = list(self.messages)
            my_count = len(self.messages)
        results = {}
        barrier = threading.Barrier(len(pids) + 1)

        def fetch(pid):
            try:
                results[pid] = self.rmi_call(pid, "sync_dump", known, timeout=10)
            except Exception:
                pass   # that peer is not running
            finally:
                try:
                    barrier.wait(timeout=15)
                except threading.BrokenBarrierError:
                    pass

        for pid in pids:
            threading.Thread(target=fetch, args=(pid,), name=f"pull-{pid}", daemon=True).start()
        try:
            barrier.wait(timeout=15)    # BARRIER: wait for all pulls
        except threading.BrokenBarrierError:
            pass
        if not results:
            if startup:
                self.log("Startup sync: no other server is running yet", "recovery")
            return

        new_users, new_msgs = 0, []
        for pid, dump in results.items():
            with self.users_lock:
                for name, record in dump["users"].items():
                    if name not in self.users:
                        self.users[name] = record
                        new_users += 1
                save_json(self.users_file, self.users)
            for item in dump["messages"]:
                if self.store_message(item["msg"], item["to"]):
                    new_msgs.append(item)
            with self.data_lock:
                for mid, delivered, read in dump["receipts"]:
                    r = self.receipts.get(mid)
                    if r:
                        r["delivered"].update(delivered)
                        r["read"].update(read)
                        for u in delivered:
                            self.pending[u].discard(mid)
                        self.receipts_dirty = True
            with self.online_lock:
                for user, node in dump["locations"].items():
                    if node != self.id and user not in self.online:
                        self.locations[user] = node
        # Groups: a server that is STARTING copies them from the most up-to-date
        # peer. A server that stayed alive keeps its own (they are kept in sync
        # live by replicate_group_op), so it never overwrites newer changes.
        best = max(results.values(), key=lambda d: d["message_count"])
        if startup:
            with self.groups_lock:
                self.groups = {g: set(m) for g, m in best["groups"].items()}
                self._save_groups_locked()
        for item in sorted(new_msgs, key=lambda it: it["msg"]["id"]):
            self.deliver_local(item["msg"], item["to"])
        self.log(f"RECOVERY: pulled {len(new_msgs)} missed message(s) and {new_users} "
                 f"user(s) from {', '.join(sorted(results))} (parallel pull + barrier)",
                 "recovery")
        self.send_user_list()
        self.send_group_lists()

    # ------------------------------------------------------------------
    # Messages: store, replicate, route, deliver
    # ------------------------------------------------------------------
    def store_message(self, msg, recipients):
        """Save a message in THIS server's replica. False if we already have it."""
        with self.data_lock:
            if msg["id"] in self.messages:
                return False
            self.clock = max(self.clock, msg["id"] // 10)    # Lamport: receive rule
            self.messages[msg["id"]] = msg
            if recipients is not None:
                self.receipts[msg["id"]] = {"from": msg["from"], "to": set(recipients),
                                            "delivered": set(), "read": set()}
                for u in recipients:
                    self.pending[u].add(msg["id"])
                self.receipts_dirty = True
            with open(self.history_file, "a", encoding="utf-8") as f:
                f.write(json.dumps({"msg": msg, "to": recipients}) + "\n")
        return True

    def new_message(self, msg, recipients):
        """PRIMARY: a client sent a message to THIS server."""
        with self.data_lock:
            self.clock += 1                                   # Lamport: local event
            msg["id"] = self.clock * 10 + self.num
        msg["time"] = now()
        msg["origin"] = self.id
        rec = sorted(recipients) if recipients is not None else None
        self.store_message(msg, rec)
        self.deliver_local(msg, rec)
        backups = self.replicate("replicate_message", msg, rec)   # primary -> backups
        self.count("messages")
        return backups

    def on_replicated_message(self, msg, recipients):
        """BACKUP: another server sent us a copy. Save it and deliver it to
        any receiver connected to THIS server."""
        if self.store_message(msg, recipients):
            self.count("replicated_in")
            self.deliver_local(msg, recipients)
        return True

    def deliver_local(self, msg, recipients):
        """Send to the receivers that are connected to THIS server, in parallel."""
        if recipients is None:          # system line in a group -> all members
            with self.groups_lock:
                recipients = set(self.groups.get(msg.get("group"), ()))
        with self.online_lock:
            conns = [self.online[u] for u in recipients if u in self.online]
        if not conns:
            return 0
        futures = [self.broadcast_pool.submit(c.send, msg) for c in conns]
        wait(futures)
        return len(conns)

    def route_text(self, recipients):
        """Describe where the routing table says each receiver is (for the logs)."""
        with self.online_lock:
            parts = [f"{u}@{self.locations[u]}" if u in self.locations else f"{u}(offline)"
                     for u in sorted(recipients)]
        return ", ".join(parts) if parts else "nobody"

    @staticmethod
    def _status_locked(r):
        if r["to"] and r["read"] >= r["to"]:
            return "read"
        if r["to"] and r["delivered"] >= r["to"]:
            return "delivered"
        return "sent"

    def status_of(self, mid):
        with self.data_lock:
            r = self.receipts.get(mid)
            return self._status_locked(r) if r else None

    def apply_receipts(self, ids, user, read, from_peer=False):
        """ACK (delivered) or READ from a user. Tell the sender about new ticks."""
        applied, changes = [], []
        with self.data_lock:
            for mid in ids:
                r = self.receipts.get(mid)
                if r is None or user not in r["to"]:
                    continue
                if user in r["delivered"] and (not read or user in r["read"]):
                    continue    # nothing new
                before = self._status_locked(r)
                r["delivered"].add(user)
                self.pending[user].discard(mid)
                if read:
                    r["read"].add(user)
                self.receipts_dirty = True
                applied.append(mid)
                after = self._status_locked(r)
                if after != before:
                    changes.append((r["from"], mid, after))
        for sender, mid, status in changes:
            with self.online_lock:
                conn = self.online.get(sender)
            if conn:
                conn.send({"type": "status", "id": mid, "status": status})
            if not from_peer:
                self.log(f"Message #{mid} from {sender} -> {status.upper()}", "receipt")
        if applied and not from_peer:
            self.replicate("replicate_receipt", applied, user, read)

    # ------------------------------------------------------------------
    # Lists sent to this server's clients
    # ------------------------------------------------------------------
    def send_user_list(self):
        with self.users_lock:
            all_users = sorted(self.users)
        with self.online_lock:
            loc = dict(self.locations)
            seen = dict(self.last_seen)
            conns = list(self.online.values())
        msg = {"type": "users", "users": [{"name": u, "online": u in loc, "node": loc.get(u),
                                           "last_seen": seen.get(u)} for u in all_users]}
        for c in conns:
            c.send(msg)

    def group_list_for(self, username):
        with self.groups_lock:
            groups = [{"name": g, "members": len(m), "joined": username in m}
                      for g, m in sorted(self.groups.items())]
        return {"type": "groups", "groups": groups}

    def send_group_lists(self):
        with self.online_lock:
            items = list(self.online.items())
        for name, c in items:
            c.send(self.group_list_for(name))

    # ------------------------------------------------------------------
    # Replicated users, groups and routing table
    # ------------------------------------------------------------------
    def on_replicated_user(self, name, record):
        with self.users_lock:
            if name in self.users:
                return False
            self.users[name] = record
            save_json(self.users_file, self.users)
        self.send_user_list()
        return True

    def apply_group_op(self, op, group, user, from_peer=False):
        with self.groups_lock:
            if op == "create":
                if group in self.groups:
                    return False
                self.groups[group] = {user}
            elif op == "join":
                if group not in self.groups:
                    return False
                self.groups[group].add(user)
            elif op == "leave":
                if user not in self.groups.get(group, ()):
                    return False
                self.groups[group].discard(user)
            self._save_groups_locked()
        self.send_group_lists()
        if not from_peer:
            self.replicate("replicate_group_op", op, group, user)
        return True

    def _save_groups_locked(self):
        save_json(self.groups_file, {g: sorted(m) for g, m in self.groups.items()})

    def on_user_location(self, user, node_id, from_node, when=None):
        """ROUTING TABLE + PRESENCE update from another server."""
        old = None
        with self.online_lock:
            if node_id is None:
                if self.locations.get(user) == from_node:
                    del self.locations[user]
                    self.last_seen[user] = when or now()
            else:
                self.locations[user] = node_id
                if node_id != self.id and user in self.online:
                    old = self.online.pop(user)   # same user logged in elsewhere
        if old:
            old.kick("You logged in from another place.")
        self.send_user_list()

    # ------------------------------------------------------------------
    # Monitor
    # ------------------------------------------------------------------
    def get_status(self, since_seq):
        with self.groups_lock:
            groups = {g: sorted(m) for g, m in sorted(self.groups.items())}
        with self.online_lock:
            local_users = {u: c.addr[0] for u, c in sorted(self.online.items())}
            routing = dict(self.locations)
        with self.data_lock:
            message_count, clock = len(self.messages), self.clock
            waiting = {u: len(ids) for u, ids in self.pending.items() if ids}
        with self.peers_lock:
            peers = {p: {"status": s["status"], "missed": s["missed"]}
                     for p, s in self.peers.items()}
        with self.stats_lock:
            stats = dict(self.stats)
        with self.events_lock:
            events = [e for e in self.events if e["seq"] > since_seq]
            last_seq = self.event_seq
        kinds = collections.Counter(t.name.replace("-", "_").split("_")[0]
                                    for t in threading.enumerate())
        return {"node": self.id, "boot_id": self.boot_id,
                "uptime": int(time.time() - self.started),
                "chat": f"{self.cfg['host']}:{self.cfg['chat_port']}",
                "local_users": local_users, "routing": routing, "groups": groups,
                "messages": message_count, "clock": clock, "waiting": waiting,
                "peers": peers, "stats": stats,
                "connections": MAX_CLIENTS - self.slots._value,
                "threads": {"total": threading.active_count(), "by_kind": dict(kinds)},
                "events": events, "last_seq": last_seq}

    # ------------------------------------------------------------------
    # LOAD BALANCING
    # ------------------------------------------------------------------
    def choose_server(self):
        """Pick the live server with the fewest connections.
        Peer loads come from heartbeats (up to 1 s old), so we also count
        clients we just sent there, to spread a burst of new clients."""
        nowt = time.time()
        loads = [((MAX_CLIENTS - self.slots._value) - 1, self.num, self.id)]  # -1: the asker
        with self.peers_lock:
            for p in self.peer_ids:
                st = self.peers[p]
                if st["status"] == "ALIVE":
                    # Count only clients we sent there AFTER its last heartbeat:
                    # older ones are already inside "connections" (no double count).
                    seen = st.get("info_time", 0) - 0.3
                    self.recent_assign[p] = [t for t in self.recent_assign[p]
                                             if nowt - t < 3 and t > seen]
                    load = st["info"].get("connections", 0) + len(self.recent_assign[p])
                    loads.append((load, sorted(self.cluster["nodes"]).index(p) + 1, p))
            best = min(loads)
            if best[2] != self.id:
                self.recent_assign[best[2]].append(nowt)
        return best[2], loads

    # ------------------------------------------------------------------
    # Client connections
    # ------------------------------------------------------------------
    def handle_client(self, conn):
        try:
            reader = conn.sock.makefile("r", encoding="utf-8")
            while True:
                request = read_json(reader)
                if request is None:
                    break
                self.handle_request(conn, request)
        except (OSError, ValueError):
            pass
        finally:
            self.disconnect(conn)
            self.slots.release()

    def handle_request(self, conn, req):
        kind = req.get("type")
        if conn.username is None and kind not in ("hello", "register", "login"):
            conn.send({"type": "error", "msg": "Please log in first."})
            return
        handler = {
            "hello": self.on_hello, "register": self.on_register, "login": self.on_login,
            "pm": self.on_private_message, "group_msg": self.on_group_message,
            "create_group": self.on_create_group, "join_group": self.on_join_group,
            "leave_group": self.on_leave_group, "file": self.on_file,
            "history": self.on_history, "ack": self.on_ack, "read": self.on_read,
            "logout": self.on_logout, "typing": self.on_typing,
        }.get(kind)
        if handler is None:
            conn.send({"type": "error", "msg": f"Unknown request: {kind}"})
            return
        try:
            handler(conn, req)
        except (KeyError, TypeError, ValueError) as e:
            conn.send({"type": "error", "msg": f"Bad request: {e}"})

    def disconnect(self, conn):
        name = conn.username
        if name:
            was_here = False
            with self.online_lock:
                if self.online.get(name) is conn:
                    del self.online[name]
                    if self.locations.get(name) == self.id:
                        del self.locations[name]
                        self.last_seen[name] = when = now()
                        was_here = True
            if was_here:
                self.log(f"{name} disconnected from {self.id}", "logout")
                self.replicate("user_location", name, None, self.id, when)
                self.send_user_list()
        try:
            conn.sock.close()
        except OSError:
            pass

    def on_hello(self, conn, req):
        best, loads = self.choose_server()
        cfg = self.cluster["nodes"][best]
        conn.send({"type": "assign", "node": best, "host": cfg["host"],
                   "port": cfg["chat_port"], "server": self.id})
        if best != self.id:
            text = ", ".join(f"{n}={load}" for load, _, n in sorted(loads, key=lambda x: x[1]))
            self.log(f"Load balancer: new client sent to {best} (connections: {text})", "balance")

    def on_register(self, conn, req):
        name = req["username"].strip()
        password = req["password"]
        if not NAME_RULE.match(name):
            conn.send({"type": "error", "msg": "Username: 2-20 letters, digits or _"})
            return
        if len(password) < 3:
            conn.send({"type": "error", "msg": "Password must be at least 3 characters."})
            return
        salt = secrets.token_hex(8)
        record = {"salt": salt, "hash": hash_password(password, salt)}
        with self.users_lock:
            taken = name in self.users
            if not taken:
                self.users[name] = record
                save_json(self.users_file, self.users)
        if taken:
            conn.send({"type": "error", "msg": "That username is taken."})
            return
        backups = self.replicate("replicate_user", name, record)
        self.log(f"Registered {name} (copied to {', '.join(backups) or 'no other server'})",
                 "login")
        conn.send({"type": "ok", "msg": "Registered! Now press Login."})
        self.send_user_list()

    def on_login(self, conn, req):
        if conn.username:
            conn.send({"type": "error", "msg": "Already logged in."})
            return
        name = req["username"].strip()
        password = req["password"]
        with self.users_lock:
            info = self.users.get(name)
        if not info or hash_password(password, info["salt"]) != info["hash"]:
            conn.send({"type": "error", "msg": "Wrong username or password."})
            return
        with self.online_lock:
            old = self.online.get(name)
            self.online[name] = conn
            self.locations[name] = self.id
            conn.username = name
            with self.data_lock:
                pending = [self.messages[i] for i in sorted(self.pending.get(name, ()))]
            # Lock the socket before others can find it in 'online', so waiting
            # (offline) messages go out first and in order.
            conn.send_lock.acquire()
        try:
            conn.send({"type": "login_ok", "username": name, "node": self.id})
            for msg in pending:
                conn.send(dict(msg, offline=True))
        finally:
            conn.send_lock.release()
        if old and old is not conn:
            old.kick("You logged in from another place.")
        self.log(f"{name} logged in on {self.id} from {conn.addr[0]}", "login")
        if pending:
            self.log(f"Store-and-forward: {len(pending)} waiting message(s) sent to {name}",
                     "offline")
        self.replicate("user_location", name, self.id, self.id)   # update routing tables
        self.send_user_list()
        conn.send(self.group_list_for(name))

    def on_logout(self, conn, req):
        """User pressed Log out: mark them OFFLINE on every server.
        The connection stays open, so the same app can log in again."""
        name = conn.username
        when = now()
        with self.online_lock:
            if self.online.get(name) is conn:
                del self.online[name]
                if self.locations.get(name) == self.id:
                    del self.locations[name]
                    self.last_seen[name] = when
        conn.username = None
        conn.send({"type": "logged_out"})
        self.log(f"{name} logged out on {self.id} -> now OFFLINE", "logout")
        self.replicate("user_location", name, None, self.id, when)   # update all routing tables
        self.send_user_list()

    # ------------------------------------------------------------------
    # TYPING INDICATORS (publish-subscribe)
    # ------------------------------------------------------------------
    def on_typing(self, conn, req):
        """PUBLISH: a user is typing. The subscribers are the people in that
        chat. Using the routing table, the event goes ONLY to the servers where
        those people are connected - not to every server. Nothing is saved."""
        me = conn.username
        if req.get("group"):
            with self.groups_lock:
                members = set(self.groups.get(req["group"], ()))
            if me not in members:
                return
            subscribers = members - {me}
            event = {"type": "typing", "from": me, "group": req["group"]}
        else:
            subscribers = {req["to"]} - {me}
            event = {"type": "typing", "from": me, "to": req["to"]}
        event["subscribers"] = sorted(subscribers)
        with self.online_lock:
            servers = {self.locations[u] for u in subscribers if u in self.locations}
        if self.id in servers:
            self.deliver_typing(event)
        for pid in servers - {self.id}:
            if self.peer_status(pid) != "DEAD":
                # fire-and-forget: the sender never waits for typing events
                self.broadcast_pool.submit(self._try_rmi, pid, "relay_typing", event)
        self.count("typing_events")

    def _try_rmi(self, pid, method, *args):
        try:
            self.rmi_call(pid, method, *args, timeout=1.0)
        except Exception:
            pass   # a lost typing event does not matter

    def deliver_typing(self, event):
        """SUBSCRIBERS connected to THIS server get the event."""
        with self.online_lock:
            conns = [self.online[u] for u in event["subscribers"] if u in self.online]
        out = {k: v for k, v in event.items() if k != "subscribers"}
        for c in conns:
            c.send(out)
        return len(conns)

    def _echo(self, conn, msg):
        echo = dict(msg, status=self.status_of(msg["id"]))
        echo.pop("data", None)
        conn.send(echo)

    def on_private_message(self, conn, req):
        to = req["to"]
        text = req["text"].strip()
        if not text:
            return
        with self.users_lock:
            exists = to in self.users
        if not exists:
            conn.send({"type": "error", "msg": f"No user called {to}."})
            return
        route = self.route_text([to])
        msg = {"type": "pm", "from": conn.username, "to": to, "text": text}
        backups = self.new_message(msg, {to} - {conn.username})
        if to != conn.username:
            self._echo(conn, msg)
        self.log(f"PM #{msg['id']} {conn.username} -> {route}: \"{text[:40]}\" "
                 f"(replicated to {', '.join(backups) or 'none'})", "pm")
        with self.online_lock:
            online = to in self.locations
        if not online:
            conn.send({"type": "info", "msg": f"{to} is offline. The message is saved "
                                              f"and will be delivered when they log in."})

    def _members_if_allowed(self, conn, group):
        with self.groups_lock:
            members = set(self.groups.get(group, ()))
        if conn.username not in members:
            conn.send({"type": "error", "msg": f"Join #{group} first."})
            return None
        return members

    def group_notice(self, group, text):
        self.new_message({"type": "group_msg", "group": group, "from": "SYSTEM",
                          "text": text}, None)

    def on_group_message(self, conn, req):
        group = req["group"]
        text = req["text"].strip()
        if not text:
            return
        members = self._members_if_allowed(conn, group)
        if members is None:
            return
        others = members - {conn.username}
        route = self.route_text(others)
        msg = {"type": "group_msg", "group": group, "from": conn.username, "text": text}
        backups = self.new_message(msg, others)
        self._echo(conn, msg)
        self.log(f"Group #{group} #{msg['id']} {conn.username} -> {route} "
                 f"(replicated to {', '.join(backups) or 'none'})", "group")

    def on_create_group(self, conn, req):
        group = req["group"].strip()
        if not NAME_RULE.match(group):
            conn.send({"type": "error", "msg": "Group name: 2-20 letters, digits or _"})
            return
        if not self.apply_group_op("create", group, conn.username):
            conn.send({"type": "error", "msg": "That group already exists."})
            return
        self.log(f"{conn.username} created group #{group}", "group")
        self.group_notice(group, f"{conn.username} created the group")

    def on_join_group(self, conn, req):
        group = req["group"]
        with self.groups_lock:
            exists = group in self.groups
        if not exists:
            conn.send({"type": "error", "msg": "No such group."})
            return
        self.apply_group_op("join", group, conn.username)
        self.log(f"{conn.username} joined #{group}", "group")
        self.group_notice(group, f"{conn.username} joined the group")

    def on_leave_group(self, conn, req):
        group = req["group"]
        if not self.apply_group_op("leave", group, conn.username):
            conn.send({"type": "error", "msg": "You are not in that group."})
            return
        self.log(f"{conn.username} left #{group}", "group")
        self.group_notice(group, f"{conn.username} left the group")

    def on_file(self, conn, req):
        filename = os.path.basename(req["filename"])
        data = req["data"]
        size = len(base64.b64decode(data, validate=True))
        if size > MAX_FILE_BYTES:
            conn.send({"type": "error", "msg": "File too big (max 2 MB)."})
            return
        msg = {"type": "file", "from": conn.username, "filename": filename,
               "size": size, "data": data}
        if req.get("group"):
            members = self._members_if_allowed(conn, req["group"])
            if members is None:
                return
            msg["group"] = req["group"]
            recipients, where = members - {conn.username}, f"#{req['group']}"
        else:
            with self.users_lock:
                exists = req["to"] in self.users
            if not exists:
                conn.send({"type": "error", "msg": f"No user called {req['to']}."})
                return
            msg["to"] = req["to"]
            recipients, where = {req["to"]} - {conn.username}, req["to"]
        backups = self.new_message(msg, recipients)
        self.count("files")
        self.log(f"File '{filename}' ({size / 1024:.1f} KB) {conn.username} -> {where} "
                 f"(replicated to {', '.join(backups) or 'none'})", "file")
        self._echo(conn, msg)

    def on_history(self, conn, req):
        me, target = conn.username, req["target"]
        if req["kind"] == "group":
            if self._members_if_allowed(conn, target) is None:
                return
            def match(m):
                return m.get("group") == target
        else:
            def match(m):
                return "group" not in m and {m.get("from"), m.get("to")} == {me, target}
        with self.data_lock:
            items = []
            for mid in sorted(self.messages):
                m = self.messages[mid]
                if match(m):
                    item = dict(m)
                    item.pop("data", None)
                    r = self.receipts.get(mid)
                    if r and m["from"] == me:
                        item["status"] = self._status_locked(r)
                    items.append(item)
        conn.send({"type": "history", "kind": req["kind"], "target": target,
                   "items": items[-100:], "server": self.id})

    def on_ack(self, conn, req):
        self.apply_receipts([int(i) for i in req["ids"]], conn.username, read=False)

    def on_read(self, conn, req):
        self.apply_receipts([int(i) for i in req["ids"]], conn.username, read=True)


def main():
    setup_console()
    parser = argparse.ArgumentParser(description="Chat server node")
    parser.add_argument("node", help="server id from cluster.json, e.g. S1")
    parser.add_argument("--cluster", default="cluster.json")
    parser.add_argument("--data", default="data", help="data folder (one sub-folder per server)")
    args = parser.parse_args()
    cluster = load_cluster(args.cluster)
    if args.node not in cluster["nodes"]:
        sys.exit(f"Unknown server {args.node}. Choose from: {', '.join(cluster['nodes'])}")
    try:
        ChatNode(args.node, cluster, args.data).start()
    finally:
        # Stop the WHOLE process (all threads). Without this, threads that still
        # serve clients keep it half-alive: it answers heartbeats over RMI but
        # accepts no new clients.
        print("Server stopped.", flush=True)
        os._exit(0)


if __name__ == "__main__":
    main()
