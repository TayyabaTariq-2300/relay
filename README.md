# relay: Distributed Chat and Group Messaging System

PDC course project (Project 4). The system has three chat servers that work together. Many users can chat at the same time: in private or in groups, and they can send small files.

- Every message is copied to all three servers.
- If one server stops, its users are moved to another server automatically, and no message is lost.
- A live dashboard shows the servers, the users and every message moving between them.

![Chat window](screenshots/3_ali_chat.png)

---

## 1. What you need

- Python 3.10 or newer
- One extra package, Pyro5 (used for RMI between servers):

```
pip install Pyro5
```

- A web browser. The chat window and the dashboard open in the browser.

---

## 2. How to run (one computer)

**Easiest way:** double-click `start_all.bat` in File Explorer. It starts:

| Window | What it is |
|---|---|
| Server S1, Server S2, Server S3 | the 3 chat servers |
| Network dashboard | the monitor, opened at http://localhost:8080 |
| Client 1, Client 2, Client 3 | 3 chat clients, each one opens a chat page in the browser |

To stop everything, double-click `stop_all.bat`. Running `start_all.bat` again also restarts everything.

**By hand (one terminal for each line):**

```
python server.py S1
python server.py S2
python server.py S3
python monitor.py           (dashboard at http://localhost:8080)
python client.py            (run once for every user you want)
```

Start the servers first. Then register a user in each chat window, for example ali, sara and ahmed.

**Adding more clients at any time:** open a new terminal and run `python client.py` again. Each run is one more user. The load balancer puts the new user on the least busy server.

**Many users at once (load demo):** double-click `add_users.bat`, or run `python bots.py 20 --chat`. 20 simulated users log in through the load balancer and chat in group `lobby`. Ctrl+C in that window logs them all out.

---

## 3. How to run on two laptops

`cluster.json` stays the same on both laptops. Laptop A runs the 3 servers; laptop B only runs clients.

**Laptop A (servers):**

1. Connect both laptops to the same Wi-Fi (a phone hotspot is safest; university Wi-Fi often blocks this).
2. First time only: right-click `open_firewall.bat` -> **Run as administrator**.
3. Double-click `start_all.bat`. At the end it prints this laptop's IP address, for example `IPv4 Address: 192.168.43.20`.

**Laptop B (clients):**

1. Double-click `join_other_laptop.bat`.
2. Type laptop A's IP address. It checks the connection, then opens the dashboard and 2 chat windows.
3. More users: `python client.py --server 192.168.43.20` (use laptop A's IP).

A user registered on one laptop can log in on the other with the same password, because every server has every account.

**Adding a 4th server:** add `"S4": {"host": "127.0.0.1", "chat_port": 5004, "rmi_port": 6004}` to `cluster.json` on both laptops, restart the servers, then run `python server.py S4` on laptop A.

---

## 4. Features

| Required feature | How it works here |
|---|---|
| Register and log in | Accounts are saved on every server, so you can log in on any of them. |
| Private messages | Sent to the server where the other user is connected (message routing). |
| Groups | Create, join and leave groups. One message goes to every member on every server (group broadcast). |
| Online users list | Updated live. Shows which server each user is on, or when they were last seen. |
| Offline messages | Kept for an offline user and delivered when they log in again (store-and-forward). |
| File sharing | Files up to 2 MB. Received files are saved in `downloads/<username>/`. |
| Chat history | Every message has a date and time. Old messages load when you open a chat. |
| Log out | You show as offline to everyone. |

| Extra feature | How it works here |
|---|---|
| 3 servers with replication | Each message is saved on all 3 servers. |
| Failure detection | Servers send heartbeats over RMI every 1 second. 3 missed heartbeats mean the server is DEAD. |
| Automatic failover | Clients of a dead server reconnect to another server and log in again by themselves. |
| Recovery | A restarted server pulls every message it missed from the others. |
| Load balancing | A new client is sent to the server with the fewest users. |
| Delivery meter | Three small blocks next to your message: 1 = saved on the servers, 2 = delivered, 3 orange blocks = read. |
| Typing indicator | "typing..." is shown, even when the users are on different servers. |
| Live dashboard | `monitor.py` draws the servers, the users, the heartbeats and every message moving between servers. |

---

## 5. Files

| File | What it does |
|---|---|
| `server.py` | One chat server. Run it as `python server.py S1` (or S2, S3). |
| `client.py` | One chat client. Starts a small local web page for the chat window. |
| `client_ui.html` | The chat window (HTML, CSS, JavaScript). |
| `monitor.py` | The network dashboard program. |
| `monitor_ui.html` | The dashboard page. |
| `protocol.py` | Shared code: sending and reading one JSON message per line over TCP. |
| `cluster.json` | The address and ports of every server. |
| `start_all.bat` / `stop_all.bat` | Start or stop the whole demo on one computer. |
| `bots.py` / `add_users.bat` | Start many simulated users at once (e.g. 20) to show load; they chat in group `lobby` and answer private messages. |
| `join_other_laptop.bat` | Run on the second laptop: asks for the server laptop's IP and starts clients. |
| `open_firewall.bat` | Run once as administrator on the server laptop, so the other laptop can connect. |
| `test_multi_client.py` | Automatic test with many clients at the same time. |
| `screenshots/` | Pictures of the running system. |

**Where data is saved:** each server has its own folder, `data/S1/`, `data/S2/` and `data/S3/`:

- `users.json`: accounts (passwords are stored as hashes)
- `groups.json`: groups and members
- `history.jsonl`: every message, one per line
- `receipts.json`: delivered and read status

Delete the `data` folder to start with no users and no messages.

---

## 6. Parallel and distributed computing concepts

| Concept | Where in the code |
|---|---|
| Socket programming (TCP) | `protocol.py` (`send_json`, `read_json`), `server.py` (`accept_loop`) |
| RMI | `server.py` class `NodeService` (methods that other servers call), `rmi_call` |
| Processes | servers, clients and the monitor are separate programs |
| Threads | `client.py`: `network_loop` (listener) and `sender_loop`; `server.py`: `heartbeat_loop` |
| Thread pool | `server.py`: `ThreadPoolExecutor` for clients and for parallel copying |
| Semaphore | `server.py`: `BoundedSemaphore` limits how many clients a server takes |
| Mutex / locks | `server.py`: one lock for each shared table; `send_lock` per socket |
| Deadlock prevention | locks are always taken in one fixed order, and no lock is held during a network call |
| Barrier synchronization | `server.py`: `sync_from` waits for all servers with `threading.Barrier` |
| Replication | `server.py`: `replicate`, `replicate_message`, `replicate_receipt` |
| Logical clock | `server.py`: Lamport clock in `new_message` gives one order of messages |
| Failure detection | `server.py`: `heartbeat_loop`, `peer_missed` |
| Load balancing | `server.py`: `choose_server`; `client.py`: `connect_balanced` |
| Store-and-forward | `server.py`: `pending` list, removed only after the client's `ack` |
| Publish-subscribe | `server.py`: `on_typing`, `relay_typing` |
| Flynn's taxonomy | the whole system is MIMD: many processors run different code on different data at once |

---

## 7. Testing

```
python test_multi_client.py
```

This starts its own 3 servers on other ports, so your real data is not touched. It checks routing, groups, files, ticks, typing, logout, store-and-forward, replication, failure detection, failover and recovery. At the end, 9 clients on 3 servers send 180 group messages at the same moment. The test checks that no message is lost. It prints `ALL TESTS PASSED` at the end.

---

## 8. Live demo

See [DEMO.md](DEMO.md) for a step-by-step demo script.
