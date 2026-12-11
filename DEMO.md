# Live demo script (about 10 minutes)

## Before the demo

1. Run `stop_all.bat`, so no old program is holding the ports.
2. Optional: delete the `data` folder to start with no old users and messages.
3. Put the dashboard (http://localhost:8080) on the projector. Put 3 chat windows side by side.
4. **Two-laptop demo:** laptop A runs `start_all.bat` (first time: `open_firewall.bat` as administrator). Laptop B runs `join_other_laptop.bat` and types laptop A's IP. See README section 3.

## Steps

| # | Do this | Point at this | Say this (concept) |
|---|---|---|---|
| 1 | Double-click `start_all.bat` | Dashboard: 3 green servers with heartbeat pulses between them | "Three separate server processes. They check each other over RMI every second." |
| 2 | Register **ali**, **sara**, **ahmed** in the 3 chat windows | Each user lands on a different server (S1, S2, S3) | "Load balancing: each new client goes to the least busy server." |
| 3 | Run `python client.py` once more and register **zara** | A 4th window opens; zara appears on the map | "Any number of clients can join at any time." |
| 3b | Double-click `add_users.bat`, type 20 | 20 more users appear in the chat list and around all 3 servers on the map; join group `lobby` to see them chat; thread and connection counts rise | "Many clients at the same time. Each one has its own connection and threads, and the load balancer spreads them." |
| 4 | ali sends sara a message | A packet moves S1 to S2 on the map; ali's meter goes 1, 2, then 3 orange blocks when sara opens it | "Message routing and replication. Saved, delivered, read." |
| 5 | sara starts typing | "typing..." in ali's window | "Typing events go only to the server where ali is (publish-subscribe)." |
| 6 | Create group **pdc**, everyone joins, send a message and a small file | Arrives on all 3 servers at once | "Group broadcast with a thread pool, in parallel." |
| 7 | ahmed logs out; ali sends ahmed a message; ahmed logs in again | Dashboard "waiting (offline)" count goes up, then down | "Store-and-forward: the message waits until ahmed is back." |
| 8 | Close the **Server S2** window | After about 3 seconds S2 turns red (DEAD). sara's window shows a banner and moves to another server | "Failure detection: 3 missed heartbeats. Automatic failover." |
| 9 | sara keeps chatting with ali | Everything still works, old messages are still there | "Every server has a full copy, so nothing is lost." |
| 10 | Start S2 again: `python server.py S2` | S2 turns green; event list shows "recovery" | "A restarted server pulls what it missed, in parallel. A barrier waits for all pulls." |
| 11 | Run `python test_multi_client.py` | 9 clients send 180 messages at the same moment; `ALL TESTS PASSED` | "Locks and a fixed lock order: no lost messages, no deadlock." |

## Questions you may get

- **Why 3 servers?** It is the smallest number where one can fail and two are still left to copy messages to each other. A majority (2 of 3) stays alive.
- **Can we add servers?** Yes. Add S4 to `cluster.json` on both laptops, restart the servers, then run `python server.py S4`.
- **Where is the chat history?** In `data/S1/history.jsonl`, `data/S2/history.jsonl` and `data/S3/history.jsonl`. All three are the same.
- **What if two users send at the same moment?** Each server takes a lock before it changes shared data. Lamport clock ids put all messages in one order.
- **Why does the screen never freeze?** Network reading and writing run on their own threads in `client.py`, not in the window.

## If something goes wrong

- "Port already in use": run `stop_all.bat` and start again.
- A chat window is blank: refresh the browser page.
- A server window was clicked and seems frozen: press Esc in that window. Windows pauses a console while text is selected.
