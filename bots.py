"""
bots.py - start MANY simulated users at once, to show load and many clients.

Each bot is a real client (the same ChatClient class as client.py, just with
no browser window). So each bot has its own TCP connection, its own listener
and sender THREADS, goes through the LOAD BALANCER, and RECONNECTS by itself
if its server dies.

Run:
    python bots.py                    20 bots that are online (no chatting)
    python bots.py 30 --chat          30 bots that also chat in group "lobby"
    python bots.py 20 --server 10.120.149.24     (on the second laptop)

Send a private message to a bot from your chat window: it answers.
Press Ctrl+C to stop all bots (they go offline).
"""
import argparse
import random
import threading
import time

from client import ChatClient
from protocol import load_cluster, setup_console

NAMES = ["hamza", "ayesha", "bilal", "fatima", "usman", "zainab", "omar", "hira",
         "hassan", "maryam", "farhan", "sana", "danish", "noor", "saad", "iqra",
         "talha", "amna", "rehan", "laiba", "fahad", "mahnoor", "asad", "kinza",
         "junaid", "areeba", "waleed", "eman", "shayan", "rimsha"]
PASSWORD = "bot123"
GROUP = "lobby"
LINES = ["hello everyone", "anyone here?", "load test running", "this chat is fast",
         "S2 is doing well", "messages are replicated", "good morning", "testing 1 2 3",
         "who is on S3?", "nice dashboard", "all good here", "brb"]


class Bot(ChatClient):
    """A ChatClient that answers by itself instead of showing a window."""

    def __init__(self, cluster, name, all_names):
        super().__init__(cluster)
        self.name = name
        self.all_names = all_names
        self.logged_in = threading.Event()

    def to_ui(self, event, keep=True):          # no window: react to events here
        kind = event.get("type")
        if kind == "login_ok":
            self.logged_in.set()
        elif kind in ("pm", "group_msg", "file") and event.get("from") not in (self.name, "SYSTEM"):
            self.send({"type": "read", "ids": [event["id"]]})          # -> sender sees READ
            if kind == "pm" and event["from"] not in self.all_names:   # a real person wrote to us
                self.send({"type": "pm", "to": event["from"],
                           "text": f"Hi {event['from']}! I am {self.name}, a bot on {self.node}."})

    def status(self, state, text):
        pass


def main():
    setup_console()
    parser = argparse.ArgumentParser(description="Start many simulated users")
    parser.add_argument("count", type=int, nargs="?", default=20, help="how many bots (default 20)")
    parser.add_argument("--chat", action="store_true", help="bots also chat in group 'lobby'")
    parser.add_argument("--every", type=float, default=5.0, help="seconds between messages per bot")
    parser.add_argument("--cluster", default="cluster.json")
    parser.add_argument("--server", default=None, help="IP of the server laptop (on another laptop)")
    args = parser.parse_args()

    cluster = load_cluster(args.cluster, args.server)
    names = [NAMES[i] if i < len(NAMES) else f"user{i + 1}" for i in range(args.count)]
    bots = []
    print(f"Starting {args.count} bots ...", flush=True)
    for name in names:
        bot = Bot(cluster, name, set(names))
        bot.start()                          # listener + sender threads
        bot.send({"type": "register", "username": name, "password": PASSWORD})
        bot.send({"type": "login", "username": name, "password": PASSWORD})
        bots.append(bot)
        time.sleep(0.25)                     # small gap, so the load balancer spreads them

    for bot in bots:
        if not bot.logged_in.wait(10):
            print(f"  {bot.name}: could not log in (is the name used with another password?)")
    online = [b for b in bots if b.logged_in.is_set()]
    per_server = {}
    for b in online:
        per_server[b.node] = per_server.get(b.node, 0) + 1
    print(f"{len(online)} bots online. Per server: "
          + ", ".join(f"{n}={c}" for n, c in sorted(per_server.items())), flush=True)

    if args.chat and online:
        online[0].send({"type": "create_group", "group": GROUP})
        time.sleep(1)
        for b in online[1:]:
            b.send({"type": "join_group", "group": GROUP})
        print(f"Bots are chatting in group '{GROUP}' (join it to watch).", flush=True)

        def chatter(bot):
            time.sleep(random.uniform(0, args.every))
            while True:
                if random.random() < 0.7:
                    bot.send({"type": "group_msg", "group": GROUP, "text": random.choice(LINES)})
                else:
                    other = random.choice([b.name for b in online if b is not bot] or [bot.name])
                    bot.send({"type": "pm", "to": other, "text": random.choice(LINES)})
                time.sleep(random.uniform(0.5, 1.5) * args.every)

        for b in online:
            threading.Thread(target=chatter, args=(b,), name=f"chat-{b.name}", daemon=True).start()

    print("Press Ctrl+C to stop all bots.", flush=True)
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("Stopping bots (they go offline) ...")
        for b in online:
            b.send({"type": "logout"})
        time.sleep(1.5)


if __name__ == "__main__":
    main()
