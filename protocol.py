"""
protocol.py - How the server and clients talk to each other.

Every message is ONE JSON object on ONE line, ending with "\n".
Example:  {"type": "pm", "to": "sara", "text": "hi"}\n

TCP is just a stream of bytes (it has no message borders).
The "\n" at the end tells the receiver where one message stops.
"""
import json
import os
import socket
import sys

ENCODING = "utf-8"
MAX_FILE_BYTES = 2 * 1024 * 1024   # "small files" = up to 2 MB


def send_json(sock, lock, obj):
    """Send one message.
    The lock (a mutex) makes sure two threads never write to the same
    socket at the same time - otherwise their bytes could get mixed."""
    data = (json.dumps(obj) + "\n").encode(ENCODING)
    with lock:
        sock.sendall(data)


def load_cluster(path, server_ip=None):
    """Read cluster.json. If server_ip is given (we run on ANOTHER laptop),
    every server written as 127.0.0.1 / localhost is reached at server_ip."""
    with open(path, "r", encoding="utf-8") as f:
        cluster = json.load(f)
    if server_ip:
        for cfg in cluster["nodes"].values():
            if cfg["host"] in ("127.0.0.1", "localhost"):
                cfg["host"] = server_ip
    return cluster


def setup_console():
    """Windows console fixes:
    1. print ✓ and other symbols without crashing;
    2. turn off 'QuickEdit': clicking inside a console window would PAUSE
       the whole program until you press a key."""
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if os.name != "nt":
        return
    try:
        import ctypes
        kernel32 = ctypes.windll.kernel32
        handle = kernel32.GetStdHandle(-10)            # console input
        mode = ctypes.c_uint32()
        if kernel32.GetConsoleMode(handle, ctypes.byref(mode)):
            kernel32.SetConsoleMode(handle, (mode.value & ~0x0040) | 0x0080)
    except Exception:
        pass


def listen_socket(port, host="0.0.0.0"):
    """A listening TCP socket. If the port is already used (e.g. this server
    is already running), fail with a clear message instead of sharing it."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    if os.name == "nt":
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
    else:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        sock.bind((host, port))
    except OSError:
        sys.exit(f"ERROR: port {port} is already in use. Is this program already running?")
    sock.listen()
    return sock


def read_json(reader):
    """Read one message. Returns None when the other side has closed."""
    line = reader.readline()
    if not line:
        return None
    return json.loads(line)
