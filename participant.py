#!/usr/bin/env python3
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import argparse, json, threading, time
from typing import Dict, Any, Optional

lock = threading.Lock()

NODE_ID = ""
PORT = 8001

kv: Dict[str, str] = {}
TX: Dict[str, Dict[str, Any]] = {}
WAL_PATH: Optional[str] = None


def jdump(o): return json.dumps(o).encode()
def jload(b): return json.loads(b.decode())


def wal(line: str):
    if WAL_PATH:
        with open(WAL_PATH, "a") as f:
            f.write(line + "\n")
            f.flush()


def validate_op(op: dict) -> bool:
    return op.get("type") == "SET" and bool(op.get("key"))


def apply_op(op: dict):
    kv[op["key"]] = str(op.get("value", ""))


class Handler(BaseHTTPRequestHandler):
    def _send(self, code, obj):
        data = jdump(obj)
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/status":
            with lock:
                self._send(200, {
                    "node": NODE_ID,
                    "kv": kv,
                    "tx": TX
                })
            return
        self._send(404, {"error": "not found"})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        body = jload(self.rfile.read(length)) if length else {}

        txid = body.get("txid")

        if self.path in ("/prepare", "/can_commit"):
            op = body.get("op")
            vote = "YES" if validate_op(op) else "NO"
            with lock:
                TX[txid] = {"state": "READY" if vote == "YES" else "ABORTED", "op": op}
            wal(f"{txid} {self.path} {vote}")
            self._send(200, {"vote": vote})
            return

        if self.path == "/precommit":
            with lock:
                if txid not in TX or TX[txid]["state"] != "READY":
                    self._send(409, {"error": "invalid state"})
                    return
                TX[txid]["state"] = "PRECOMMIT"
            wal(f"{txid} PRECOMMIT")
            self._send(200, {"state": "PRECOMMIT"})
            return

        if self.path == "/commit":
            with lock:
                rec = TX.get(txid)
                if not rec or rec["state"] not in ("READY", "PRECOMMIT"):
                    self._send(409, {"error": "cannot commit"})
                    return
                apply_op(rec["op"])
                rec["state"] = "COMMITTED"
            wal(f"{txid} COMMIT")
            self._send(200, {"state": "COMMITTED"})
            return

        if self.path == "/abort":
            with lock:
                TX[txid] = {"state": "ABORTED"}
            wal(f"{txid} ABORT")
            self._send(200, {"state": "ABORTED"})
            return

        self._send(404, {"error": "not found"})

    def log_message(self, *a): pass


def main():
    global NODE_ID, PORT, WAL_PATH
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", required=True)
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=8001)
    ap.add_argument("--wal", default="")
    args = ap.parse_args()

    NODE_ID = args.id
    PORT = args.port
    WAL_PATH = args.wal or None

    server = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"[{NODE_ID}] running on {args.host}:{args.port}")
    server.serve_forever()


if __name__ == "__main__":
    main()
