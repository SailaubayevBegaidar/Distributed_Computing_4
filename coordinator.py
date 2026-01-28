#!/usr/bin/env python3
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib import request
import argparse, json, threading, time

lock = threading.Lock()

NODE_ID = "COORD"
PORT = 8000
PARTICIPANTS = []
TIMEOUT = 2.0

TX = {}


def jdump(o): return json.dumps(o).encode()
def jload(b): return json.loads(b.decode())


def post(url, payload):
    req = request.Request(
        url,
        data=jdump(payload),
        headers={"Content-Type": "application/json"},
        method="POST"
    )
    with request.urlopen(req, timeout=TIMEOUT) as r:
        return jload(r.read())


def two_pc(txid, op):
    votes = {}
    for p in PARTICIPANTS:
        try:
            r = post(p + "/prepare", {"txid": txid, "op": op})
            votes[p] = r["vote"]
        except:
            votes[p] = "NO"

    decision = "COMMIT" if all(v == "YES" for v in votes.values()) else "ABORT"

    for p in PARTICIPANTS:
        try:
            post(p + ("/commit" if decision == "COMMIT" else "/abort"), {"txid": txid})
        except:
            pass

    return {"txid": txid, "protocol": "2PC", "decision": decision, "votes": votes}


def three_pc(txid, op):
    votes = {}
    for p in PARTICIPANTS:
        try:
            r = post(p + "/can_commit", {"txid": txid, "op": op})
            votes[p] = r["vote"]
        except:
            votes[p] = "NO"

    if not all(v == "YES" for v in votes.values()):
        for p in PARTICIPANTS:
            try: post(p + "/abort", {"txid": txid})
            except: pass
        return {"txid": txid, "protocol": "3PC", "decision": "ABORT", "votes": votes}

    for p in PARTICIPANTS:
        post(p + "/precommit", {"txid": txid})

    for p in PARTICIPANTS:
        post(p + "/commit", {"txid": txid})

    return {"txid": txid, "protocol": "3PC", "decision": "COMMIT", "votes": votes}


class Handler(BaseHTTPRequestHandler):
    def _send(self, c, o):
        d = jdump(o)
        self.send_response(c)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(d)))
        self.end_headers()
        self.wfile.write(d)

    def do_GET(self):
        if self.path == "/status":
            self._send(200, {"tx": TX, "participants": PARTICIPANTS})
            return
        self._send(404, {})

    def do_POST(self):
        l = int(self.headers.get("Content-Length", 0))
        body = jload(self.rfile.read(l)) if l else {}

        if self.path == "/tx/start":
            txid = body["txid"]
            op = body["op"]
            protocol = body["protocol"].upper()

            result = two_pc(txid, op) if protocol == "2PC" else three_pc(txid, op)
            self._send(200, result)
            return

        self._send(404, {})

    def log_message(self, *a): pass


def main():
    global NODE_ID, PORT, PARTICIPANTS
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--participants", required=True)
    args = ap.parse_args()

    PARTICIPANTS = [p.strip() for p in args.participants.split(",")]
    server = ThreadingHTTPServer(("0.0.0.0", args.port), Handler)

    print(f"[COORD] running on 0.0.0.0:{args.port}")
    server.serve_forever()


if __name__ == "__main__":
    main()
