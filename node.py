"""HTTP replica for CDC Lab 2. State lives in memory."""
import json
import os
import queue
import threading
import time
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlsplit

def dominates_or_equal(a, b):
    """Does clock a include every counter in b?"""
    return all(a.get(node, 0) >= value for node, value in b.items())

def combine(a, b):
    return {node: max(a.get(node, 0), b.get(node, 0))
            for node in a.keys() | b.keys()}

class Channel:
    """One outgoing FIFO channel. Retries never overtake its first packet."""
    def __init__(self, origin, address):
        self.origin = origin
        self.address = address
        self.number = 0
        self.waiting = queue.Queue()
        threading.Thread(target=self.run, daemon=True).start()

    def push(self, event, data):
        self.number += 1
        self.waiting.put({"sender": self.origin, "number": self.number,
                          "event": event, "data": data})

    def attempt(self, packet):
        conn = HTTPConnection(self.address, timeout=0.7)
        try:
            conn.request("POST", "/internal", json.dumps(packet),
                         {"Content-Type": "application/json"})
            response = conn.getresponse()
            response.read()
            return response.status == 200
        except (OSError, HTTPException):
            return False
        finally:
            conn.close()

    def run(self):
        while True:
            packet = self.waiting.get()
            if packet is None:
                return
            while not self.attempt(packet):
                time.sleep(0.05)

class Node:
    def __init__(self, name, addresses):
        self.name = name
        self.guard = threading.RLock()
        self.channels = {peer: Channel(name, address) for peer, address in addresses.items()}
        self.last_received = {peer: 0 for peer in addresses}
        self.messages = []
        self.logical_time = 0
        self.vector = {}
        self.counts = {}
        self.holdback = []
        self.values = {}
        self.write_numbers = {}
        from snapshot import SnapshotManager
        self.bank = SnapshotManager(self)
    def broadcast(self, event, data):
        for ch in self.channels.values():
            ch.push(event, data)

    def say(self, text):
        self.logical_time += 1
        self.vector[self.name] = self.vector.get(self.name, 0) + 1
        message = {"text": text, "from": self.name, "lamport": self.logical_time,
                   "vc": dict(self.vector)}
        dependencies = dict(self.counts)
        self.show(message)
        self.broadcast("chat", {"message": message, "seen": dependencies})
        self.release_waiting()
    def deliver(self, message):
        self.logical_time = max(self.logical_time, message["lamport"]) + 1
        self.vector = combine(self.vector, message["vc"])
        self.vector[self.name] = self.vector.get(self.name, 0) + 1
        self.show(message)
    def incoming_chat(self, payload):
        self.holdback.append(payload)
        self.release_waiting()
    def show(self, message):
        self.messages.append(message)
        sender = message["from"]
        self.counts[sender] = self.counts.get(sender, 0) + 1

    def release_waiting(self):
        while True:
            for index, payload in enumerate(self.holdback):
                if dominates_or_equal(self.counts, payload["seen"]):
                    self.holdback.pop(index)
                    self.deliver(payload["message"])
                    break
            else:
                return

    def integrate_version(self, key, version):
        clock = version["vc"]
        self.write_numbers[key] = max(self.write_numbers.get(key, 0),
                                      clock.get(self.name, 0))
        current = self.values.get(key, [])
        if any(dominates_or_equal(old["vc"], clock) for old in current):
            return
        survivors = [old for old in current
                     if not dominates_or_equal(clock, old["vc"])]
        self.values[key] = survivors + [version]

    def local_write(self, key, value, context):
        clock = dict(context)
        clock[self.name] = max(clock.get(self.name, 0),
                               self.write_numbers.get(key, 0)) + 1
        version = {"value": value, "vc": clock}
        self.integrate_version(key, version)
        self.broadcast("version", {"key": key, "version": version})


    def accept(self, packet):
        sender = packet["sender"]
        number = packet["number"]
        if sender not in self.last_received:
            return 400
        if number <= self.last_received[sender]:
            return 200
        if number != self.last_received[sender] + 1:
            return 409
        event, data = packet["event"], packet["data"]
        if event == "chat":
            self.incoming_chat(data)
        elif event == "version":
            self.integrate_version(data["key"], data["version"])
        elif event == "payment":
            self.bank.receive_payment(sender, data)
        elif event == "marker":
            self.bank.receive_marker(sender, data)
        else:
            return 400
        self.last_received[sender] = number
        return 200

    def route(self, method, path, data):
        if method == "GET" and path == "/health":
            return 200, {"node": self.name}
        if method == "GET" and path == "/log":
            return 200, {"messages": self.messages}
        if method == "POST" and path == "/say":
            self.say(data["text"])
            return 200, {}
        if method == "POST" and path == "/internal":
            return self.accept(data), {}
        if path.startswith("/kv/") and len(path) > 4:
            key = path[4:]
            if method == "GET":
                return 200, {"versions": self.values.get(key, [])}
            if method == "PUT":
                self.local_write(key, data["value"], data.get("context", {}))
                return 200, {}
        result = self.bank.route(method, path, data)
        if result is not None:
            return result
        return 404, {"error": "unknown endpoint"}

class Handler(BaseHTTPRequestHandler):
    def process(self):
        node = self.server.node
        try:
            length = int(self.headers.get("Content-Length", 0))
            data = json.loads(self.rfile.read(length) or b"{}")
            path = unquote(urlsplit(self.path).path)
            with node.guard:
                status, output = node.route(self.command, path, data)
                body = json.dumps(output).encode()
        except (ValueError, KeyError, TypeError, AttributeError):
            status, body = 400, b'{"error":"bad request"}'
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except OSError:
            pass

    do_GET = do_POST = do_PUT = process

    def log_message(self, *args):
        pass

def create_server(name, addresses, port=8000, host="0.0.0.0"):
    server = ThreadingHTTPServer((host, port), Handler)
    server.node = Node(name, addresses)
    return server

if __name__ == "__main__":
    peers = {address.split(":")[0]: address
             for address in os.environ["PEERS"].split(",") if address}
    create_server(os.environ["NODE_ID"], peers).serve_forever()
