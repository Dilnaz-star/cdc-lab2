"""Part 6: Chandy-Lamport snapshot on the reliable FIFO channels."""
import uuid

class SnapshotManager:
    def __init__(self, node):
        self.node = node
        self.balance = 1000
        self.records = {}

    def start(self, snapshot_id):
        self.records[snapshot_id] = {
            "balance": self.balance,
            "recording": set(self.node.channels),
            "in_flight": {peer: [] for peer in self.node.channels},
        }
        self.node.broadcast("marker", snapshot_id)

    def receive_marker(self, sender, snapshot_id):
        if snapshot_id not in self.records:
            self.start(snapshot_id)
        self.records[snapshot_id]["recording"].discard(sender)

    def receive_payment(self, sender, amount):
        # A payment arriving after the local snapshot but before the marker
        # belongs to the recorded state of that incoming channel.
        for record in self.records.values():
            if sender in record["recording"]:
                record["in_flight"][sender].append(amount)
        self.balance += amount

    def route(self, method, path, data):
        if method == "GET" and path == "/balance":
            return 200, {"balance": self.balance}
        if method == "POST" and path == "/transfer":
            peer, amount = data["to"], data["amount"]
            if peer not in self.node.channels or type(amount) is not int or amount <= 0:
                return 400, {"error": "invalid transfer"}
            if amount > self.balance:
                return 409, {"error": "insufficient funds"}
            self.balance -= amount
            self.node.channels[peer].push("payment", amount)
            return 200, {}
        if method == "POST" and path == "/snapshot":
            snapshot_id = uuid.uuid4().hex
            self.start(snapshot_id)
            return 200, {"id": snapshot_id}
        if method == "GET" and path.startswith("/snapshot/"):
            snapshot_id = path.split("/")[-1]
            if snapshot_id not in self.records:
                return 404, {"error": "unknown snapshot"}
            record = self.records[snapshot_id]
            return 200, {"done": not record["recording"],
                         "balance": record["balance"],
                         "in_flight": record["in_flight"]}
        return None
