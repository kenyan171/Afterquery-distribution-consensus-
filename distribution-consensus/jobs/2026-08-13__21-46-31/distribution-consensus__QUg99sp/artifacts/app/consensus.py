import json

FOLLOWER = "follower"
CANDIDATE = "candidate"
LEADER = "leader"


class Node:
    """
    Repair target.

    Public interface used by the sealed simulator:
      Node(node_id, peers, persisted=None)
      tick()
      receive(message)
      client(command)
      export_state()
      status()
      committed()
    """

    def __init__(self, node_id, peers, persisted=None):
        self.id = node_id
        self.peers = list(peers)
        self.role = FOLLOWER

        self.current_term = 0
        self.voted_for = None
        self.log = []
        self.commit_index = -1
        self.last_applied = -1

        self.votes = set()
        self.election_elapsed = 0
        self.heartbeat_elapsed = 0

        self.outbox = []

        if persisted:
            self.current_term = persisted["current_term"]
            self.voted_for = persisted["voted_for"]
            self.log = [dict(x) for x in persisted["log"]]

        # Deliberately broken starter implementation.
        # The repair must make the protocol safe under adversarial schedules.
        self.election_timeout = 3 + (self.id % 2)

    def export_state(self):
        return {
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "log": [dict(x) for x in self.log],
        }

    def status(self):
        return {
            "id": self.id,
            "role": self.role,
            "term": self.current_term,
            "commit_index": self.commit_index,
            "log_length": len(self.log),
        }

    def committed(self):
        return [
            x["command"]
            for x in self.log[: self.commit_index + 1]
        ]

    def send(self, dst, message):
        msg = dict(message)
        msg["src"] = self.id
        msg["dst"] = dst
        self.outbox.append(msg)

    def broadcast(self, message):
        for peer in self.peers:
            self.send(peer, message)

    def last_index(self):
        return len(self.log) - 1

    def last_term(self):
        return self.log[-1]["term"] if self.log else 0

    def tick(self):
        self.election_elapsed += 1
        self.heartbeat_elapsed += 1

        if self.role == LEADER:
            if self.heartbeat_elapsed >= 2:
                self.heartbeat_elapsed = 0
                self.broadcast({
                    "type": "append",
                    "term": self.current_term,
                    "prev_index": len(self.log) - 1,
                    "prev_term": self.last_term(),
                    "entries": [],
                    "leader_commit": self.commit_index,
                })
        elif self.election_elapsed >= self.election_timeout:
            self.start_election()

    def start_election(self):
        self.role = CANDIDATE
        self.current_term += 1
        self.voted_for = self.id
        self.votes = {self.id}
        self.election_elapsed = 0

        for peer in self.peers:
            self.send(peer, {
                "type": "vote",
                "term": self.current_term,
                "candidate": self.id,
                "last_index": self.last_index(),
                "last_term": self.last_term(),
            })

    def become_leader(self):
        self.role = LEADER
        self.votes = set()
        self.heartbeat_elapsed = 0

        self.broadcast({
            "type": "append",
            "term": self.current_term,
            "prev_index": self.last_index(),
            "prev_term": self.last_term(),
            "entries": [],
            "leader_commit": self.commit_index,
        })

    def client(self, command):
        if self.role != LEADER:
            return False

        self.log.append({
            "term": self.current_term,
            "command": command,
        })

        index = len(self.log) - 1

        for peer in self.peers:
            self.send(peer, {
                "type": "append",
                "term": self.current_term,
                "prev_index": index - 1,
                "prev_term": (
                    self.log[index - 1]["term"]
                    if index > 0 else 0
                ),
                "entries": [self.log[index]],
                "leader_commit": self.commit_index,
            })

        return True

    def receive(self, msg):
        typ = msg["type"]

        if typ == "vote":
            self.handle_vote_request(msg)
        elif typ == "vote_response":
            self.handle_vote_response(msg)
        elif typ == "append":
            self.handle_append(msg)
        elif typ == "append_response":
            self.handle_append_response(msg)

    def handle_vote_request(self, msg):
        # Broken: deliberately ignores log freshness.
        if msg["term"] > self.current_term:
            self.current_term = msg["term"]
            self.role = FOLLOWER
            self.voted_for = None

        granted = False

        if msg["term"] >= self.current_term:
            if self.voted_for in (None, msg["candidate"]):
                self.voted_for = msg["candidate"]
                granted = True
                self.election_elapsed = 0

        self.send(msg["src"], {
            "type": "vote_response",
            "term": self.current_term,
            "candidate": msg["candidate"],
            "granted": granted,
        })

    def handle_vote_response(self, msg):
        if msg["term"] > self.current_term:
            self.current_term = msg["term"]
            self.role = FOLLOWER
            self.voted_for = None
            self.votes.clear()
            return

        if self.role != CANDIDATE or msg["term"] != self.current_term:
            return

        if msg["granted"]:
            self.votes.add(msg["src"])

        if len(self.votes) >= (len(self.peers) + 1) // 2:
            self.become_leader()

    def handle_append(self, msg):
        if msg["term"] < self.current_term:
            self.send(msg["src"], {
                "type": "append_response",
                "term": self.current_term,
                "success": False,
                "match_index": len(self.log) - 1,
            })
            return

        self.current_term = msg["term"]
        self.role = FOLLOWER
        self.voted_for = None
        self.election_elapsed = 0

        prev = msg["prev_index"]

        if prev >= 0:
            if prev >= len(self.log):
                self.send(msg["src"], {
                    "type": "append_response",
                    "term": self.current_term,
                    "success": False,
                    "match_index": len(self.log) - 1,
                })
                return

            if self.log[prev]["term"] != msg["prev_term"]:
                self.send(msg["src"], {
                    "type": "append_response",
                    "term": self.current_term,
                    "success": False,
                    "match_index": len(self.log) - 1,
                })
                return

        # Deliberately incomplete conflict handling.
        for i, entry in enumerate(msg["entries"]):
            target = prev + 1 + i
            if target < len(self.log):
                self.log[target] = dict(entry)
            else:
                self.log.append(dict(entry))

        if msg["leader_commit"] > self.commit_index:
            self.commit_index = min(
                msg["leader_commit"],
                len(self.log) - 1,
            )

        self.send(msg["src"], {
            "type": "append_response",
            "term": self.current_term,
            "success": True,
            "match_index": len(self.log) - 1,
        })

    def handle_append_response(self, msg):
        # Deliberately incomplete starter behavior.
        if self.role != LEADER:
            return
