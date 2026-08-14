FOLLOWER = "follower"
CANDIDATE = "candidate"
LEADER = "leader"


class Node:
    """
    Reference Raft-style replicated state machine.

    Public API:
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

        # Leader-only replication state.
        self.next_index = {}
        self.match_index = {}

        if persisted is not None:
            self.current_term = int(
                persisted.get("current_term", 0)
            )
            self.voted_for = persisted.get("voted_for")

            self.log = [
                dict(entry)
                for entry in persisted.get("log", [])
            ]

            self.commit_index = min(
                int(persisted.get("commit_index", -1)),
                len(self.log) - 1,
            )

            self.last_applied = min(
                int(persisted.get("last_applied", -1)),
                self.commit_index,
            )

        # Deterministic staggered election timeout.
        self.election_timeout = 3 + (self.id % 2)

    # ------------------------------------------------------------
    # Persistent / observable state
    # ------------------------------------------------------------

    def export_state(self):
        return {
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "log": [dict(x) for x in self.log],
            "commit_index": self.commit_index,
            "last_applied": self.last_applied,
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
        end = min(
            self.commit_index,
            len(self.log) - 1,
        )

        if end < 0:
            return []

        return [
            self.log[i]["command"]
            for i in range(end + 1)
        ]

    # ------------------------------------------------------------
    # Basic helpers
    # ------------------------------------------------------------

    def send(self, destination, message):
        outgoing = dict(message)
        outgoing["src"] = self.id
        outgoing["dst"] = destination
        self.outbox.append(outgoing)

    def broadcast(self, message):
        for peer in self.peers:
            self.send(peer, message)

    def majority(self):
        cluster_size = len(self.peers) + 1
        return cluster_size // 2 + 1

    def last_index(self):
        return len(self.log) - 1

    def last_term(self):
        if not self.log:
            return 0

        return self.log[-1]["term"]

    def reset_election_timer(self):
        self.election_elapsed = 0

    def become_follower(self, term=None):
        if term is not None and term > self.current_term:
            self.current_term = term
            self.voted_for = None

        self.role = FOLLOWER
        self.votes.clear()
        self.election_elapsed = 0
        self.heartbeat_elapsed = 0

    # ------------------------------------------------------------
    # Clock
    # ------------------------------------------------------------

    def tick(self):
        if self.role == LEADER:
            self.heartbeat_elapsed += 1

            if self.heartbeat_elapsed >= 2:
                self.heartbeat_elapsed = 0

                for peer in self.peers:
                    self.send_append(peer)

            return

        self.election_elapsed += 1

        if self.election_elapsed >= self.election_timeout:
            self.start_election()

    # ------------------------------------------------------------
    # Elections
    # ------------------------------------------------------------

    def start_election(self):
        self.role = CANDIDATE

        self.current_term += 1
        self.voted_for = self.id

        self.votes = {self.id}

        self.election_elapsed = 0
        self.heartbeat_elapsed = 0

        for peer in self.peers:
            self.send(
                peer,
                {
                    "type": "vote",
                    "term": self.current_term,
                    "candidate": self.id,
                    "last_index": self.last_index(),
                    "last_term": self.last_term(),
                },
            )

        if len(self.votes) >= self.majority():
            self.become_leader()

    def become_leader(self):
        self.role = LEADER

        self.votes.clear()

        self.heartbeat_elapsed = 0

        # A leader starts by assuming every follower is missing
        # everything after the leader's last committed/known entry.
        self.next_index = {
            peer: len(self.log)
            for peer in self.peers
        }

        self.match_index = {
            peer: -1
            for peer in self.peers
        }

        # Immediately establish leadership and synchronize followers.
        for peer in self.peers:
            self.send_append(peer)

    # ------------------------------------------------------------
    # Client commands
    # ------------------------------------------------------------

    def client(self, command):
        if self.role != LEADER:
            return False

        self.log.append(
            {
                "term": self.current_term,
                "command": command,
            }
        )

        for peer in self.peers:
            self.send_append(peer)

        # Important for a one-node cluster.
        self.advance_commit()

        return True

    # ------------------------------------------------------------
    # AppendEntries construction
    # ------------------------------------------------------------

    def send_append(self, peer):
        next_idx = self.next_index.get(
            peer,
            len(self.log),
        )

        next_idx = max(
            0,
            min(next_idx, len(self.log)),
        )

        prev_index = next_idx - 1

        if prev_index >= 0:
            prev_term = self.log[prev_index]["term"]
        else:
            prev_term = 0

        entries = [
            dict(entry)
            for entry in self.log[next_idx:]
        ]

        self.send(
            peer,
            {
                "type": "append",
                "term": self.current_term,
                "prev_index": prev_index,
                "prev_term": prev_term,
                "entries": entries,
                "leader_commit": self.commit_index,
            },
        )

    # ------------------------------------------------------------
    # Message dispatch
    # ------------------------------------------------------------

    def receive(self, message):
        message_term = int(message.get("term", 0))

        if message_term > self.current_term:
            self.become_follower(message_term)

        message_type = message.get("type")

        if message_type == "vote":
            self.handle_vote_request(message)

        elif message_type == "vote_response":
            self.handle_vote_response(message)

        elif message_type == "append":
            self.handle_append(message)

        elif message_type == "append_response":
            self.handle_append_response(message)

    # ------------------------------------------------------------
    # RequestVote
    # ------------------------------------------------------------

    def handle_vote_request(self, message):
        candidate = message["candidate"]
        term = message["term"]

        if term < self.current_term:
            self.send(
                message["src"],
                {
                    "type": "vote_response",
                    "term": self.current_term,
                    "candidate": candidate,
                    "granted": False,
                },
            )
            return

        candidate_last_term = message.get(
            "last_term",
            0,
        )

        candidate_last_index = message.get(
            "last_index",
            -1,
        )

        local_last_term = self.last_term()
        local_last_index = self.last_index()

        candidate_is_up_to_date = (
            candidate_last_term > local_last_term
            or (
                candidate_last_term == local_last_term
                and candidate_last_index >= local_last_index
            )
        )

        can_vote = (
            self.voted_for is None
            or self.voted_for == candidate
        )

        granted = (
            can_vote
            and candidate_is_up_to_date
        )

        if granted:
            self.voted_for = candidate
            self.reset_election_timer()

        self.send(
            message["src"],
            {
                "type": "vote_response",
                "term": self.current_term,
                "candidate": candidate,
                "granted": granted,
            },
        )

    # ------------------------------------------------------------
    # Vote response
    # ------------------------------------------------------------

    def handle_vote_response(self, message):
        term = message["term"]

        if term < self.current_term:
            return

        if term > self.current_term:
            self.become_follower(term)
            return

        if self.role != CANDIDATE:
            return

        if message.get("candidate") != self.id:
            return

        if message.get("granted"):
            self.votes.add(message["src"])

        if len(self.votes) >= self.majority():
            self.become_leader()

    # ------------------------------------------------------------
    # AppendEntries received by follower
    # ------------------------------------------------------------

    def handle_append(self, message):
        leader_term = message["term"]

        if leader_term < self.current_term:
            self.send(
                message["src"],
                {
                    "type": "append_response",
                    "term": self.current_term,
                    "success": False,
                    "match_index": self.last_index(),
                },
            )
            return

        # The sender has authority for the current/new term.
        if leader_term > self.current_term:
            self.current_term = leader_term
            self.voted_for = None

        self.role = FOLLOWER
        self.votes.clear()

        self.reset_election_timer()

        prev_index = message.get(
            "prev_index",
            -1,
        )

        prev_term = message.get(
            "prev_term",
            0,
        )

        # We do not have the required previous entry.
        if prev_index >= len(self.log):
            self.send(
                message["src"],
                {
                    "type": "append_response",
                    "term": self.current_term,
                    "success": False,
                    "match_index": self.last_index(),
                },
            )
            return

        # Previous entry exists but conflicts.
        if (
            prev_index >= 0
            and self.log[prev_index]["term"] != prev_term
        ):
            self.send(
                message["src"],
                {
                    "type": "append_response",
                    "term": self.current_term,
                    "success": False,
                    "match_index": self.last_index(),
                },
            )
            return

        entries = message.get(
            "entries",
            [],
        )

        insertion_index = prev_index + 1

        i = 0

        while i < len(entries):
            target_index = insertion_index + i
            incoming = entries[i]

            if target_index >= len(self.log):
                self.log.extend(
                    dict(entry)
                    for entry in entries[i:]
                )
                break

            existing = self.log[target_index]

            if existing["term"] != incoming["term"]:
                # Delete the conflicting suffix.
                self.log = self.log[:target_index]

                # Append the new suffix.
                self.log.extend(
                    dict(entry)
                    for entry in entries[i:]
                )

                break

            i += 1

        # A follower can never have a commit index beyond its log.
        leader_commit = message.get(
            "leader_commit",
            -1,
        )

        if leader_commit > self.commit_index:
            self.commit_index = min(
                leader_commit,
                self.last_index(),
            )

            if self.last_applied > self.commit_index:
                self.last_applied = self.commit_index

        self.send(
            message["src"],
            {
                "type": "append_response",
                "term": self.current_term,
                "success": True,
                "match_index": self.last_index(),
            },
        )

    # ------------------------------------------------------------
    # AppendEntries response received by leader
    # ------------------------------------------------------------

    def handle_append_response(self, message):
        if self.role != LEADER:
            return

        term = message["term"]

        if term < self.current_term:
            return

        if term > self.current_term:
            self.become_follower(term)
            return

        peer = message["src"]

        if peer not in self.peers:
            return

        if message.get("success"):
            match = int(
                message.get(
                    "match_index",
                    -1,
                )
            )

            # Ignore stale responses that would move replication
            # progress backwards.
            old_match = self.match_index.get(
                peer,
                -1,
            )

            if match > old_match:
                self.match_index[peer] = match

            self.next_index[peer] = (
                self.match_index.get(peer, -1) + 1
            )

            # The follower may still have missed later entries.
            if self.next_index[peer] < len(self.log):
                self.send_append(peer)

            self.advance_commit()

        else:
            # Back up one log position and retry.
            current_next = self.next_index.get(
                peer,
                len(self.log),
            )

            self.next_index[peer] = max(
                0,
                current_next - 1,
            )

            self.send_append(peer)

    # ------------------------------------------------------------
    # Leader commitment
    # ------------------------------------------------------------

    def advance_commit(self):
        if self.role != LEADER:
            return

        # Only an entry from the current term is used to advance
        # commit_index. Once that entry commits, earlier entries
        # become committed as part of the same prefix.
        for index in range(
            len(self.log) - 1,
            self.commit_index,
            -1,
        ):
            if self.log[index]["term"] != self.current_term:
                continue

            replicated = 1  # leader itself

            for peer in self.peers:
                if (
                    self.match_index.get(peer, -1)
                    >= index
                ):
                    replicated += 1

            if replicated >= self.majority():
                self.commit_index = index
                self.apply_committed()
                return

    # ------------------------------------------------------------
    # State-machine application
    # ------------------------------------------------------------

    def apply_committed(self):
        if self.commit_index < self.last_applied:
            self.last_applied = self.commit_index
            return

        self.last_applied = min(
            self.commit_index,
            len(self.log) - 1,
        )
