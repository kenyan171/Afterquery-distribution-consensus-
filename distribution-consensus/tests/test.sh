#!/bin/sh
set -eu

mkdir -p /logs/verifier

python - <<'PY'
import importlib.util
import os
import random
import sys

TARGET = "/app/consensus.py"

def load_target():
    spec = importlib.util.spec_from_file_location("target", TARGET)
    if spec is None or spec.loader is None:
        raise RuntimeError("cannot load target")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod

def check_basic_interface(mod):
    if not hasattr(mod, "Node"):
        raise RuntimeError("Node class missing")

def run_smoke(mod):
    ids = list(range(5))
    nodes = {
        i: mod.Node(i, [x for x in ids if x != i])
        for i in ids
    }

    for _ in range(20):
        for n in nodes.values():
            n.tick()

        pending = []
        for n in nodes.values():
            pending.extend(n.outbox)
            n.outbox.clear()

        for msg in pending:
            if msg["dst"] in nodes:
                nodes[msg["dst"]].receive(msg)

    leaders = [
        n for n in nodes.values()
        if n.status()["role"] == "leader"
    ]

    if len(leaders) != 1:
        raise RuntimeError(
            f"expected one leader, got {len(leaders)}"
        )

    leader = leaders[0]

    for command in ["alpha", "beta", "gamma"]:
        if not leader.client(command):
            raise RuntimeError("leader rejected client command")

        for _ in range(12):
            for n in nodes.values():
                n.tick()

            pending = []
            for n in nodes.values():
                pending.extend(n.outbox)
                n.outbox.clear()

            # deterministic reordering
            pending.sort(
                key=lambda m: (
                    m["dst"],
                    m["src"],
                    m["type"]
                )
            )

            for msg in pending:
                nodes[msg["dst"]].receive(msg)

    committed = [
        n.committed()
        for n in nodes.values()
        if n.committed()
    ]

    if not committed:
        raise RuntimeError("no command committed")

    prefix = committed[0]

    for log in committed[1:]:
        n = min(len(prefix), len(log))
        if prefix[:n] != log[:n]:
            raise RuntimeError("committed-prefix disagreement")

def run_adversarial(mod):
    # Deterministic message network.
    rng = random.Random(918273)

    ids = list(range(5))
    nodes = {
        i: mod.Node(i, [x for x in ids if x != i])
        for i in ids
    }

    crashed = set()
    partition = set()

    queue = []

    def collect():
        for n in nodes.values():
            queue.extend(n.outbox)
            n.outbox.clear()

    def deliver():
        nonlocal queue

        rng.shuffle(queue)
        next_queue = []

        for msg in queue:
            src = msg["src"]
            dst = msg["dst"]

            if src in crashed or dst in crashed:
                continue

            if (src in partition) != (dst in partition):
                next_queue.append(msg)
                continue

            # Deterministic duplication.
            if rng.random() < 0.18:
                next_queue.append(dict(msg))

            if rng.random() < 0.10:
                next_queue.append(msg)
                continue

            nodes[dst].receive(msg)

        queue = next_queue

    for step in range(180):
        for n in nodes.values():
            if n.id not in crashed:
                n.tick()

        collect()

        # Repeated deterministic failures.
        if step == 25:
            leaders = [
                n.id for n in nodes.values()
                if n.id not in crashed
                and n.status()["role"] == "leader"
            ]
            if leaders:
                crashed.add(leaders[0])

        if step == 45:
            crashed.clear()

        if step == 70:
            partition = {0, 1}

        if step == 100:
            partition.clear()

        if step == 120:
            crashed.add(2)

        if step == 140:
            crashed.clear()

        deliver()

        # Submit commands periodically to whichever node currently
        # believes it is leader.
        if step in {10, 18, 55, 64, 108, 116, 150, 158}:
            for n in nodes.values():
                if (
                    n.id not in crashed
                    and n.id not in partition
                    and n.status()["role"] == "leader"
                ):
                    n.client(f"cmd-{step}")
                    break

    # Drain the network after all failures heal.
    for _ in range(80):
        for n in nodes.values():
            if n.id not in crashed:
                n.tick()

        collect()
        rng.shuffle(queue)

        for msg in queue:
            if (
                msg["src"] not in crashed
                and msg["dst"] not in crashed
            ):
                nodes[msg["dst"]].receive(msg)

        queue = []

    active = [
        n for n in nodes.values()
        if n.id not in crashed
    ]

    committed = [n.committed() for n in active]

    if not committed:
        raise RuntimeError("adversarial run committed nothing")

    shortest = min(len(x) for x in committed)

    for i in range(shortest):
        values = {x[i] for x in committed}
        if len(values) != 1:
            raise RuntimeError(
                f"committed disagreement at index {i}: {values}"
            )

    for n in active:
        if n.commit_index >= len(n.log):
            raise RuntimeError("invalid commit index")

def main():
    try:
        mod = load_target()
        check_basic_interface(mod)
        run_smoke(mod)
        run_adversarial(mod)

        with open("/logs/verifier/reward.txt", "w") as f:
            f.write("1")

        print("PASS")

    except Exception as e:
        with open("/logs/verifier/reward.txt", "w") as f:
            f.write("0")

        print("FAIL:", repr(e))
        sys.exit(1)

if __name__ == "__main__":
    main()
PY
