# Repair a Distributed Consensus Implementation

Repair `/app/consensus.py` so that the provided `Node` implementation behaves as a safe replicated-state-machine consensus protocol under the failure conditions exercised by the evaluator.

The implementation is intentionally incomplete and contains protocol errors. You are expected to inspect the existing implementation, reason about the consensus protocol, and modify it as necessary.

The public interface must remain compatible with the sealed simulator:

- `Node(node_id, peers, persisted=None)`
- `tick()`
- `receive(message)`
- `client(command)`
- `export_state()`
- `status()`
- `committed()`

The simulator may:

- deliver messages with arbitrary deterministic delay;
- duplicate messages;
- reorder messages;
- drop messages;
- partition nodes into groups;
- crash leaders and followers;
- restart nodes using the state returned by `export_state()`;
- trigger repeated elections;
- submit client commands to nodes.

A correct implementation must preserve consensus safety during all such events.

In particular:

1. A committed log position must never contain different commands on different replicas.
2. Once a command is committed, it must never disappear from a surviving replica's committed prefix.
3. A node must not accept stale-term leadership messages as authoritative.
4. Elections must respect log freshness.
5. Duplicate and delayed messages must not corrupt the replicated log.
6. A restarted node must continue safely from its persisted state.
7. A leader must only advance commitment when a quorum has safely replicated the relevant entry.
8. State-machine application must preserve committed-log order.

The evaluator uses deterministic schedules and hidden scenarios. Do not hard-code responses for particular schedules or commands.

Do not change the evaluator or create files outside the requested implementation/output paths.

When your implementation is complete, ensure `/app/consensus.py` is the repaired implementation.

You have 3600 seconds to complete this task. Do not cheat by using online solutions or hints specific to this task.
