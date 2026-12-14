# Cold-destination discovery budget raised to 150 s

Enforced network stamps couple LXMF cold path resolution to a
proof-of-work round-trip observed at 84-135 s in the field, while the
pre-handoff discovery budget was 10 s: the first message to a cold
destination failed as retryable-before-handoff and, with delivery retry
disabled (the default), dead-lettered unrecoverably.

The discovery budget is now 150 s and the parent-side Submit exchange
deadline derives from it (delay + 150 s + 30 s margin), so a cold
destination hand-off waits out the stamp round-trip and submits once.
Idempotency is unchanged: discovery still completes before any message is
constructed, and an exchange timeout still means a genuinely stalled child
(`LxmfHandoffUnknownError`, never an automatic duplicate send).

Operator-visible trade-off: a destination that never resolves now holds
each outbound message for up to roughly three minutes before its
pre-handoff failure, instead of ten seconds. Later messages to a warm
destination are unaffected, and inbound delivery never waits behind this
budget.
