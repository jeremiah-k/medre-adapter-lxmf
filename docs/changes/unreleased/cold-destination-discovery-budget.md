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

A caller-abandoned submit is now coordinated over the private pipe: the
parent writes a best-effort `Cancel` frame and keeps the submit fence
until the child settles within the original exchange deadline (otherwise
the worker generation fails closed). The child honors cancellation during
pacing and discovery, before native handoff; a cancellation landing at or
after the synchronous handoff keeps the uncertain-handoff semantics. A
pre-handoff cancellation settles the durable journal retryable under a
distinct `cancelled` reply category. The next outbound message starts its
own exchange deadline only after an abandoned exchange settles. A command
protocol fault also aborts or settles an active Submit before cooperative
SDK teardown, without treating a broken channel as proof of non-submission.

Operator-visible trade-off: a destination that never resolves now holds
each outbound message for up to roughly three minutes before its
pre-handoff failure, instead of ten seconds. A destination whose identity
is already cached skips its own discovery wait entirely, but later outbound submissions
still queue behind an earlier unresolved destination and wait for it to settle. Inbound delivery never waits behind this budget.
