# Runtime ownership during SDK initialization

Reticulum and LXMF constructors install process-global SIGINT and SIGTERM
handlers. The session MUST preserve the enclosing runtime's handlers around
both constructors, restoring them immediately on success or failure. Reusing an
existing Reticulum instance MUST NOT transfer process shutdown authority.

Native atexit registrations and the shared Reticulum lifecycle remain SDK-owned.
Session teardown MUST NOT invoke the shared Reticulum exit handler or shut down
other consumers. Session teardown MAY invoke and unregister its own router atexit
hook; construction does not change registrations. A failed handler snapshot
MUST abort SDK construction with an actionable error. Signal restoration
failures MUST abort the start and be logged.

The pinned constructors require the main thread. Production adapters execute the
session inside an adapter-owned worker process, so its synchronous constructors
and signal handlers cannot block the core event loop or replace MEDRE's host
handlers. The local session preserves its enclosing process's handlers around
construction and remains available for SDK-free fakes and independent peers.

The [native worker contract](native-worker.md) defines message forwarding,
exact-attempt feedback, persistent profile ownership and bounded process cleanup.
An SDK descendant that escapes the owned POSIX process group requires external
operating-system supervision; a process group is not a sandbox.

## Native submission uncertainty

Failures before the native router call MAY use bounded construction retries.
Once handle_outbound has been entered, any raised exception MUST be treated as
an unknown handoff outcome. The adapter MUST NOT automatically resubmit that
attempt or infer a negative recipient confirmation. Operator reconciliation
is required before retrying an uncertain dispatch.

Router teardown MUST remove only announce handlers owned by that router. It
MUST snapshot both flat and aspect-bucketed SDK registries before
deregistration, preserving unrelated routers even when they share a bucket.
The pinned RNS discovery policy accepts verified RNS transport advertisements
from version 1.6.1 onward; the unverified-implementation override MUST NOT
bypass the requirement to advertise transport support.

## Network stamp adoption

RNS owns destination, path-request and link-request stamps. The adapter MUST
NOT suppress their generation or enforcement, lower the native target or copy
stamp material into the application profile. `stamp_cost` advertises an LXMF
message stamp cost, not a network stamp target. Integer values are 0..99;
0 leaves the message cost unset. It does not disable RNS stamps. The existing
router message-stamp enforcement policy is unchanged. The native stamp format
and cost scale have changed; operators must reassess their message cost policy
rather than assume the previous numeric value preserves the previous work.

For a discoverable interface on a non-routing Reticulum instance the operator
MUST set `static_transport_identity = Yes` in the native `[reticulum]` section.
The adapter MUST NOT edit a shared or operator-owned Reticulum configuration,
turn on routing or provision a replacement transport identity.

Local worker readiness remains bounded and means only that the local router
and endpoint have been initialized. If automatic announces are enabled, the
session requests one immediately and then at its configured interval. RNS may
queue the request for destination stamp generation or defer emission. The legacy
`announces_sent` counter counts calls returning without a synchronous error,
not emissions. `destination_stamp_state` reports only the local SDK evidence:
`missing`, `available`, `disabled`, or `unknown`. Missing does not establish
that work is running; available does not establish persistence or observation by
another peer. A stopped or unresponsive worker reports unknown. Health checks
do not send traffic or generate stamps. Fractional operator-configured
destination targets are compared against the configured value without the
SDK's fixed-point quantization, so they classify conservatively until a
stamp meets the configured target. The native announce queue deduplicates
only queued entries: an upgrade still being mined can be re-enqueued by a
later announce request, and a full queue drops entries silently. Both
behaviors are inherited from the SDK's own missing-stamp path.

The SDK validates and persists destination stamps under the selected Reticulum
profile's `storage/stamps`. A fresh destination (or missing/invalid cache)
may need substantial CPU time before its first announce. Preserve that network
profile across restarts. The application stopped snapshot deliberately does not
own the network cache; restoring to a new or empty Reticulum profile is a cold
announce, not a warm recovery. Keep separate finite cold-announce and warm
recovery qualification budgets, recording actual matching peer observations.
