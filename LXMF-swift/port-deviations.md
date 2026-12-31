# LXMF-swift port deviations

All logic in this swift port mirrors `../LXMF/LXMF/` (python reference).
Any deviation from the python reference must be documented here with the
file:line, the python reference site, and the reason.

## Active deviations

### `LXStamper.generateStampSync` — pre-fed SHA256 digest (perf-equivalent rewrite)

**Site:** `Sources/LXMFSwift/Protocol/LXStamper.swift` — `generateStampSync`
inner loop, `SHA256_PrimedDigest` helper alongside it.

**Python reference:** `LXMF/LXStamper.py:160-165` — `job_simple`'s `sv()`:

```python
def sv(s, c, w):
    target = 0b1<<256-c; m = w+s
    result = RNS.Identity.full_hash(m)
    if int.from_bytes(result, byteorder="big") > target: return False
    else:                                                return True
```

Python rebuilds `m = w+s` (workblock + stamp) and SHA256-hashes the whole
thing on every attempt. At cost=16 with the 1000-round PN workblock
(~256 KB), that's ~65k * full-SHA-of-256KB on the inner loop — multi-
minute on phones, single-second on dev boxes. Python tolerates the
cost because `multiprocessing.Process` spreads it across cores
(`job_linux`).

**Swift change:** pre-feed the workblock into a single `SHA256` context
(`SHA256_PrimedDigest`) once. Each attempt clones the in-progress digest
state, finalizes with the stamp suffix, and reads the 32-byte hash.
Output is byte-for-byte identical to `SHA256.hash(workblock + stamp)`.

**Reason:** Category (a) — language/runtime perf. The hash semantics
are unchanged (CryptoKit's `SHA256` is the same SHA-256 specified by
RFC 6234 that python's `RNS.Identity.full_hash` calls). What changed is
*how the swift inner loop computes that hash* — the algorithm is
identical, the byte buffer allocation pattern is not.

Mirrors the kotlin port's reticulum-kt#66 fix, which dropped cost=16
stamp gen from ~21s to ~400ms on phones with the same approach.

### `LXStamper.generateStampParallel` — concurrent worker variant (language-equivalent of `job_linux`)

**Site:** `Sources/LXMFSwift/Protocol/LXStamper.swift` — `generateStampParallel`,
`StampResultBox` shared-state container.

**Python reference:** `LXMF/LXStamper.py:179-258` — `job_linux` spawns N
`multiprocessing.Process` workers that each run the inner `sv()` loop on
its own RNG, racing to find a valid stamp. First worker to find one
publishes via `result_queue` and sets `stop_event`; others see the event
and exit. Python uses `cores if cores <= 12 else int(cores/2)`.

**Swift change:** uses `withTaskGroup(of: Int.self)` to spawn
`min(8, ProcessInfo.processInfo.activeProcessorCount)` worker tasks at
`.userInitiated` priority. Each task owns its own primed digest + RNG
(via `SecRandomCopyBytes`). `StampResultBox` is the swift
`stop_event + result_queue` — first writer wins, sets a flag; other
tasks check the flag at the top of each iteration and exit.

**Reason:** Category (a) — language/runtime accommodation. Swift on iOS
cannot use `multiprocessing` (no `fork()`, no IPC across processes from
inside an app sandbox). Swift Concurrency's `TaskGroup` is the standard
language-level equivalent and runs on the cooperative thread pool.
Worker count is capped at 8 because the python upstream caps at
`cores/2` for >12-core systems and we mirror that floor; modern A-series
SoCs have 4-8 performance cores and capping at 8 prevents thrash.

Algorithm + termination semantics are identical to `job_linux`:
- Each worker independently generates random 32-byte stamps until valid
- First valid stamp wins
- Other workers exit on next iteration
- Total rounds across all workers is summed and returned

The `job_simple` synchronous path (`generateStampSync`) is preserved
unchanged for callers that prefer single-threaded determinism (tests,
bridges) — also mirrors python's fall-back behavior on platforms
without multiprocessing.

### `processOutbound` optimistic queue removal + `handleOutboundResourceFailed` re-enqueue

*The loop itself changed in December 2026: see "Several recipients are tried at
once". `indicesToRemove` below is now `leaveQueue(_:)`; what leaves the queue,
and when, is as described here.*

**Site:** `Sources/LXMFSwift/Router/LXMRouter.swift` — `processOutbound`
(the `indicesToRemove.insert(i)` immediately after `sendOpportunistic`
/ `sendDirect` / `sendPropagated` returns) and
`handleOutboundResourceFailed` (the `pendingOutbound.append(msg)`
re-enqueue at the bottom).

**Python reference:** `LXMF/LXMF/LXMRouter.py:2513-2562` —
`process_outbound` is a STATE-DRIVEN loop. It iterates
`self.pending_outbound` on every tick and only `pending_outbound.remove(...)`s
when `lxmessage.state` is truly terminal: `DELIVERED` (line 2519),
`SENT` for PROPAGATED (line 2544), `CANCELLED` (line 2548), or
`REJECTED` (line 2554). For any other state — including the
intermediate `OUTBOUND` that `__resource_concluded` sets after a
failed resource transfer (LXMessage.py:600) — the message stays in
`pending_outbound` and the next `process_outbound` tick re-attempts.
The retry path naturally re-uses the same LXMessage object.

**Swift change:** the swift port removes from `pendingOutbound` via
`indicesToRemove` immediately after the per-method send function
returns successfully, regardless of whether the resulting state is
truly terminal or merely in-flight (e.g. `.sending` for a
resource-path PROPAGATED whose RESOURCE_PRF hasn't arrived). For
async failures discovered after this optimistic removal — most
prominently a resource transfer concluding in a non-`.complete`
state — `handleOutboundResourceFailed` now re-appends the message
to `pendingOutbound` and kicks `processOutbound` so the retry path
fires. The DB row's state is updated first so the re-loaded
LXMessage reflects `.outbound` (mirroring python's in-place state
transition on a still-queued message).

**Reason:** Category (a) — the broader optimistic-remove design
predates this PR (`indicesToRemove` is used to batch removals at the
end of each `processOutbound` iteration so we don't mutate the array
while iterating, which is harder in swift than python). Aligning
fully with python's state-driven keep-in-queue model would require
restructuring `processOutbound` to never call `indicesToRemove.insert`
unless the message hit a terminal state. That's a bigger refactor.
The `handleOutboundResourceFailed` re-enqueue is the targeted patch
that restores python's observable retry behavior for failed resource
transfers — the specific case greptile review flagged as silently
dropping messages on PR #7. Other in-flight async failures (link
timeout before any callback fires, send throws inside the per-method
function) are already handled by the existing throw/catch path in
`processOutbound` that schedules a `nextDeliveryAttempt` retry.

**Re-sync note:** the right long-term fix is restructuring
`processOutbound` to mirror python's lifecycle — only remove from
`pendingOutbound` on DELIVERED / SENT(PROPAGATED) / REJECTED /
CANCELLED. When that lands, both the `indicesToRemove` machinery and
the `handleOutboundResourceFailed` re-enqueue can be deleted; the
state-driven loop will handle resource-failure retries naturally.

**Sub-deviation (PROPAGATED resource path DB write, PR #7 round 2):**
The in-flight DB write for a PROPAGATED+RESOURCE message (immediately
after `sendPropagated` returns with `message.state == .sending`)
persists `state = .outbound` (not the in-memory `.sending`) and writes
the FULL message record via `saveMessage`, not the state column alone
via `updateMessageState`.

  - `.outbound` over `.sending` — `loadPendingOutbound()`
    (`LXMFDatabase.swift:459-468`) filters strictly on
    `state == .outbound`. Persisting `.sending` would make a
    crash-during-in-flight message invisible to the restart queue.
    `.outbound` is the safe fallback: on restart the message is
    re-enqueued and re-attempted; in steady state the resource
    callbacks (`handlePropagationAccepted` → `.sent`,
    `handleOutboundResourceFailed` → `.outbound`/`.rejected`/`.cancelled`)
    overwrite this with the real terminal state.
  - `saveMessage` over `updateMessageState` — the optimistic removal
    from `pendingOutbound` happens BEFORE `persistPendingState`'s
    full-record save, so without a full-record write here the DB
    misses the just-incremented `deliveryAttempts`. The resource-
    failure re-enqueue (`handleOutboundResourceFailed` reloads
    via `database.getMessage`) would otherwise see stale
    `deliveryAttempts = 0` and grant unlimited retries, defeating
    `MAX_DELIVERY_ATTEMPTS`.

Python has no analog because python doesn't persist `pending_outbound`
to disk at all. This sub-deviation is purely the swift port's
crash-recovery semantics. The re-sync note above still applies — once
the long-term refactor lands, this entire DB-write block goes away
(the message stays in `pendingOutbound`, `persistPendingState` covers
durability, and the callbacks just mutate in-memory state).

**Sub-deviation (PROPAGATED resource path DB write ORDERING, PR #7
round 3):** The in-flight `.outbound` write in `processOutbound`'s
PROPAGATED+RESOURCE branch AND the matching `.sent` write in
`handlePropagationAccepted` are both `await`-ed inside the actor
(NOT `Task.detached`). The actor's serial mailbox is the
ordering primitive — without it, the two `Task.detached` writes
would land on the global executor in indeterminate order, and a
fast RESOURCE_PRF (where `handlePropagationAccepted` is queued
before `processOutbound`'s `.outbound` write has even started)
could see its `.sent` write clobbered by a late-landing
`.outbound`, leaving a successfully-propagated message marked
`.outbound` for re-send on next launch.

Python has no analog because (a) python has no DB writes here at
all, (b) python's `process_outbound` is a single-threaded loop
with no async callbacks landing on a separate executor. The
actor-serialized `await` is the swift-runtime equivalent of
python's "the next process_outbound tick will see the in-memory
state mutation that just happened". Category (a) — language/
runtime needs.

**Re-sync note (concurrency):** if the longer-term refactor (above)
lands and `pendingOutbound` becomes the single source of truth
with `persistPendingState` covering durability, the explicit
per-write `await`s can collapse back to a single batched flush.
Until then, leave both writes awaited.

**Sub-deviation (`pendingPropagationSends` + `pendingPropagationRejections`
side-channel for `ERROR_INVALID_STAMP`, PR #7 round 4):** the
swift port maintains two router-side data structures —
`pendingPropagationSends: [Data]` (FIFO of in-flight prop-send
message hashes) and `pendingPropagationRejections: Set<Data>`
(hashes that received an `ERROR_INVALID_STAMP` signal while in
flight) — that have no python analog.

**Python reference:** `LXMF/LXMRouter.py:2498-2511` —
`propagation_transfer_signalling_packet`:

```python
if signal == LXMPeer.ERROR_INVALID_STAMP:
    if hasattr(packet, "link") and hasattr(packet.link, "for_lxmessage"):
        lxm = packet.link.for_lxmessage   # link → LXMessage back-pointer
        self.cancel_outbound(lxm.message_id, cancel_state=LXMessage.REJECTED)
```

Python attaches the in-flight LXMessage to the `RNS.Link` as
`link.for_lxmessage` before sending. The signal handler reads the
LXMessage directly off `packet.link.for_lxmessage` — O(1) lookup,
no scan, no race. The mutated `LXMessage.state` is observed by
the next `process_outbound` tick (because the LXMessage object
in `pending_outbound` IS the same object the link points to).

**Swift port reality:** reticulum-swift's `Link` has no
`for_lxmessage` (or equivalent) back-pointer to LXMF-side state.
Adding one would require an upstream reticulum-swift API change.
Additionally, the swift port's `processOutbound` operates on a
`var msg = pendingOutbound[i]` COPY and writes back only after the
per-method send returns; during that window
`pendingOutbound[i].state` is still `.outbound`, NOT `.sending`,
so a "scan pendingOutbound for state==.sending" approach (which
LXMF-swift originally used) is structurally dead code: the scan
never matches in the small-packet path because the in-array state
hasn't transitioned, and the scan never matches in the resource
path because the slot is already removed by `indicesToRemove`
before the async signal arrives.

**Swift change:** two router-side fields tracking in-flight
prop-sends by message HASH (stable across async boundaries),
populated at the top of `sendPropagated` (before any `await`) and
drained on success / timeout / signal:

  - `pendingPropagationSends: [Data]` — FIFO queue. The most-
    recent push is the most-recent in-flight send, which is the
    one a single arriving `ERROR_INVALID_STAMP` signal almost
    certainly refers to (the PN can't multiplex per-message
    signaling without the message_id in the payload, which python
    doesn't include).
  - `pendingPropagationRejections: Set<Data>` — populated by the
    signal handler, consulted by `sendPropagated`'s small-packet
    branch after `waitForPacketProof` returns. If the in-flight
    message's hash was added to the rejections set during the
    proof-wait window, sendPropagated overrides the normal
    `.sent` / `.outbound` outcome with `.rejected` and throws.

Together they restore python's `cancel_outbound(cancel_state=
REJECTED)` semantics: the signal handler updates DB state +
notifies the delegate immediately; sendPropagated's caller
sees the rejection on return AND a late-arriving proof (race
case where the PN both rejects the stamp and delivers the
message) is correctly classified as `.rejected` rather than
`.sent`.

**Reason:** Category (a) — language/runtime accommodation for
the missing reticulum-swift Link back-pointer plus swift's
copy-modify-writeback queue pattern. Python's mechanism doesn't
port directly. The pair of side-channel fields is the smallest
correct alternative.

**Residual risk (acknowledged):** the FIFO is GLOBAL (one queue
across all propagation node links). Two propagated messages in
flight in the same `processOutbound` pass, combined with a
stamp-rejection signal arriving >15s late (after the first
message's `waitForPacketProof` timeout drained its hash) can
mis-attribute the signal to the second message. Greptile-iterator
round 7 surfaced this on 2026-05-10; expert-lxmf REJECTED the
in-line mitigation as over-engineering for a low-exposure
residual risk. Real fix tracked as follow-up.

**Re-sync note:**
  - Lower-cost swift-side fix (preferred, no upstream blocker):
    scope the FIFO per-link by keying on `propagationLinks`
    nodeHash. The signal handler already receives the packet
    callback on a specific link; threading nodeHash through the
    handler signature lets us pop only from THAT link's FIFO.
    Reduces the mis-attribution window to "two messages in
    flight to the SAME PN simultaneously."
  - Full python parity (blocked upstream): if reticulum-swift
    gains a public `Link.userInfo` / `Link.attachedObject` hook,
    both fields can collapse into a single direct lookup,
    mirroring python's `link.for_lxmessage` exactly. Until
    then the global FIFO + rejections set is the
    path-of-least-divergence in this PR's scope.

**Sub-deviation (`pendingPropagationRejections` short-circuit in
`handleOutboundResourceFailed`, PR #7 round 5):** when the
propagation node sends `ERROR_INVALID_STAMP` mid-resource-upload,
the signal handler sets `.rejected` synchronously, then the
resource transfer concludes with `.failed` (the PN tore down the
link). `handleOutboundResourceFailed`'s default propagation
branch would overwrite the DB row with `.outbound` and re-enqueue
the message for retry — which is wrong, because the stamp config
is config-driven and the same rejection will repeat for every
retry until `MAX_DELIVERY_ATTEMPTS`, each time firing
`didFailMessage` and spamming any UI listener.

The new short-circuit (`Sources/LXMFSwift/Router/LXMRouter.swift`,
inside `handleOutboundResourceFailed` at the
`else if wasPropagation && pendingPropagationRejections.contains(messageHash)`
branch) routes the conclusion through the terminal path with
`newState = .rejected` (preserving the signal handler's DB write)
AND suppresses the duplicate delegate notify in the terminal
block (the signal handler already fired
`didFailMessage(.stampValidationFailed)`, which is more accurate
than the resource-failure path's
`"resource transfer rejected by peer"` reason).

**Python reference:** `LXMF/LXMessage.py:603-609` —
```
def __propagation_resource_concluded(self, resource):
    if resource.status == RNS.Resource.COMPLETE:
        self.__mark_propagated()
    else:
        if self.state != LXMessage.CANCELLED:
            resource.link.teardown()
            self.state = LXMessage.OUTBOUND
```

Python's guard checks `state != CANCELLED`, not `!= REJECTED` —
which means python's resource conclusion DOES overwrite REJECTED
with OUTBOUND when called after `cancel_outbound(REJECTED)`. The
reason python doesn't observe a retry-spam bug from this is
that python's `pending_outbound` removal happens through a
different mechanism: when the next `process_outbound` tick sees
`state == REJECTED` (LXMRouter.py:2552-2556) it removes the
LXMessage from the queue and fires the failed callback. By the
time the resource callback fires (post-teardown, async), the
LXMessage is no longer in `pending_outbound`; the late
`state = OUTBOUND` assignment lands on a dangling object
reference and is a no-op.

**Swift port has no such detachment.**
`handleOutboundResourceFailed` is the swift accommodation that
**reloads the message from the DB and re-appends to
`pendingOutbound`** (documented under "processOutbound
optimistic queue removal + handleOutboundResourceFailed
re-enqueue" earlier in this file). That swift-specific reload
turns python's harmless late assignment into an actively
harmful retry loop, which this sub-deviation prevents.

**Reason:** Category (a) — language/runtime accommodation
required because swift's DB-driven re-enqueue mechanism makes
visible what python's reference-detachment hides. The
`pendingPropagationRejections` check restores observable
end-of-line semantics for stamp-rejected propagated resources,
matching what python's user-visible behavior is (one failure
notification, no retry spam).

**Re-sync note:** if the long-term refactor of `processOutbound`
to a python-style state-driven keep-in-queue model (see the
"Re-sync note" under "processOutbound optimistic queue removal"
above) lands, the swift-specific re-enqueue path goes away and
this sub-deviation can be deleted along with it.

**Sub-deviation (DIRECT resource path DB write + ordering parity,
PR #7 round 6):** Greptile (4/5 confidence) flagged that the
DIRECT branch in `processOutbound` was writing `.sent` via
`Task.detached` immediately after `sendDirect` returned, without
the guarded `saveMessage(.outbound)` pattern the PROPAGATED
branch gained earlier in this PR. The same crash-recovery gap
greptile previously identified for PROPAGATED applied verbatim:
a large DIRECT resource transfer that crashes between
`sendDirect` returning and the resource conclusion firing left
the DB at `.sent` with no re-enqueue path on restart.

Fix applies the same three changes to the DIRECT path:

  1. `sendDirect` (`LXMRouter+Delivery.swift`) leaves
     `message.state = .sending` for the resource path (small-
     packet still sets `.sent` because the packet has already
     been transmitted). This matches python `LXMessage.send`
     (LXMessage.py:498-512) — `__as_packet().send()` is followed
     by `state = SENT` immediately; `__as_resource().advertise()`
     leaves state alone for the resource callback to update.
  2. `processOutbound` DIRECT case (`LXMRouter.swift`)
     branches on `snapshot.state == .sending`:
     resource → `saveMessage(.outbound)` (full record, carries
     `deliveryAttempts`); small-packet → `updateMessageState(.sent)`
     (state column only). Both awaited inside the actor.
  3. `handleDeliveryProofReceived` (`LXMRouter.swift`) is now
     `async` and `await`s its DB write of `.delivered`, so the
     actor mailbox serializes the `.outbound`→`.delivered`
     transition. Without this, a fast RESOURCE_PRF could land
     `.delivered` via `Task.detached` before `processOutbound`'s
     `.outbound` write, leaving the message marked `.outbound`
     for a duplicate re-send.

**Python reference:** `LXMessage.py:498-512` (`send`), :556-566
(`__mark_delivered`), :592-601 (`__resource_concluded`). Python's
DIRECT resource conclusion writes `state = DELIVERED` on COMPLETE
and `state = REJECTED`/`OUTBOUND` on failure; swift now mirrors
the COMPLETE branch with an awaited DB write and the failure
branches via `handleOutboundResourceFailed` (already wired).

**Reason:** Category (a) — same actor-isolation + DB-persistence
accommodation the PROPAGATED branch needed (since python doesn't
persist `pending_outbound` at all, the DB row is purely a
swift-port concern). The fix brings DIRECT into parity with the
PROPAGATED treatment that landed earlier in this PR.

**Re-sync note:** absorbed by the same long-term refactor — when
`processOutbound` moves to a python-style state-driven loop, the
in-flight `.outbound` DB write goes away and the resource
callbacks just mutate in-memory state.

### `lxmfDelivery` — broadcast-echo-only self-echo gate

**Site:** `Sources/LXMFSwift/Router/LXMRouter.swift` — `lxmfDelivery(_:method:)`,
the `if sourceHash == localDeliveryHash && destinationHash != localDeliveryHash && method != .propagated` block.

**Python reference:** `LXMF/LXMF/LXMRouter.py` — there is **no** equivalent
self-echo gate anywhere in `lxmf_delivery`/`handle_outbound_completed`.
Python relies on the duplicate-hash check (`message.hash` lookup against
the local delivery store) to drop messages it has already seen, including
self-echoed ones.

**Swift change:** the swift port silently drops inbound messages whose
`sourceHash` equals the local LXMF delivery hash AND whose `destinationHash`
is NOT the local delivery hash AND whose method is not `.propagated`.
This is a doubly-narrowed form of the original 2026-02-05 fix
(commit `9992795` "fix(lxmf): prevent relay self-echo from overwriting
outbound messages").

The narrowing was applied iteratively as the iOS smoke pipeline
started exercising legitimate self-loop cases:

  1. **Original (2026-02-05)** — `sourceHash == localDeliveryHash`
     unconditionally rejected. Broke `propagated_bidirectional` smoke
     scenario (phone uploads to PN, syncs it back, gate rejected the
     sync delivery as self-echo).
  2. **First narrowing (2026-05-10 morning)** — added `&& method != .propagated`.
     Fixed propagated; still broke `direct_bidirectional` and
     `opp_bidirectional` (phone sends to its own destination over a
     link or single packet — TCP relay echoes the packet back, and
     the gate rejected it as self-echo even though the message was
     legitimately addressed to us).
  3. **Second narrowing (2026-05-10 afternoon)** — added
     `&& destinationHash != localDeliveryHash`. Now the gate only
     fires when the source is us AND the destination is someone
     else AND the method is non-propagated, which is exactly the
     TCP-relay-broadcast-of-our-outbound case.

**Reason:** Category (a) — language/runtime accommodation. Specifically:
swift's `Database` layer (`LXMFDatabase` SQLite store) treats hash as a
PRIMARY KEY; an inbound write of an already-stored outbound message
flips the row's `incoming` flag and overwrites `conversation_hash`,
which python's database (filesystem-of-pickles in
`storage_path/messagestore`) does not do because it doesn't have a
"row" with mutable state — each message is its own file.

The TCP-relay broadcast path (which pumps every outbound packet back
to the sender on the same TCPInterface — see `RNS.TCPInterface`) is
the failure mode that triggered the original gate. That path uses
`.direct`/`.opportunistic`, never `.propagated` (propagation goes via
the propagation-node link, not the broadcast bus). Excluding
`.propagated` from the gate restores the python behavior for the
sync-pull path while preserving the swift-DB-specific safety on the
broadcast path.

**Re-sync note:** if upstream python LXMF gains its own equivalent
gate (or if swift's `LXMFDatabase` is reworked so that a duplicate
hash insert is a true noop / error rather than an overwrite), this
deviation should be revisited and possibly removed.

## Resolved deviations

(none yet — this file was created during the iOS smoke-pipeline
work on 2026-05-10 to document the Stamper perf rewrite. Future
re-syncs should append entries here when introducing language-driven
or perf-driven divergences.)

## Stamp cost: bounded on parse, and refused outright by the stamper

Python bounds an inbound stamp cost in `LXMRouter.set_inbound_stamp_cost` —
`1 <= stamp_cost < 255`, returning False otherwise — but applies no bound where
an *outbound* cost is read from a peer's announce, because
`stamp_cost_from_app_data` is only ever called for delivery announces and the
value is only ever spent after that filtering.

This port has no aspect to filter on: `NodeService`'s announce pump calls
`cacheStampCost` for every announce it hears. So the bound is applied at the
parse instead, and the propagation-node shape is refused there as well.

Two things made that necessary rather than tidy:

* Element [1] of a delivery announce is the stamp cost. Element [1] of a
  **propagation-node** announce is the timebase — `announceAppData` packs
  `.uint(UInt64(now.timeIntervalSince1970))` there, about 1.79 billion. Parsed
  as a cost and then spent, that is a proof-of-work target no digest can meet.
* `countLeadingZeroBits` returns at most 256 for a SHA-256 digest, so any cost
  of 256 or more is unsatisfiable and `generateStampParallel`'s
  `while !found.isSet()` loop cannot terminate. Its workers never suspend, so
  they hold every thread of the Swift cooperative pool and starve the announce
  pump, the interface read loops and every `Task.sleep` continuation with them.

So the divergences are: **this port bounds an outbound cost to `1..<255` at the
parse, refuses to read a cost out of a propagation-node announce at all, and
`LXStamper.generateStampParallel` returns an empty stamp rather than attempting
a cost of 256 or more.** Python reaches the same place by construction; this
port has to say so explicitly. The stamper also now observes cancellation, which
it did not.

Covered by `StampCostTests`, proven to bite by reverting each guard.

## Link establishment: budget scales with hops, one attempt per peer per pass

Two divergences from Python, both of which made a single unreachable peer
expensive enough to stall the whole outbox.

**The timeout was flat.** `LINK_ESTABLISHMENT_TIMEOUT` was 30 s for every link,
and the comment above it cited `ESTABLISHMENT_TIMEOUT_PER_HOP = 6` — the very
constant the real formula is built from. Python computes it per link
(`RNS/Link.py:282-283`):

    establishment_timeout  = get_first_hop_timeout(destination.hash)
    establishment_timeout += ESTABLISHMENT_TIMEOUT_PER_HOP * max(1, hops_to(dest))

`LXMFConstants.linkEstablishmentTimeout(hops:)` now does the same, with
`DEFAULT_PER_HOP_TIMEOUT` (6, `RNS/Reticulum.py:142`) as the first-hop term —
which is what `get_first_hop_timeout` itself returns when no path is known, and
the interface bitrate Python can otherwise use is not plumbed to this layer.

Flat was wrong in both directions: 30 s for a one-hop BLE peer in the same room
where Python waits 12, and a cut-off at 30 s on an eight-hop path where Python
allows 54.

**Every message paid its own establishment.** Python stores one link per
destination (`LXMF/LXMRouter.py:2832`, `self.direct_links[hash] = RNS.Link(...)`),
so N messages to one peer share a single attempt, and a pass costs one
establishment per *peer*. This port removes the link from `deliveryLinks` when
`waitForLinkActive` throws, so each message to that peer started a fresh one and
paid the full timeout again. Six queued messages to one unreachable peer meant
six waits inside a single-flight serial pass — 180 s during which every kick
returned at the reentrancy guard leaving no trace at all.

`processOutbound` now remembers, for the duration of a pass, which destinations
have already failed link establishment, and defers their siblings instead of
re-paying. That restores Python's cost. It is *not* Python's design: Python never
waits inline — it creates the link, attaches `set_link_established_callback`, and
returns immediately (`LXMRouter.py:2830-2834`), with a pending link on the next
pass simply logging "waiting for link to become active" and consuming nothing.
Removing the inline wait entirely is the real fix and wants device testing; this
removes the multiplication, which is the part that turned one sleeping peer into
a frozen outbox.

Found from a device log: nine messages, eight minutes, no movement, while the
node relayed other people's traffic throughout.

## A failed link transfer and a lost link-packet proof both tear the link down

Two Python behaviours this port had declined, both restored for build 25.

**Resource failure.** `LXMessage.__resource_concluded` tears the link down
before setting OUTBOUND (`LXMessage.py:598-601`, and `:607-609` for
propagation). `handleOutboundResourceFailed` skipped it, trusting the link layer
to notice, with a note to re-add it "if a follow-up bug shows the link sticks
around in a bad state across retries". It did: after a TCP reconnect the link
is dead at the hub but reads `.active` until stale, `getOrEstablishLink` reuses
any `.active` link, and every retry of a build 24 tester's medium photo went
back into it. The handler now takes the resource's link and closes it on any
retryable failure, before the re-enqueue kicks the pump.

**Link-packet proof timeout.** `LXMessage.send()` sets
`receipt.set_timeout_callback(__link_packet_timed_out)` on a small DIRECT
packet (`LXMessage.py:483`), which tears the link down and sets OUTBOUND
(`:616-621`). The transport's proof callbacks here have no timeout — unanswered
ones are silently culled after 300 s — so such a message stayed at "Sent"
forever. `armLinkPacketTimeout` / `linkPacketTimedOut` restore it. Because this
port removes a message from `pendingOutbound` once sent, the router keeps the
sent message (with its attempt count) in `awaitingLinkProof` and re-enqueues
from that, rather than re-saving the row, which would re-run
`updateConversationForMessage` and could move the thread preview backwards.

**Deviation in the timeout itself:** Python's is
`max(rtt × 6, 5 ms)` (`Packet.py:428`, `Link.py:81-82`). The floor here is 5 s.
An RTT of zero is what `Link.rtt` holds until measured, and 5 ms after it would
tear down a working link; and a phone on cellular sees RTT swings that make six
of one sample a hair trigger. Retrying is on the same `PATH_REQUEST_WAIT` spacing
as a failed resource.

## Group messages do not write one-to-one conversation summaries

Python's LXMF has no conversation table — summaries are an application concern
there — so this is a divergence from the *port's* own behaviour rather than from
the reference, recorded here because it lives in the vendored tree.

Hail's groups are an app-level fan-out: one ordinary LXMF message per member,
tagged with `FIELD_GROUP` (0x0B, reserved at `LXMF/LXMF.py:18` and implemented by
no Python client). The router persists every message it sends or accepts, which
is what lets a queued leg survive a relaunch, and `saveMessage` updated the
member's conversation row from each one. So a group greeting became the preview
and timestamp of every member's one-to-one thread, and an incoming leg counted as
unread there. A build 24 tester saw exactly that.

`updateConversationForMessage` now leaves an existing row alone for a message
carrying `FIELD_GROUP` (`LXMessage.isGroupMessage`), and when there is no row —
the messages table's foreign key needs one — inserts it with timestamp 0 and no
preview. The app hides such a row; `ensureConversation` stamps it "now" when
somebody deliberately starts a conversation with that member. Migration
`v9_group_messages_leave_conversation_summaries` rebuilds, once, any summary a
group leg had already overwritten, from the newest message that belongs there.

`FIELD_GROUP` was added to `LXMessage`'s field constants for this. Nothing else
about storage changed: the legs are still saved in full, and reading them back
out of one-to-one history is the app's job (`HailKit/.../GroupCopies.swift`).

Covered by `GroupThreadIsolationTests` in `HailKit/Tests/`, proven to bite by
disabling the branch and, separately, the migration.

**Second deviation, from review:** Python tears the link down on a lost
link-packet proof unconditionally. Here the link is kept, and only the message
retried, if anything has arrived on it since the packet left
(`Link.lastInboundAt`). The case the timeout exists for — a link the hub has
forgotten — carries nothing at all and is still torn down. The case it must not
break is a healthy LoRa link whose proof is queued on the radio behind a
photo's parts: closing that fails the photo, which restarts from its first part.
The timer also starts after the send returns rather than before it, so a slow
Bluetooth write to a queueing radio is not counted against the proof.

## A delivery link that fails asks for the path again

Python acts on a link that never came up twice: the transport expires the path
on a non-relaying node (`Transport.py:699-716`) and LXMF requests a new one
(`LXMRouter.py:2800-2802`); a link that closed after coming up also triggers a
path request (`:2797-2799`). In this port the expiry lives in the transport's
`cleanupLinks`, which only a relaying node's retransmission loop runs, and LXMF
requested nothing — so a client kept dialling a dead route until its attempts
ran out. That was survivable while every launch began with an empty table and
is not with a restored one. `getOrEstablishLink` now expires the path (when not
relaying) and requests a new one when establishment fails, and requests one when
it finds a cached link closed. Covered by `DeadRouteRediscoveryTests`, which goes
through the real `sendDirect` and takes one establishment budget to run.

## A ceiling on unattended proof of work, and where the work runs

Python has no limit on what a sender will pay: `handle_outbound` takes the cost
from the peer's announce (`LXMRouter.py:1822-1826`) and `LXStamper` works until
it is met. The only bounds it states are `1 <= cost < 255` for a cost being set
(`set_inbound_stamp_cost`) and `MAX_PEERING_COST = 26` between propagation
nodes. Its defaults are 12 for an inbox in the lxmd example config, 16 for a
propagation node (`PROPAGATION_COST`, minimum 13) and 18 to peer.

Here a cost above `LXStamper.MAX_UNATTENDED_COST` (24) fails the message in
`handleOutbound` and `sendPropagated` with `LXMFError.stampCostTooHigh`, before
any work is done. A cost is a stranger's say-so, each step doubles the work, and
`NodeService.answerCommands` sends replies with nobody asking the owner.

Measured on an M3 Pro (debug build, 2 Oct 2026, the machine heavily loaded, so
in CPU time): about 950,000 attempts per CPU-second on one thread, and 550,000
to 770,000 per CPU-second across the workers. Taking a phone at a third of that
per core with five workers, about 1.0 to 1.3 million attempts a second: cost 24
(16.8 million attempts on average) is 13 to 17 seconds on average and under a
minute nineteen times in twenty; cost 25 averages about half a minute and runs
past a minute about one time in seven; cost 26 averages about a minute. Nothing
was measured on a phone.

Three more changes to `generateStampParallel`, none of which alter a stamp:

- The workers are Dispatch threads at `.utility`, one fewer than the cores (at
  most eight), not a task group. A task group runs on the cooperative pool, the
  workers never suspend, and with one per core nothing else at their priority
  ran until a stamp was found. `StampCeilingTests` holds three unfinishable
  stamps in flight and sends a free message past them.
- The shared "found" flag is read every 256 attempts instead of every one. The
  lock behind it was contended on every round: eight workers produced about
  1.0 to 1.2 million attempts a second in total, the same as one thread.
- Work stops when the calling task is cancelled or the router shuts down
  (`LXMRouter.generateStamp`, Python `LXStamper.cancel_work`). A message cannot
  be cancelled by hash while it is being stamped: it has no row and is not on
  screen until `handleOutbound` returns.

`LXMRouter.unpaidStampCost(for:)` is new: the announced cost unless a ticket
from that peer stands in for it. The app uses it to skip command replies that
would have to be paid for.

The app's own two uses since: a position of a location share is not sent to
somebody asking for more than 20 (`NodeService.highestCostPaidAutomatically`),
because a share pays again for every position, and a group message goes to the
members who ask for the most work last (`GroupService.cheapestFirst`).

## The msgpack decoder refuses deep nesting and counts with no bytes behind them

`decodeValue`, `decodeArray` and `decodeMap` recursed with no limit and reserved
capacity for whatever element count the wire declared. 20,000 nested
one-element arrays (`0x91` repeated) overran the stack (SIGBUS), and
`lxmfDelivery` unpacks before any signature is checked, so anybody could send
it. Python's decoder ends in a caught `RecursionError`, not a crash.

Nesting past 32 levels now throws, and so does an array or map whose declared
count is larger than the bytes remaining (one byte per element at least, two
per map pair). Nothing LXMF sends is more than a few levels deep. Covered by
`MessagePackLimitsTests`; removing the depth limit crashes the test process
with signal 10.

## Tickets and learned stamp costs: what is remembered

- **A delivered ticket is recorded by message hash.** The delivery-proof handler
  looked the message up in `pendingOutbound`, which `processOutbound` has
  already emptied of it, so `noteDelivered` never ran and a ticket rode on every
  message. Python sends one about once a day (`generate_ticket`,
  `TICKET_INTERVAL`; `last_deliveries` is written at `LXMRouter.py:2767`).
  `handleOutbound` now remembers hash -> destination for a message carrying a
  ticket (`ticketCarriers`, at most 64), and the proof handler reads that.
- **A ticket's expiry must be finite and at most twice `TICKET_EXPIRY` away.**
  Python remembers any number. Here an infinite one passed `now < expires`,
  could not be encoded as JSON, and stopped the whole ticket book from saving,
  silently. A failed save is now logged.
- **Learned stamp costs are kept on disk**, in `<database>.stampcosts.json`
  beside the ticket book, as Python keeps `outbound_stamp_costs`
  (`LXMRouter.py:273-283`, `:1295`), with its 45-day expiry applied on load. An
  unchanged cost is rewritten at most once a day. Unlike Python, an announce
  with no cost still leaves a cached cost in place (that was already so).

## Learned stamp costs: capped, expired in memory, written once per burst

Python keeps every announced cost for 45 days, cleans the table only when it
loads (LXMRouter.py:276), and rewrites the whole file on a new thread for
every announce that carries a cost (update_stamp_cost, LXMRouter.py:1027).
Anyone can announce, so a flood grew the table and its file without bound and
cost a full rewrite per announce. This port:

- keeps at most LXMRouter.STAMP_COST_LIMIT (2000) costs, the most recently
  heard, in memory and when loading a file;
- drops costs older than the 45 days whenever a new one is learned, as well
  as on load;
- writes the file a few seconds after a change (stampCostSaveDelay, 5 s),
  once for a burst, and at shutdown.

A cost learned in the last few seconds before the process is killed is lost
and learned again from the next announce; a message sent in between goes
unstamped, as it would before the first announce. Tests:
testAFloodOfAnnouncedCostsCannotGrowTheTableOrItsFile,
testABurstOfAnnouncedCostsIsWrittenOnceAndFlushedOnShutdown.

## A message with nowhere to go waits without spending delivery attempts

**Site:** `Sources/LXMFSwift/Router/LXMRouter.swift`: `carrierAvailable`,
`setCarrierAvailable(_:)`, `connectionCameUp()`, `cancelPending(_:)` and
`cancelPending(to:)`, `pathWaits`, `carrierWaitReported`, `reportedWaiting`,
the clearing in `setDelegate`, and the two checks at the top of the
per-message loop in `processOutbound`, ahead of the attempt increment.

**Python reference:** `LXMF/LXMRouter.py` (1.2.0) `process_outbound`, line 2754.
Python counts a pass towards `MAX_DELIVERY_ATTEMPTS` (line 32) whether or not
anything reached the network: the opportunistic branch does
`delivery_attempts += 1` and then `request_path` when there is no path
(2811-2816), the direct branch does `delivery_attempts += 1` and then
`request_path` when `has_path` is false (2911-2925), and the propagated branch
counts the same way while it has no path to the propagation node. It has no
notion of the node having no interface up. So with no path, or nothing
connected, a message is marked failed after five passes (eight here) without
ever being sent.

**Swift change:**

- *No path is not an attempt.* For a direct message with no path to its
  recipient, or a propagated message with no path to the propagation node,
  the router requests that path (`automated: true`, so the transport's own
  cooldown applies), sets `awaitingPath`, schedules the next look, and does
  not count an attempt. The wait between requests for one message starts at
  `PATH_REQUEST_WAIT` (15 s) and doubles to `MAX_PATH_REQUEST_WAIT` (10
  minutes). A path arriving ends the wait at once, through the existing
  `shouldAttemptDelivery`. A propagated message with no node set still goes to
  the propagated branch, which already waited without counting.
- *An opportunistic message keeps its pathless tries.* Its first
  `MAX_PATHLESS_TRIES - 1` passes go to the opportunistic branch exactly as
  before and each counts as an attempt, as in Python. The uncounted wait takes
  over only at the pass where that branch would have requested the path.
  Note what those tries are in this port: `sendOpportunistic` takes the
  recipient's key from the path entry and throws `destinationNotFound`
  without one (`LXMRouter+Delivery.swift`), so a pathless try puts nothing on
  the air here, where Python broadcasts the packet. That was already so; it is
  not changed by this entry.
- *Nothing to carry it is not an attempt.* `setCarrierAvailable(false)` (and
  the `carrierAvailable:` argument to `init`, default true) makes
  `processOutbound` leave every pending message alone, direct, opportunistic
  and propagated, uncounted, the pathless tries included.
- *A connection coming up is a new chance of a path.* `connectionCameUp()`,
  called by the app whenever any connection reaches connected (the first or
  another), and by `setOutboundPropagationNode` (a new mailbox), clears the
  path waits so every message waiting for a path asks
  again at the next pass. The one-second pump, which runs while anything is
  pending, makes that pass.
- *Cancelling.* `cancelPending(_:)`, `cancelPending(to:)` and
  `cancelPending(where:)` mark pending messages `.cancelled`; the next pass
  removes them through the existing cancelled branch, untried.
  `cancelPending(to:)` leaves group messages (those carrying `FIELD_GROUP`)
  alone: a group's copy to someone belongs to the group. The app calls these
  wherever it deletes outgoing messages, group ones included.
  A cancel can land while a pass is suspended inside another send. So the
  router also keeps the hashes it cancelled (`cancelledHashes`, the newest 500,
  kept after the message leaves the queue because a send in flight finishes
  later) and honours them everywhere a stale copy could undo the cancel: the
  state is put back after every write-back of a copied message
  (`reapplyCancel`); `sendDirect` and `sendPropagated` check it once their
  link is up, before anything is sent (and such a throw is not recorded as a
  link failure for that peer); and nothing writes a cancelled message's row:
  not `persistPendingState` (now awaited, each row checked just before its
  write), not the full-record save after a resource send, not the
  sent/delivered/rejected updates, and a failed resource or a missing link
  proof is not re-queued. A cancel also reaches a message that has left the
  queue but is still in flight (a resource transfer or a proof outstanding),
  and writes `.cancelled` to each cancelled message's row, so a relaunch does
  not restore it (`loadPendingOutbound` restores only `.outbound`). The bound
  of 500 never forgets a hash still queued or in flight. A message already on
  the air when it is cancelled may still arrive; its row does not come back.
- *Reporting.* Waits are reported through the existing `didDeferDelivery`
  callback with the reason `LXMRouter.WAITING_FOR_CONNECTION` (once per
  message per period without a carrier) or `LXMRouter.WAITING_FOR_ROUTE` (at
  each path request), and leaving a wait to make an attempt with
  `LXMRouter.ATTEMPT_STARTED`. `setDelegate` clears the record of carrier
  waits already reported, because a pass that ran before there was a delegate
  (the restored queue's first pass in `init`) told no one. The records are
  dropped when a message leaves the queue.

**Unchanged:** an attempt that does reach the network counts as before and the
message fails at `MAX_DELIVERY_ATTEMPTS`; a path entry that exists but no
longer works is therefore still tried and can fail. `MAX_OUTBOUND_AGE` (24
hours, itself a deviation) is checked before either wait, so a message that
has waited a day fails as it did. Nothing on the wire changes.

**Reason:** the app tells the person "Hail sends it when a route opens",
and the Python behaviour made that false: a message written with no route
turned to "Not Delivered" in about nine minutes. Two earlier attempts to keep
the promise outside the router (holding the message in the app and re-creating
it on release) each introduced a second queue with its own loss and ordering
faults, so the wait lives here, in the one queue there is.

Tests: `WaitingWithoutAttemptsTests`.

## A link that never comes up is evidence the route is stale, not an attempt

**Site:** `LXMRouter.swift`: `dialNeverConnected`, `staleRouteWaits`, the new
`catch where` ahead of the generic `catch` in `processOutbound`, and the
clearing in `connectionCameUp()`; `LXMRouter+Delivery.swift`:
`getOrEstablishLink`.

**Python reference:** `LXMRouter.py` (1.2.0) `process_outbound`, direct branch
(2911-2925 as cited above): every pass that dials counts towards
`MAX_DELIVERY_ATTEMPTS`, and a link that fails is followed by a path request
(2800-2802) and nothing else. A peer that is off therefore fails the message
after five passes (eight here).

**Swift change:** when `getOrEstablishLink` fails because the link never came up
(timed out or closed during establishment), the pass undoes the attempt, holds
the next dial off for 15 s doubling to `MAX_PATH_REQUEST_WAIT` (10 minutes)
per peer, and reports `WAITING_FOR_ROUTE`. The wait resets when a link to the
peer comes up and when a connection does. The existing path expiry and path
request in `getOrEstablishLink` are unchanged.

**Reason:** a route remembered up to seven days, through a hub that still
answers path requests for a peer that has gone, produced a cycle of path, dial
and timeout, each counted. The message failed "Not Delivered" in about nine
minutes for a peer that was only switched off, which the app's own sentence
("Hail sends it when a route opens") contradicts. A dial that never
connected tells us about the route; only an attempt that reached the peer
counts. `MAX_OUTBOUND_AGE` still ends the wait at 24 hours.

**Only the clock ends the wait** (review, 15 Oct): the message is not marked
`awaitingPath`, because a path ends such a wait at once and a hub that keeps
answering for a dead peer would re-dial about every 28 s. The wait is also set
as the peer's `linkBackoff`, so messages queued behind it do not dial in its
place. A connection coming up ends it, and it is forgotten when a link comes
up or the peer's last pending message leaves.

**Not changed:** a link that came up and then failed to carry the message
counts as before. Nothing on the wire changes.

Tests: `StaleRouteTests.testADialThatNeverConnectsIsNotAnAttemptAndTheMessageKeepsWaiting`.

## A send its own connection refused is not an attempt, once the route is gone

Goes with "A route whose interface will not send is dropped" in reticulum-swift's
file. When a direct, single-packet or mailbox send throws before anything left
the device, and the transport has dropped the route, the attempt is undone and
the message waits for the answer to the path request, which ends the wait by
arriving (`WAITING_FOR_ROUTE`). If the next route is refused too, a direct
message that may use the mailbox goes there, and the wait doubles for any other.

A refusal that leaves the route standing means the only connection there is
refused. That still counts, as it did, so the message can still fail. The next
connection to come up makes it due at once, and clears the hold on its peer.

A mailbox link that never comes up is taken out of the table, and its route is
expired and asked for again, as "A link that never comes up" does for a peer. It
still counts as an attempt.

## A dial nobody answered gets one more, over another connection, before the mailbox

**Site:** `LXMRouter.unansweredRoutes`, `hasNewRoute`; `getOrEstablishLink`;
`ReticulumTransport.linkNeverAnswered`.

**Python reference:** LXMF has no fallback of its own. Sideband's
`try_propagation_on_fail` uses the mailbox only after every direct try is spent.

**Swift change:** a link that never came up sent the message to the mailbox at
once, just after its dead route was dropped and another asked for. The answer to
that request had no use. Seen on a phone (#380): a Multipeer connection that
read connected and carried nothing, with Bluetooth to the same device up.

Now, when a different interface is connected, the message waits up to
`PATH_REQUEST_WAIT` (15 s) for a new route and dials it as soon as it arrives.
A route counts as new when it uses another interface or comes from the peer
itself, or from an announce the peer made after the one behind the failed route.
A hub handing back a relayed route over the interface that just failed does not. With no new route by the end of the wait, or none that answers, the
message goes to the mailbox. Messages queued behind it follow the same wait.
There is one such retry per peer until a link or a connection comes up, and one
more for each connection not tried yet that the peer itself has answered over by
the time a dial fails. A server often answers the request first, with a route
that is dead too; the answer over Bluetooth came in during that dial, and the
message went to the mailbox all the same.

This covers a long transfer that left Bluetooth for a faster connection
(`moveToFasterRoute`) which turned out to be dead. Its old link is closed by
then, so it finds the way back by asking for a route. A message whose old link
is still open falls back on that at once.

With nothing else connected a message that may use the mailbox waits up to `NEWER_ROUTE_WAIT` (5 s),
once, and only a route from a newer announce ends that wait. The mailbox used to
get it at once. Seen between two devices on a server: one announced to a nearby
device that relays, that device's longer route reached the server first, and the
working one came seconds later, when the text was at the mailbox already. The
server repeating the dead route doesn't count, because it repeats the same
announce. A newer route that comes in while the dead one is still being dialled
is no longer dropped with it, and is dialled next.

A message that may not use the mailbox goes back to waiting as in "A link that never comes
up". A relay also drops the unanswered route, but only when another connection
is up.

**Cost:** a message to a peer that is off reaches the mailbox up to 15 s later
when another interface is connected, plus one more link timeout if a hub offers
a route over that interface. With nothing else connected it is 5 s later, plus
one more link timeout if the peer announced in that time and still doesn't
answer.

The app's log names the interface of each link request, direct send, single
packet and mailbox send, on lines that start `[ROUTE]`. Nothing on the wire
changes.

Tests: `DeadConnectionTests`, `FasterRouteTests`.

## With the mailbox in reach, a message looks for a direct way for ten seconds

Python waits out every dial and every path request, however long, before
`try_propagation_on_fail` turns to the node. A text to someone who had just
closed the app took 116 s (two iPhones, 25 Dec 2026): 12 s on their dead Nearby
link, then 102 s on a dead route of 16 hops the server still had. Another took
35 s: the same 12 s and two pauses of 15.

Now a direct message that may use the mailbox has `DIRECT_TIME` (10 s) from its
first try. A dial gets at most `QUICK_DIAL` (5 s) of it, or all of it when it is
the first and to someone more than two hops away. A wait for another route is
`NEWER_ROUTE_WAIT`. A connection that comes up is still a new chance, but does
not start the time over. A message on an open link that nothing is heard on
counts as an unanswered dial: its route goes, and it no longer waits 15 s before
the next try.

None of this applies when the mailbox has no route over a connection that is
up, when the message is too big for it, or when the recipient's keys are not
known. A dial whose first hop is a radio (50 kbit/s or less) keeps its full
time, and with a radio connected the waits grow by a round trip on it, up to the
old 15 s. A radio further along the route can't be seen from here: someone who
needs more than five seconds beside the server, or ten further away, now gets
the message from the mailbox.

The message keeps its hash, so a copy that did arrive and the one from the
mailbox show once. Covered by `DeadConnectionTests`; the first case takes 114 s
without this.

## An opportunistic message is encrypted to a remembered key and broadcast with no path

**Site:** `LXMRouter+Delivery.swift` `sendOpportunistic`;
`PathTable.recall(destinationHash:)` (reticulum-swift).

**Python reference:** `LXMessage.__as_packet` builds the packet to the
destination made from `RNS.Identity.recall(destination_hash)`; `Packet.send` →
`Transport.outbound` broadcasts on every interface when `Transport` has no path
(`LXMRouter.py` 2805-2816 sends the first `MAX_PATHLESS_TRIES` this way).

**Swift change:** the recipient's key is read from the path entry whether or not
the path has expired (`recall`), so the packet is broadcast rather than the send
throwing `noPath`. With no entry at all it still throws, as Python cannot make
the message either. This reverses the note in "A message with nowhere to go
waits": the pathless tries of an opportunistic message now put a packet on the
air when the recipient has been heard.

**Limit:** this port has one table. An entry that has been cleaned (restored
tables drop expired rows on load; the cleanup removes the rest) has lost its key,
where Python's `known_destinations` keeps it. A recipient last heard in a
previous run, whose path had expired by then, is still "unknown". Closing that
needs a persisted known-identities store, which is not done here. The app sends
`.direct` or mailbox today, so nothing in the app reaches this yet.

Tests: `StaleRouteTests.testAnOpportunisticMessageWithAnExpiredPathIsBroadcast`,
`testAnOpportunisticMessageToAnUnknownRecipientStillThrows`.

## A message is confirmed after it is saved, not before

**Site:** `LXMRouter+Destinations.swift` `deliveryPacket` and
`LXMFResourceHandler.resourceAssembled`; `LXMRouter.swift` `receiveDelivery`;
`LXMRouter+Sync.swift` `ingestPropagatedMessage`.

**Python reference:** `LXMRouter.delivery_packet` calls `packet.prove()` first
and then `lxmf_delivery`; a resource is proven in `Resource.assemble` before
`delivery_resource_concluded` runs; `lxmf_delivery` records the hash in
`locally_delivered_transient_ids` and hands the message to the application,
which does its own storing.

**Swift change:** this router does the storing, so it knows when that fails (a
full phone, for example). The message is saved first. If it was not saved, no
proof is sent, its hash and transient ID are not remembered, and a mailbox is
not told it arrived, so the sender tries again and the mailbox keeps its copy.
The app is told through `router(_:didFailToSave:error:)`. A copy that arrives
while the first is still being written waits for that answer.

A message that is refused for good (malformed, badly signed, a duplicate, or
one the database refuses for its own values, `LXMFDatabase.isRefusal`) is
confirmed and cleared from the mailbox as before, except from somebody blocked
or without the stamp asked for: see "Nobody blocked is told their message
arrived".

Nothing on the wire changes except when the proof leaves, which is after one
database write. A single packet used to be proven twice, once here and once by
the transport; `setOwnerSendsProofs(for:)` leaves the one here. A failed
resource is left unproven rather than rejected, because a Python sender takes a
reject as final (`LXMessage.__resource_concluded`).

Tests: `SaveFailureTests`.

## Several recipients are tried at once

**Site:** `LXMRouter.swift` `processOutbound`, `work(through:to:mailbox:)`,
`tryDelivery(of:linkFailed:)`, `scheduleNextPass`.

**Python reference:** `LXMRouter.process_outbound` walks `pending_outbound` once
per job tick and never waits on a link: it starts one, moves on, and looks at
its status on a later tick.

**Swift change:** this port waits for the link inside the send, so one recipient
who did not answer held everybody behind them for a whole link budget. The queue
is now split by recipient and up to `MAX_PARALLEL_PEERS` (4) are worked on side
by side. Within one recipient, messages still go in order and one at a time.
Sends to the mailbox share one link, so those go one at a time whoever they are
for. A pass can start while another runs; it leaves alone anybody already being
worked on.

Tests: `DependableDeliveryTests`.

## One unreadable row does not hide the rest of the queue

**Site:** `LXMFDatabase.swift` `readableMessages(inState:order:and:_:)`.

**Python reference:** none, Python keeps its outgoing queue in memory only.

**Swift change:** the saved queue is decoded a row at a time. A row that does
not decode is logged and left where it is, and the others load.

## A send with no receipt goes back in the queue at launch

**Site:** `LXMRouter.init`; `LXMFDatabase.swift` migration `v11_awaiting_proof`,
`markAwaitingProof`, `loadUnprovenOutbound`; `LXMRouter+Delivery.swift`
`sendOpportunistic`.

**Python reference:** `LXMessage` keeps its receipt callback and the retry in
memory, and loses both on exit.

**Swift change:** iOS ends the process whenever it likes, so a message that was
sent and not yet proven stayed Sent with nobody left to retry it. The row now
says whether a receipt is owed. At launch those from the last
`MAX_OUTBOUND_AGE` are queued again with at least one attempt left. The hash is
the same, so a recipient who already has it drops the copy and proves it again.
Rows written before the column existed, and rows copied from another device, are
not owed one and are left alone.

A single-packet send now also retries when no proof comes, as a send over a link
already did. Python does this too: the message stays in `pending_outbound` after it
is sent, and `process_outbound` sends it again when `next_delivery_attempt` comes.

## A delivered message stays delivered

**Site:** `LXMFDatabase.updateMessageState`, `saveMessage`, `markInMailbox`;
`LXMRouter.resend`.

**Python reference:** none for the stored state. `LXMessage.state` lives in
memory, and `__mark_delivered` is the last thing to set it.

**Swift change:** a proof can arrive before the router has written the state that
goes with the send, or after a retry has been left in a mailbox. That later write
turned the row back to Sent. No write now moves a sent message's row out of
Delivered, and a delivered message is not sent again.

## A retry to a mailbox sends the same copy

**Site:** `LXMRouter+Propagation.swift` `stampedForMailbox`.

**Python reference:** `LXMessage.pack` keeps `__pn_encrypted_data` and
`propagation_stamp`, so every retry carries the same encrypted copy.

**Swift change:** the port encrypted and stamped again on each try. That repeated
the work and gave the mailbox a new transient ID each time, so it could keep two
copies. The newest 16 (up to 1 MB each) are now kept in memory until sent, so
this matches Python.

## Nobody blocked is told their message arrived

**Site:** `LXMRouter.swift` `setBlockedSources`, `confirms(_:of:)`;
`LXMRouter+Destinations.swift`.

**Python reference:** `delivery_packet` proves first; `lxmf_delivery` then drops
a message from `ignored_list` or without the required stamp.

**Swift change:** the proof goes out after the message has been read, so the
router can tell who it is from. A message from a blocked sender is still saved
(the app hides it) and is not proven. Neither is one dropped for want of a stamp.
Both are still cleared from a mailbox, which would otherwise offer them on every
sync.

**What the sender sees:** no Delivered. Their app tries again and then gives up
or uses a mailbox, as it would for a phone that is off. A large transfer may be
sent again a few times.

Tests: `SaveFailureTests`.

## A message the app turns away is not confirmed either

**Site:** `LXMRouter.swift` `setTurnsAway`, `outcome(_:for:)`.

**Python reference:** none. `delivery_packet` proves first.

**Swift change:** the app can say of a good message that it will not show it.
Hail does for a group message from somebody taken out of the group. It is saved
and handed on as before, and not proven, with the same result for its sender as
for a blocked one above. A repeat of it is not proven later either, because the
app gets each message only once. Copies from a mailbox are still cleared.

Tests: `SaveFailureTests`.

## A received message is filed no later than it arrived

**Site:** `LXMessage.receivedDate(claimed:at:)`; `LXMFDatabase.saveMessage`,
migration `v12_received_dates_not_in_future`; `MessageRecord.toLXMessage`.

**Python reference:** `LXMessage.timestamp` is whatever the sender packed.

**Swift change:** a message dated ahead of its arrival stayed at the top of the
list until that date. The date filed is now the earlier of the two. The packed
bytes keep the sender's own date, so the hash and signature still check. The
migration corrects rows already saved.

## A router can collect from a node it does not send through

**Site:** `LXMRouter+Sync.swift` `collectMail(from:)`.

**Python reference:** `LXMRouter.request_messages_from_propagation_node`
(LXMRouter.py) only ever asks `outbound_propagation_node`.

**Swift change:** `collectMail(from:)` runs the same sync against another node
and keeps the delegate quiet about it. `outboundPropagationNode` and its stamp
cost don't change. Hail uses it for its own mailbox when someone has chosen a
different one (#358). Each request on the wire is the same as before.

Tests: `CollectMailTests`.

## A delivery moves to a faster connection

Python keeps a delivery link for as long as it is up. Its peers sit still; two
phones pass between Bluetooth and Wi-Fi all day, and a link cannot change
interface. When the app has ranked its interfaces and the peer is now reached
over a better one than the link's:

- The next message sets up a new link there (`getOrEstablishLink`). If that does
  not answer, the route is dropped and the old link, still up, is used.
- A transfer with over 20 s to go is ended and sent again there
  (`moveToFasterRoute`). It starts over, at most once per message, and is not
  counted as a delivery attempt.

The receiver sees a link close mid-transfer and a new one, which any LXMF
handles. Tests: `FasterRouteTests`.

## The conversation preview names what a message carries

**Site:** `LXMessage+Preview.swift`, used by `LXMFDatabase` and
`MessageRecord.preview`.

**Python reference:** none; LXMF has no conversation list.

**Swift change:** a message with no text is previewed as "Photo", "Video",
"Voice Message" or its file name. It used to leave the previous message's text
beside the new time. A file name's gaps become one space and a long name is cut
in the middle, so its type shows (not yet in `lxmf-swift-inode.patch`). Nothing
on the wire changes.

Tests: `LXMFDatabaseTests.testAMessageWithNoTextIsPreviewedByWhatItCarries`.

## An offer nobody answers is not an attempt

**Site:** `LXMRouter.swift` `handleOutboundResourceFailed(unanswered:)`,
`offerWaits`; `LXMFDatabase.updateDeliveryAttempts`. The transfer layer reports
it as `Resource.offerWentUnanswered` (reticulum-swift).

**Python reference:** `LXMessage.__resource_concluded` (LXMF/LXMessage.py)
requeues any failure but a refusal, and `process_outbound` counts each try.

**Swift change:** when the link comes up and the recipient neither asks for a
part nor refuses, the try is not counted. The wait before the next offer doubles
from 15 seconds to 5 minutes. A new connection ends the wait, and the age limit
ends the message. After the second silence a message that fits the mailbox goes
there, if the router's rule allows it. A refusal still ends the message at once,
and a transfer that started and then failed still counts. Propagation uploads
are unchanged.

A transfer still waiting its turn when the link closes
(`Resource.neverOffered`, reticulum-swift) is not an attempt either, on a direct
link or to a mailbox. Test: `testATransferThatWasNeverOfferedDoesNotCount`.

**Why:** Hail stays quiet about a direct message it has no room for yet, such as
one over 50 MB with the app in the background, because a refusal is final. The
sender spent its eight tries on that silence in about 3.5 minutes. Nothing new
goes on the wire.

Tests: `UnansweredOfferTests`, `ResourceSweepTests`.

## A message handed to a mailbox nobody can reach rests before it goes direct again

**Site:** `LXMRouter.swift` `directRests`, `mayGoDirect`,
`handToPropagation(of:afterFailure:)`.

**Python reference:** none. `process_outbound` never changes a message's method;
Sideband's `try_propagation_on_fail` changes it once, one way.

**Swift change:** a failed direct message goes to the mailbox, and one whose
mailbox has no path goes direct when its recipient has one. Both at once made a
loop: a recipient who announces but can't be linked to always has a path. After
each failed direct try the message now waits as mailbox mail, 15 seconds the
first time and twice as long each time after, up to 10 minutes, before it may go
direct again. A path to the mailbox ends the wait at once and it goes there. A
new connection allows one direct try and does not start the doubling over.
Anything delivered to the recipient does. A message that was never tried direct
does not wait.

**Why:** an iPad retried one message every 15 seconds for close to three hours
(#387). Each hand-over also starts the attempts over, so only the age limit
ended it. Nothing on the wire changes. Not yet in `lxmf-swift-inode.patch`.

A message held for the mailbox's path reports `WAITING_FOR_ROUTE` at first, and
`WAITING_FOR_MAILBOX` once the mailbox has gone `PATH_REQUEST_WAIT` (15 s)
without answering. A path to it, a new connection or a new mailbox starts that
over.

Tests: `MailboxBounceTests`.

## A reaction is not an unread message

**Site:** `LXMFDatabase.updateConversationForMessage`, `LXMessage.isReaction`.

**Python reference:** none; LXMF has no conversation list. `FIELD_REACTION` is
LXMF.py's 0x40.

**Swift change:** a message with no words and `FIELD_REACTION` is saved without
changing its conversation's time, preview or unread count, as a group leg is.
Nothing on the wire changes.

Tests: `LXMFDatabaseTests.testAReactionIsNotUnreadAndDoesNotMoveTheChat`.

## A message sent again gets a new day to go out

`resend(_:method:)` keeps a message's timestamp, which is part of what was
signed, and the queue gives up on anything written more than `maxOutboundAge`
ago. Try Again and Leave in Mailbox therefore failed a text older than a day at
once, untried. The age now counts from when it was last sent again. Kept in
memory only: after a restart such a message reads Not Delivered. Nothing on the
wire changes. Not yet in `lxmf-swift-inode.patch`.

Test: `WaitingWithoutAttemptsTests.testAnOldMessageSentAgainIsTriedAndNotFailedForItsAge`.

## A try that failed is stored as waiting, not as being sent

`send` sets `SENDING` before it hands the message over. Python keeps its queue
in memory; here the row is what survives a relaunch, and the queue loads only
`OUTBOUND`. A send that threw on an open link left the row at `SENDING`: closed
then, the message was never tried again and never failed.

**Swift change:** a message still in the queue after a try is `OUTBOUND`, and is
never saved as `SENDING`. When the router starts, `reopenInterruptedSends` puts
rows left by earlier versions back in the queue, or marks them failed when they
are older than `MAX_OUTBOUND_AGE`.

Tests: `DeadConnectionTests.testATryThatFailedOnAnOpenLinkIsStoredAsWaiting`,
`DependableDeliveryTests.testMessagesAlreadyStrandedAreSentOrFailed`.

## A mailbox's stamp cost has to be known, and one refusal is retried

`outboundPropagationNode` can be set before the node's announce was ever heard.
Python refuses to send then (`get_outbound_propagation_cost` returns nil and the
attempt is counted). Here the cost read 0: the node refused a one-packet message,
and a larger one was lost, because the node proves the resource before it checks
the stamp.

**Swift change:** `setPropagationStampCost(nil)` says the cost isn't known.
Messages for the node wait, and asking for its path brings the announce that
carries it. The first `ERROR_INVALID_STAMP` for a message drops its stamped copy,
asks for the node's announce and leaves the message to its next try. The second
fails it, as before.

For a large message the refusal comes after the node's proof, when Python has
already marked it sent, and a stock node sends no signal for it: it only closes the
link, which it otherwise leaves open (`propagation_resource_concluded`). Here the
router remembers such messages for 30 seconds (`acceptedUploads`). A signal, or the
node closing the same link, puts them back in the queue, or fails the one refused
for the second time. Any other message proved over that link goes again as well: a
second copy is dropped by whoever collects it, a lost one is not noticed. A signal
is matched to uploads over its own link only. With several there, nothing says which
was refused: the refusal counts against each, and none fails for it, except the
newest once that has happened to it twice before (`sharedRefusals`).

Tests: `WaitingWithoutAttemptsTests.testAMailboxMessageWaitsUntilItsStampCostIsKnown`,
`LXMRouterProofCallbackTests.testTheFirstRefusedStampIsMadeAgain`,
`testAMessageRefusedAfterItWasAcknowledgedIsSentAgain`,
`testARefusalHandledBeforeTheAcknowledgementStands`,
`testEveryUncheckedMessageOnARefusedLinkIsSentAgain`,
`testARefusalAmongSeveralIsNotPinnedOnTheOldest`,
`testASharedRefusalCountsOnceTheMessageIsAlone`,
`testAMailboxThatHangsUpAfterAcknowledgingRefused`, `testARefusalIsOnlyAboutItsOwnLink`.

## A message waiting for a mailbox looks for its recipient too

Python asks only for the propagation node's path. Here such a message goes
direct once its recipient has a path, so with no path to the mailbox the router
asks for the recipient's as well, under the same limit on repeated requests.

Test: `WaitingWithoutAttemptsTests.testAMailboxMessageLooksForItsRecipientWhileTheMailboxCannotBeFound`.

## A mailbox message can look for its recipient first

`handleOutbound(_:lookingFor:)` queues and saves a message for the mailbox at
once, asks for its recipient's path, and tries the mailbox only when the grace is
over. A path in that time sends it direct. The app used to do that wait itself,
before the message was saved. Python has no such wait.

Test: `WaitingWithoutAttemptsTests.testAMailboxMessageLooksForItsRecipientFirst`.

## The next position of a location share never goes to the mailbox

A message `LXMessage.isPositionUpdate` is true for stays direct when no way to
its recipient is found, whatever `tryPropagationOnFail` says. A server that wakes
phones for new mail can't see that it is only a position. Not yet in
`lxmf-swift-inode.patch`.

Test: `DeadConnectionTests.testThePositionOfAShareNeverGoesToTheMailbox`.

## A message the app never got is kept for it

A received message is saved and confirmed to its sender, and handed to the
delegate after that. Python does both in one thread; here the app can be killed
in between, and then nobody was notified and nobody sent it again. The row says
whether the app has had it (`awaiting_app`, migration v15). The delegate's owner
calls `markHandedToApp(_:)`, and asks `messagesAwaitingApp()` on its next launch.
An app that never calls either sees no change.

Test: `MessageAwaitingAppTests`.

## Every look in a mailbox says what it came to

`setOnMailboxCheck(_:)` reports a `MailboxCheck` for each sync, quiet ones and
failed ones included: listed, wanted, received, saved, unreadable, refused, not
saved, left there. The delegate only ever got the number of new messages, which
is 0 for four different reasons.

Test: `MessageAwaitingAppTests`.

## Opening the message store waits for a lock

`LXMFDatabase` set `busy_timeout` after `journal_mode=WAL`, so the first statement
of each connection failed at once with "database is locked" while another
connection held the file, for one while it closed. GRDB's `busyMode` now sets it
as the connection opens.

Test: `MessageAwaitingAppTests.testOpeningWaitsForALock`.

## A long write no longer costs an incoming message

The app marks messages read through a connection of its own, and one write at a
time is all SQLite allows. `markOutgoingRead` and `markIncomingRead` read through
the whole conversation inside that write; the columns they ask about stand behind
the picture data in each row, so a long thread took seconds, and a message that
came in meanwhile was given up after 5. They now find their rows by id, or in a
read first. A save that still finds the store locked is tried three times before
the message is left unconfirmed.

Tests: `SaveFailureTests.testAMessageIsSavedOnceALongWriteIsOver`,
`SignalTests.testIdsWithAPrefixEndWhereTheNextPrefixStarts`.
