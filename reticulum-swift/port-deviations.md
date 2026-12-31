# reticulum-swift port deviations

All logic in this swift port mirrors `../Reticulum/RNS/` (python reference).
Any deviation from the python reference must be documented here with the
file:line, the python reference site, and the reason.

## Active deviations

### `ReticulumTransport.awaitPath` leaves when its task is cancelled

**Site:** `Sources/ReticulumSwift/Transport/ReticulumTransport.swift` —
`awaitPath(for:timeout:)`.

**Python reference:** No equivalent (`RNS.Transport.await_path` is a plain
polling loop in a thread that is never cancelled).

**Reason:** Category (b). `try? await Task.sleep` returns immediately in a
cancelled task, so the loop spun for the full timeout (15 s from the NomadNet
client) after a Stop or a page change. It now returns false as soon as
`Task.isCancelled`. Caller behavior is unchanged for uncancelled tasks.

### `ReticulumTransport.onInterfaceRemoved` (new feature)

**Site:** `Sources/ReticulumSwift/Transport/ReticulumTransport.swift`, called at the
end of `removeInterface(id:only:)`.

**Python reference:** No equivalent. Apps read `RNS.Transport.interfaces`.

**Reason:** the other half of `onInterfacePeerSpawned`. When one of several
Bluetooth, Multipeer or local network peers drops, the parent stays up, so nothing
told the app. Its Scope went on drawing that device as connected.

Tests: `TransportInterfaceCallbackTests.testOnInterfaceRemovedFires*`.

### `ReticulumTransport.onInterfacePeerSpawned` / `onInterfaceConnected` (new feature)

**Sites:** `Sources/ReticulumSwift/Transport/ReticulumTransport.swift` —
`onInterfacePeerSpawned`, `onInterfaceConnected`, and their setters
`setOnInterfacePeerSpawned` / `setOnInterfaceConnected`.

**Python reference:** No equivalent. Python `RNS.Transport` has no app-layer
hook for "an interface was added" or "an interface reached connected." The
upstream pattern is for app code to inspect `RNS.Transport.interfaces`
directly or to register destinations and let the transport layer handle
discovery. Swift needs these hooks because the iOS app (Columba) has
lifecycle-driven UI state and per-interface announce policy that depends
on knowing precisely *when* an interface flips, distinguished by the
*kind* of trigger (peer-spawn on AutoInterface/BLE/MPC vs. state-change
on TCP/RNode/static).

**Reason:** Category (b) — new feature for the swift app surface. The
older single `onInterfaceAdded` callback (now wired as a deprecated shim)
fired from both kinds of trigger indistinguishably; the iOS app needs to
gate them independently behind separate user-facing settings
(`auto_announce_on_peer_spawned` vs `auto_announce_on_tcp_reconnect`).

### `TCPInterface.beginTunnelMode(send:)` / `endTunnelMode()` — VPN-extension hook (new feature)

**Sites:** `Sources/ReticulumSwift/Interfaces/TCPInterface.swift` —
`beginTunnelMode`, `endTunnelMode`, and the matching pair on
`Sources/ReticulumSwift/Interfaces/Auto/AutoInterface.swift`.

**Python reference:** No equivalent. Python's
`RNS.Interfaces.TCPInterface` owns its socket directly with no notion of
an outbound-write hook. The swift port needs this hook because iOS app
extensions (`NEPacketTunnelProvider`) run in a separate process and own
the authoritative network socket while the main app is suspended /
backgrounded. When the extension is active, the main-process
TCPInterface must tear down its own NWConnection and route outbound
bytes through the extension's IPC instead. Python doesn't have an
analogous process-split constraint — its Transport runs in one process
and that process keeps running.

**Reason:** Category (b) — new feature for the iOS port to support
background-mode delivery via Network Extension. No python-side analog
is meaningful.

**Sub-deviation (`endTunnelMode()` idempotency, fix/end-tunnel-mode-idempotent
2026-05-11):** `endTunnelMode()` now early-returns when `outboundHook ==
nil` instead of unconditionally tearing down and re-creating the
transport. The previous unconditional path was destructive when called
on an interface that was never in tunnel mode (e.g. the iOS VPN status
machinery emits a `.invalid` notification on every cold start regardless
of whether the user has enabled the tunnel; the downstream caller —
Columba-iOS `AppServices.applyTunnelModeToInterfaces` — would observe
this `.invalid` and fire `endTunnelMode()` on every TCPInterface,
killing every live NWConnection seconds after the Step 7 loop brought
them up). The downstream `isTunnelModeActive` workaround in Columba-iOS
exists specifically because this method wasn't idempotent; pinning the
contract here is the correct fix and lets the workaround be deleted on
the next Columba-iOS deps bump.

## Resolved deviations

### `ReticulumTransport.sendLinkData` — incorrectly converted link DATA to HEADER_2 (resolved 2026-05-10)

**Site:** `Sources/ReticulumSwift/Transport/ReticulumTransport.swift` —
`sendLinkData(packet:)` (was `sendLinkData(packet:destinationHash:)`
prior to this fix; the `destinationHash` parameter was the input the
buggy path-table lookup consumed and was dropped to prevent
regressions).

**Python reference:** `RNS/Transport.py:1034-1130` — `Transport.outbound`.
The path-table lookup at `:1063` keys on `packet.destination_hash`. For
link DATA packets, `destination_hash == link_id`, and link_ids are
NEVER inserted into `Transport.path_table`. The lookup therefore always
misses, and execution falls through to the broadcast loop at `:1122`.
The LINK destination guard at `:1128-1130` (`if interface !=
packet.destination.attached_interface: should_transmit = False`) then
restricts transmission to the link's `attached_interface` only, as
HEADER_1.

**Bug:** the prior swift implementation looked up the path by the
peer's destination hash (passed as a separate `destinationHash`
parameter, since the packet's destination is `linkId` for links) and
performed HEADER_2 conversion when `hopCount > 1`. This produced
HEADER_2 packets with `destination_hash = linkId`, which downstream
transport nodes (rnsd) interpret as transport-routed packets but
cannot route — link_ids aren't routable destinations — and silently
drop. Symptom on iOS smoke pipeline `direct_echo`: phone hits
`state=SENT`, rnsd validates the LRPROOF, link DATA disappears
without forwarding, echo bot's `on_delivery` never fires.

**Fix:** `sendLinkData` now sends the unmodified HEADER_1 packet to
the link's `attachedInterfaceId` (set during `handleLinkProof` /
`handleLinkRequest`). The `destinationHash` parameter was removed;
the public signature is now `sendLinkData(packet:)`. Any caller
using the old `sendLinkData(packet:destinationHash:)` form will
get a compile error and must be updated.
Mirrors python `Transport.outbound:1122-1130`.

**Why this needs a deviation entry even though it's a fix:** The
prior buggy implementation was itself an undocumented divergence
(the python upstream has no path-table lookup for link DATA). This
entry records the bug for future re-syncers and codifies the
correct semantic so the divergence doesn't reappear.

## Resource watchdog

Python runs one thread per resource (`Resource.__watchdog_job`,
Resource.py:577-683). This port runs one pass per resource from the link's
existing watchdog timer (`Link.sweepResourceDeadlines`), because a task per
in-flight attachment is the wrong shape on a phone. The decisions are the same;
only the thing driving them differs.

Two deliberate behavioural deviations inside that:

- ~~**Advertisement retry does not re-transmit.**~~ Closed. `transmitAdvertisement`
  is split out of `sendAdvertisement` so the watchdog can re-send the packet,
  matching Python (Resource.py:597-600). Refreshing the deadline without
  re-sending meant a peer that missed the first advertisement was given three
  more windows to answer a question it had never been asked, and the whole
  budget was spent before the resource failed.
- ~~**Proof retry does not query the network cache.**~~ Closed. There is a
  per-link `PacketCache` now: a resource's proof is kept by the link that sent
  it, the far end can ask for it again by hash with a CACHE_REQUEST, and the
  proof retry does. The scope matches what the reference actually caches —
  Python's `should_cache` returns False unconditionally under a redesign TODO,
  and the *only* thing that reaches its cache is `Resource.prove()` calling
  `cache(force_cache=True)`. Held per link rather than globally and in memory
  rather than on disk: a request arrives on a link and the proof it wants was
  sent on that link, and a proof's useful life is the sender's retry window, so
  persisting raw packets would be a privacy surface for no gain.

An advertisement that nobody answers concludes as `.cancelled` rather than
`.failed`, because `ResourceState.canTransition` allows no `.advertised` →
`.failed` edge. Both are non-complete terminal states and LXMF branches on
"not complete", so the effect at the layer above is identical.


## Link-request proof forwarding by a transport node

Python forwards an LRPROOF *only* when the signature validates: both
`Transport.transmit` and setting `IDX_LT_VALIDATED` sit inside
`if peer_identity.validate(signature, signed_data):` (Transport.py:2655-2662).
An exception on the way — `Identity.recall` returning None for a destination
this node has never heard announce — aborts the whole branch, so the proof is
not relayed.

This port forwards regardless, and only *marks the entry validated* when the
signature checked out. The flag is now gated correctly (it was not, which meant
an unverifiable relay entry was kept for the full LINK_TIMEOUT instead of
expiring at `proofTimeout` and triggering path rediscovery). The forwarding is
deliberately left as it is for now, and this is the reasoning:

Python's gate depends on `Identity.recall`, which reads a persistent
known-destinations store. This port's equivalent is a path-table lookup, and the
two do not fail in the same circumstances — a path can expire while an identity
would still be recalled. Adopting Python's stricter rule without knowing how
often the lookup comes back empty on a real mesh risks a transport node quietly
declining to relay link proofs it currently relays fine, which is the exact
shape of change that has hurt this project before: correct against the
reference, broken on a path no simulator exercises.

Closing this properly needs a persistent known-identity store on the transport
side, or field evidence about the lookup's hit rate. Until then the divergence
is: **this port relays a link-request proof it cannot verify; Python drops it.**

## BLE peer RSSI is optional, and eviction ranks only on measurements

`BLEPeerInterface.rssi`, `BLEConnectionInfo.rssi` and
`BLEPeerConnection.readRemoteRssi()` are `Int?` here rather than `Int`.

`CoreBluetoothPeerConnection.readRemoteRssi()` called `peripheral.readRSSI()`
— which completes at a delegate callback — and then returned a literal `0`,
with a comment saying the call needed routing through the driver. The driver
already had a correct continuation-based `readRssi(address:)` waiting on
exactly that callback; nothing used it. So every connected peer reported
0 dBm forever, which is not a neutral placeholder: it is a stronger reading
than any real BLE link produces.

Two things were built on the fabrication:

* `BLEConnectionInfo.signalQuality` special-cased `rssi == 0` as `.unknown`,
  so it happened to be right — by treating a sentinel as a type.
* Peer eviction did not. `weakScore = 0` normalises as
  `min(1, max(0, (0 + 100) / 60))` = **1.0**, the maximum, so the guard
  `newRssiNorm > weakRssiNorm + 0.15` could never pass. Once the peer table
  reached `maxConnections`, no peer of any strength could displace a weaker
  one — a peer at -40 dBm scores 1.00 and still loses to `1.00 + 0.15`.
  `findWeakestPeer` was equally affected: ranking an all-zero field returned
  whichever peer the dictionary yielded first and called it the weakest.

`readRemoteRssi()` now routes to the driver and returns nil on the peripheral
side, where CoreBluetooth has no equivalent reading. `findWeakestPeer` skips
unmeasured peers instead of ranking them, and returns the score it ranked on.

Found in a device diagnostic log: every `[BLE] peer=… rssi=0` line, on every
sample, across five minutes.

## Path requests are passed on only for programs sharing this device's connection

**Sites:** `Sources/ReticulumSwift/Transport/ReticulumTransport.swift` —
`handlePathRequest`, step 3 ("Forward path request to other interfaces").
`HailKit/Sources/HailKit/Node/NodeService.swift` builds every
`InterfaceConfig` with `mode: .full` (six sites), and the three spawned child
types — `AutoInterfacePeer`, `BLEPeerInterface`, `MPCPeerInterface` — hardcode
`mode: .full` too. One connection differs: `IncomingConnections` makes the
listener that only this device can reach `.gateway`, because Python answers a
program on its shared instance by asking further afield whatever the mode, and
without that such a program reaches nobody Hail hasn't already heard from. The
asker's stamp goes along with the question, since RNS 1.6.2 drops one without it.

**Python reference:** `Interface.DISCOVER_PATHS_FOR = [MODE_ACCESS_POINT,
MODE_GATEWAY, MODE_ROAMING]`, ported verbatim as
`TransportConstants.DISCOVER_PATHS_FOR`. `MODE_FULL` is deliberately absent
upstream: a full-mode interface is expected to be part of a network where
announces already propagate, so re-asking on it would multiply path requests
across a mesh that will hear the announce anyway.

**Consequence, recorded not fixed.** The guard

```swift
let receivingMode = receivingInterfaceId.flatMap { getInterfaceMode(for: $0) } ?? .full
guard TransportConstants.DISCOVER_PATHS_FOR.contains(receivingMode) else { return }
```

always returns for a path request from another device — the `nil` fallback is
`.full` as well, so even an unattributable request returns.
Relaying for other devices is therefore carried by exactly two mechanisms:

1. **announce rebroadcast** (`processAnnounceRetransmissions`), which is why
   the announce path is the one that had to be made outage-tolerant, and
2. **cached-path answers** (`respondWithCachedPath`), which only answer for a
   destination this node has already heard announce.

A device bridging Bluetooth and a radio propagates *who exists* and can answer
*where a known peer is*. It will not chase a path it has never heard of on
behalf of somebody else. That is a faithful port and is not the relay bug.

**Open question — should a bridging phone be `.gateway`?** `.gateway` is in
`DISCOVER_PATHS_FOR`, passes `AnnounceFilter.shouldForward` for everything the
way `.full` does, and is upstream's description of exactly what the owner's
phone is doing: joining two networks that cannot hear each other. Switching
would turn the branch above live, which is a real behaviour change on a real
mesh — path requests would start being forwarded between Bluetooth and UHF —
and the airtime cost lands on the slowest connection in the set. Not changed
in this pass. Deciding it needs field evidence about path-request volume on
the UHF side, not a reading of the reference.

## Per-interface announce queue: 256 entries, oldest evicted

**Site:** `Sources/ReticulumSwift/Transport/ReticulumTransport.swift` —
`enqueueAnnounce`, `maxQueuedAnnouncesPerInterface`.

**Python reference:** `Transport.MAX_QUEUED_ANNOUNCES = 16384`, and Python
drops the *arriving* announce once the queue is full.

**Deviation:** 256 per interface, and a full queue evicts its oldest entry to
make room for the arrival.

**Reason:** Category (a) — platform. The cap is applied per interface in this
port (Python's is a single global), every entry holds the whole encoded packet,
and this runs on a phone. Entries dedupe by destination, so the number is a
ceiling on *distinct devices heard while one connection was down*, where 256 is
already far past any mesh a person is standing in. At 16384 a UHF connection
that spent an afternoon reconnecting could hold megabytes of announces nobody
will ever want. Evicting the oldest rather than the newest follows from the
smaller number: with a queue in the hundreds the arrival is the announce
somebody is most likely to be waiting for, and the oldest entry is the one
closest to expiring under `QUEUED_ANNOUNCE_LIFE` anyway.

Queues are also dropped in `removeInterface` — the BLE and Multipeer meshes
spawn and drop a child per peer, so an id that is never coming back must not
leave a queue behind it.

## Announces are queued for a connection that is down, not dropped

**Site:** `Sources/ReticulumSwift/Transport/ReticulumTransport.swift` —
`processAnnounceRetransmissions`, the outgoing-interface loop.

**Python reference:** `Transport.py:518-579` (the announce retransmission
loop) and `Interface.py:246` (the queue this port already ports as E5).
**Not re-verified against the reference in this pass** — there is no local
Python clone on this machine — so treat the precise upstream handling of an
offline interface as an open item rather than as settled.

**Deviation as written:** an outgoing interface that is not `.connected` now
goes into the same `announceQueues[id]` the bandwidth cap already fills,
instead of `continue`. The drain still gates on `.connected`, so the entries
sit until the connection comes back and then go out min-hop first.

**Reason:** field report, build 16. Relaying between Bluetooth and a UV-Pro is
carried *entirely* by announce rebroadcast (see the `.full` deviation above),
and the owner's UV-Pro reconnected five times in one run. Every announce that
arrived during a reconnect window was dropped for the radio side and never
retried, which is what made relaying look intermittent while it was switched
firmly on.

IFAC is applied at drain time rather than at queueing time — the queue holds
the plain encoding, the same bytes the immediate path hands to `applyIFAC`.
The drain previously sent `entry.encoded` raw, so on a connection with a
network name every queued announce went out unauthenticated and was dropped at
the far end. That was latent while only the bandwidth cap filled the queue.

## Mesh parents are not somewhere to send

**Sites:** `Sources/ReticulumSwift/Transport/ReticulumTransport.swift` —
`NetworkInterface.transmitsDirectly`, `nonTransmittingInterfaces`,
`interfaceTransmitsDirectly`, and the three loops that consult it
(`processAnnounceRetransmissions`, its queue drain, and the path-request
broadcasts in `requestPath` and `handlePathRequest`).

**Python reference:** No equivalent — category (b), new surface. Python's
`AutoInterface` keeps its peers as internal sockets rather than as separate
entries in `Transport.interfaces`, so upstream never has the parent and its
children in the same list to iterate.

**What it fixes.** `BLEInterface.send` is empty ("Parent doesn't send.
Transport routes via peer sub-interfaces") and returns without throwing, so the
announce loop counted a forward that never happened — one phantom
`announcesRelayed` per announce, inflating the one statistic the relay card
leads with. `AutoInterface.send` loops over the same spawned children the
transport is already iterating, so on the local network every peer received
each announce and each path request twice.

`transmitsDirectly` is declared in the protocol body, not only in the
extension, for the reason recorded on `radioRssi`: an extension-only member is
dispatched statically and would never be reached through
`any NetworkInterface`. The three parents are also registered in
`nonTransmittingInterfaces` by their own `add…Interface` methods, so the fix
does not wait on the interface files adopting the property.

**Caveat.** An `AutoInterface` in tunnel mode owns the socket itself and has no
children to fan out to. A host that installs an outbound hook must call
`setTransmitsDirectly(id:_:)` with `true`, or the local network stops carrying
announces entirely. Nothing in Hail uses tunnel mode today.

## What draining a held announce queue actually costs, and why the UV-Pro now declares a bitrate

**Sites:** `Sources/ReticulumSwift/Transport/ReticulumTransport.swift` — the
queue drain in `processAnnounceRetransmissions`.
`HailKit/Sources/HailKit/Node/NodeService.swift` — the UV-Pro's
`InterfaceConfig`, which now passes `bitrate: UVProInterface.onAirBitrate`.

The two deviations above turn a dropped announce into a held one. That is the
right answer, and it moves the cost from "relaying looks intermittent" to "a
reconnected connection has a backlog to put on the air". This records what the
backlog actually costs, because the arithmetic is not what it looks like.

**The drain is one announce per interface per job cycle, and the cycle is one
second.** So the shape of a drain is set by two governors:

- C14, `announceAllowedAt[id] = now + txTime / ANNOUNCE_CAP` — a 2% duty cycle,
  which is the governor written for exactly this.
- On the UV-Pro only, `UVProInterface`'s own `channelFreeAt` pacing, which
  blocks the `send` until the previous frame has finished being modulated.

**C14 was switched off on the connection that needed it most.** Both the
immediate path and the drain guard the cap with `if bitrate > 0`, and
`InterfaceConfig.bitrate` defaults to 0 — "unknown". The RNode paths set it
from `radio.onAirBitrate`; the UV-Pro's config never set it. So on a 1200-baud
AFSK KISS TNC — the slowest connection in the set and the one that reconnects
most — the announce duty-cycle cap did not exist. The drain would hand the
interface one announce per second, the interface's own pacing would space them
to about 1.8 s each (150 bytes of data plus framing plus 0.6 s of keying
overhead), and they would go out nose to tail: a backlog of eight peers is
fifteen seconds of continuous carrier, and a full queue is minutes of it. On
shared amateur VHF/UHF that is both antisocial and a good way to find a
handheld's thermal cut-out.

**Fix, and it is not an invented figure.** The UV-Pro's config now carries
`bitrate: UVProInterface.onAirBitrate`, which is the same 1200 the interface
already paces its own writes to and the same 1200 the Radio screen and the
Live Activity already print as this radio's mode. With it, C14 engages: a
~150-byte announce is one second of transmit, so the next one is allowed 50 s
later. Eight held peers drain in about seven minutes at a 2% duty cycle
instead of fifteen seconds at 100%.

Three other things read `config.bitrate`, and all three get better rather than
worse from the same change: the forwarded-link proof timeout gains its
`500 × 8 / bitrate` allowance, `mediumPathTimeout` stops ignoring the slowest
connection on the device, and both are more honest about a 1200-baud bearer
than treating it as rate-unknown was.

**Still true after the fix:** entries dedupe by destination, so a queue is a
ceiling on distinct devices heard while one connection was down, not on
announces. `QUEUED_ANNOUNCE_LIFE` is Python's 86400, so nothing expires during
any realistic outage — a backlog is bounded by the 256-entry cap and by how
many distinct devices are actually in earshot, which on UHF is single digits.
A queue that genuinely reached 256 would take hours to drain at a 2% duty
cycle, and most of it would be hours stale on arrival. That is the ceiling
being a ceiling, not the expected case, but it is the number to revisit first
if held announces ever misbehave in the field.

## The path table is persisted on a client, not only on a transport node

Python restores `destination_table` at start only when transport is enabled
(`Transport.py:403-455`). A plain client does not need to: it normally runs
against a shared `rnsd` instance that keeps the table across *client* restarts.

Hail has no shared instance. The iOS process is the whole node, and iOS ends
it whenever a suspended app has sat long enough — so with an in-memory table
every route vanished at each relaunch. A build 24 tester reported every
conversation reading NO ROUTE minutes after the screen slept, from a process
under a minute old. `NodeService` now opens `PathTable(databasePath:)` beside
the LXMF database whether or not relaying is on.

What that required of `PathTable`, none of which had run before:

- **Blob binds copy.** Every `sqlite3_bind_blob` passed a nil destructor
  (`SQLITE_STATIC`) from inside `withUnsafeBytes`. A `Data` of 14 bytes or fewer
  is stored inline, and the pointer it lends is a stack copy gone before
  `sqlite3_step` — so a short display name in `app_data` was written as garbage.
  All now `SQLITE_TRANSIENT`. `PathTablePersistenceTests` catches the old form.
- **The load never overwrites.** It runs on a task the initializer starts, so an
  announce can be recorded first; that entry is the fresher observation and is
  kept. `loadPersisted()` is idempotent and awaitable, so the embedding app can
  publish once the table is populated.
- **Expired rows are deleted at load**, because `cleanup()` only sees entries
  held in memory.
- **A restored entry is exempt from the interface-priority hold** until this run
  replaces it or a link confirms it. Its interface is often a spawned child from
  the last run that does not exist yet, but it still ranks as its parent, so a
  restored local-network route would otherwise block a fresh equal-hop Internet
  announce until it expired.
- **WAL, `synchronous=NORMAL`, and a 5 s busy timeout.** An in-process restart
  opens a second connection while the first is still checkpointing on close.
- **Changes are saved together**, two seconds after the first of them, on
  `flush()`, and when the table is released. It was one write per accepted
  announce or forwarded packet.

A restored entry whose interface has not come back is handled where it is used,
exactly as before: `send(packet:)` invalidates it, queues the packet and requests
a path. So restoring can cost one path request, never a misdelivery.

## Table upkeep on a node that doesn't relay

**Site:** `ReticulumTransport.runHousekeeping`, `startHousekeeping`,
`cleanupLinks`; `PathTable.cleanup(activeInterfaceIds:keepingKeysFor:)`.

**Python reference:** `Transport.jobs`, which runs on every instance.

Three differences:

- **Paths of a missing interface stay** unless this node relays. A path restored
  at launch names an interface that hasn't come up yet, often a spawned child.
  `send(packet:)` already deals with one that never does.
- **An expired entry stays for its keys** until seven days after it was heard.
  Python keeps keys in `Identity.known_destinations`; here `recall` reads them
  from the path entry. `lookup` skips an expired entry and `record` treats it as
  unknown, so it never stands in for a route or in the way of one. That is why
  `record` accepts an announce it has already seen once the path has expired:
  Python does too, from its next table cull on.
- **Clearing a link that never came up doesn't expire the path.** Python does it
  there. Here whoever gives up on a link calls `unregisterLink` and expires the
  path at that moment (`LXMRouter.establishLink`), minutes before the link's own
  timeout, and a path learned since then may be good.

## A route whose interface will not send is dropped

In Python an interface that dies is taken out of `Transport.interfaces`, and its
paths go with it. A Multipeer peer that iOS has lost can go on reading connected
here while every send to it throws. The route stayed, so every retry picked the
same dead connection while another one was up. Seen on a phone: eight tries on
one dead link over seven and a half minutes.

A send that throws on the interface its route names now expires that route, if
it still runs over that interface, and asks for another
(`ReticulumTransport.dropRoute`). It does so only while another interface is
connected and sends for itself. With nothing else up there is no better route to
be had, and the one held is good again when its interface is.

`linkNeverAnswered` drops the route behind a link request nobody answered, and
says whether another connection is up. LXMF-swift uses it to try that one before
the mailbox.

`linkWouldNotSend` does the same for an open link, and closes it, unless
something was heard on it in the last five seconds. `initiateLink` no longer
leaves a pending link behind when its request could not be sent. Nothing sent
over the network changes.

## A link still being set up

**Site:** `ReticulumTransport.handleLinkProof`, `handleLinkData` (LRRTT);
`Link.startEstablishmentTimeout`.

**Python reference:** `Link.validate_proof`, `Link.rtt_packet`,
`Link.__watchdog_job`.

- A proof or LRRTT that doesn't check out is ignored, as in Python, but the link
  goes on waiting and still takes a good one. Python's `validate_proof` leaves
  the link in a state where a later proof is not looked at.
- A link opened to us gets Python's timeout, `ESTABLISHMENT_TIMEOUT_PER_HOP *
  hops + KEEPALIVE`. A link we open gets the same, where Python allows only the
  per-hop part: callers here run their own shorter budgets, and this is the
  backstop for one that went away.

## Links pinned to a TCP interface are closed when it reconnects

Not in Python, which on a desktop rarely sees a client socket replaced. On iOS
it happens on nearly every return from the background.

The far end of a `TCPInterface` is a `TCPServerInterface`, which spawns one
interface per connection, and Python forwards a link's packets only between the
two exact interfaces recorded when the link came up (`Transport.py:2143-2149`,
and `:2574` for a link that terminates there). A new socket is a new spawned
interface, so every existing link through it is dead at the hub in both
directions. Here it still read `.active` until it went stale (up to twelve
minutes) and LXMF kept reusing it. `handleInterfaceStateChange` now closes every
active or pending link whose `attachedInterfaceId` is a `TCPInterface` that has
just reported `.connected` — which `TCPInterface.transitionState` reports once
per new socket. RNode interfaces are excluded: the LoRa peer's link is bound to
its radio, not to our hop to the modem.

A pending link has no `attachedInterfaceId` until its proof arrives, so until
22 Dec 2026 none was ever closed this way and a mail check begun just before
the reconnect sat out its 30 s timeout. It now also records the interface its
request left on (`requestInterfaceId`) and is matched by that. And
`Link.close` fails the requests still waiting on the link; they used to wait
out their own timeouts, 120 s for a mailbox sync. Python leaves both to time
out.

## The TCP listener drops a client that stops reading, and holds a limited number

`TCPServerInterface` (the listening side) differs from Python's in three ways,
all so that anyone who can reach the port cannot hold the node up.

- **A send that the socket has not taken after 5 seconds disconnects that
  client** (`sendTimeout`). Python writes with a blocking `sendall` and has no
  such limit; it relies on `TCP_USER_TIMEOUT`. Here a send is awaited by the
  transport's broadcast loop, one interface at a time, so a client that never
  reads would stop every other interface being sent to once its socket and
  the queue behind it filled.
- **Disconnecting a client closes its socket there and then.** The spawned
  peer used to leave that to its transport, which did it on a queue while
  holding itself weakly and was usually deallocated first, so the socket stayed
  open and the client stayed in the server's list.
- **An optional limit on clients** (`maxClients`, nil by default so the
  conformance bridge is unchanged; Hail sets 32). Python has none. A
  connection past the limit is closed as it arrives.
- **Keepalive is set in full.** Python on macOS sets only `SO_KEEPALIVE` and
  the idle time; on Linux it also sets the interval, the probe count and
  `TCP_USER_TIMEOUT`. Accepted sockets here get all four with Python's Linux
  values: idle 5 s, interval 2 s, 12 probes, and 24 s as the connection drop
  time, which is the nearest thing `NWProtocolTCP` has to a user timeout.

## Limits on what one link, and one destination, can be made to hold

Python has neither, and a node that anyone can link to needs both.

- **A link with four responses still going out as Resources ignores further
  requests** (`Link.maxOutboundResponses`). A response too large for a packet
  is held until it is fetched or times out, and nothing stopped one link asking
  for hundreds. The refusal is silence, which is what Python does for every
  request it will not answer. It is checked before the handler runs.
- **A destination may limit its inbound links** (`Destination.maxInboundLinks`,
  nil by default). A link request past the limit is ignored. Hail sets 16
  on its page host.

- **A link may share an `InboundTransferBudget`** (`Link.setInboundTransferBudget`,
  nil by default). It refuses a transfer by its advertised size, as Python's
  LXMF does in `delivery_resource_advertised`, and caps what all its links hold
  at once. Python spools a split transfer to disk (Resource.py:712) and has no
  total; this port holds it in memory. A transfer over the size limit gets a
  reject. One there is no room for now gets silence, so the sender tries again:
  LXMF gives a rejected message up for good. Python's LXMF limit is 1 MB and
  Hail's is 100 MB (`LXMRouter.maxDeliveryBytes`). Tests:
  `InboundTransferBudgetTests`, `InboundDeliveryLimitTests`.

Three things on every link, budget or not:

- A split transfer that grows past the size its first segment advertised is
  dropped. Python doesn't check.
- One whose next segment hasn't come after ten minutes is dropped
  (`Link.inboundAssemblyTimeout`).
- A resource that arrives whole and fails its hash is concluded as failed, as
  Python does. It used to stay with the link until the link closed.

## A file is sent by reading it one segment at a time

As Python does when a Resource is given a file handle (`Resource.py:302-313`),
through `ResourcePayload.file`. Where it differs: the file's size and
modification date are recorded when the transfer is offered and checked before
each segment is read, and a file that has changed fails the transfer
(`ResourceError.sourceChanged`). Python reads whatever is there, so a file
rewritten mid-transfer arrives as a mixture of old and new.

## I2P goes through a router's SAM bridge directly, with no local tunnel

Python's `I2PInterface` runs i2plib tunnels: a local TCP listener per peer that
i2plib proxies into a SAM stream, with `I2PInterfacePeer` connecting to that
listener. `I2PInterface.swift` skips the local hop and frames HDLC straight onto
the SAM stream socket, and the router is on another machine rather than
`127.0.0.1`. The bytes on the stream, `HW_MTU` (1064), the bitrate guess
(256 kbit/s), the 15 s reconnect wait and the 110 s read timeout are Python's.
It was run against a real router, i2pd 2.61, on 1 Oct 2026: outbound and
inbound, with both ends on the one router, so not across the wider network.
That run is where the `INVALID_KEY` note in `SAM.swift` comes from. The unit
tests use a mock bridge.

Deliberate differences:

- **An over-long frame is discarded whole, not truncated.** Python stops adding
  to a frame at `HW_MTU` bytes and hands the transport the truncated frame when
  the flag arrives. `FramedTransport` (shared with TCP) holds at most
  `4 * HW_MTU` bytes while waiting for a closing flag (4256 here, 1 MiB for
  TCP, where Python's limit is `HW_MTU*2`), then discards them and skips to
  that frame's closing flag. Twice Python's TCP figure because a frame of
  `HW_MTU` bytes can double when escaped, which Python's limit would refuse if
  it arrived in pieces.

- **Keepalive every 10 s of silence, not every second.** Python's watchdog sends
  an empty frame whenever `last_write` is over 10 s old and does not update
  `last_write` when it does, so once idle it sends one a second. Here the
  keepalive counts as a write.
- **One session per connection, transient, kept across stream reconnects.**
  Python generates a destination with `DEST GENERATE` and creates the session
  with it; here `SESSION CREATE ... DESTINATION=TRANSIENT SIGNATURE_TYPE=7` does
  both. A peer that cannot be reached keeps the session; only `INVALID_ID`, or
  the session's own socket failing, starts a new one.
- **`NAMING LOOKUP` on the session socket** rather than on a socket of its own.
- **SAM timeouts exist**: 15 s to reach the router, 10 minutes for
  `SESSION CREATE`, 3 minutes for a lookup or `STREAM CONNECT`. Python waits
  indefinitely.
- **No link MTU is signalled over I2P**, which is Python's behaviour and the one
  place `nextHopInterfaceHwMtu` matches it: Python signals only for
  `AUTOCONFIGURE_MTU`/`FIXED_MTU` interfaces, and this port signals `hwMtu` for
  every other interface type.
- **Being reachable (`connectable = yes`) is `I2PListener`.** Python's server
  tunnel accepts a SAM stream and proxies it to a local TCP server that spawns
  the peer; here the accepted SAM socket is the peer's stream. One accept is
  pending at a time, as in Python's `server_loop`, and each accepted stream is
  registered with the transport before its first byte is read. Python keeps
  the destination's private key in a file under `storage/i2p`; here the caller
  supplies load and save closures, and Hail backs them with the Keychain.
  A store that cannot be read is an error, never a reason to generate a new
  key, and a key that could not be stored is not used.
- **At most 16 accepted streams at once** (`I2PListener.maxPeers`). Python has
  no limit. A caller over the limit is closed, and the listener keeps
  accepting.
- **An accept that fails keeps the session** unless the router says the
  session is gone (`INVALID_ID`) or closes the waiting accept socket. The
  streams already carried live on that session.
- **No `synthesize_tunnel` over I2P.** TCP clients send it (see "Tunnels"
  below); an I2P stream does not.
- **Links pinned to the interface are closed when its stream is replaced**, as
  for TCP above.

## Tunnels (`Sources/ReticulumSwift/Transport/TunnelSynthesis.swift`)

A TCP client can send Python's `rnstransport.tunnel.synthesize` packet, so that
a server gives a returning client its paths back (`Transport.synthesize_tunnel`).

- **The app supplies the packet**, through `TCPInterface.setConnectionPreamble`.
  It goes out once per connection, before the interface reports connected and
  so before any announce. Python sends it from `Transport.jobs` when
  `wants_tunnel` is set.
- **No `ext_payload`.** RNS 1.6 can append one. RNS 1.5 accepts only the exact
  176-byte payload, and 1.6 accepts that too, so the shorter form is sent.
- **The key is not the transport identity.** The caller passes the identity,
  and Hail derives a separate one for each server.
- **Client only.** This port ignores the packet when it receives one, and keeps
  no tunnel table.

## Announces can leave interfaces out

`ReticulumTransport.sendAnnounce(_:excluding:)` skips the named interfaces and
reports them as `.excluded`. Python has no equivalent. Hail uses it to stay
inside each server's announce allowance.

## A refused connection is told apart

`TCPTransport` reports `TransportError.connectionRefused` when the server's
machine turns a connection away, and `connectionWaiting` for everything else.
`TCPInterface.serverWasDown` says whether that happened between the last
connection and the present one. Python has no equivalent. Hail uses it to
announce again to a server that restarted. Tests: `RefusedConnectionTests`.

## Which part a hash belongs to

Python looks for an arriving part in one window from the first gap
(Resource.py:882-887) and ignores one that isn't there. This port looks from the
first gap to the end of the hashmap, among the parts still missing, and only
then at the ones it has. A part from an earlier round, asked for again after a
timeout, is therefore still taken when it comes. Before, it searched from the
first part every time. That cost more with each part of a segment, and a part
whose 4-byte hash equalled an earlier part's was taken for a repeat, so the
transfer never finished. Tests: `LargeTransferTests`.

## Token padding

`AESCBC` removes the padding itself, with Python's rule (`PKCS7.unpad`): a last
byte above 16 is refused, and nothing else about the padding is checked.
CommonCrypto, used on Apple platforms, and CryptoSwift, used elsewhere, each
have their own idea of bad padding. The HMAC is checked first either way.

## Resource metadata that fills a segment is refused

`Link.sendResource` throws when the metadata prefix (three bytes of length and
the packed metadata) is `MAX_EFFICIENT_SIZE` or more. Python allows up to
`METADATA_MAX_SIZE` (16 MiB) and then computes a negative `first_read_size`
(Resource.py:311); the receiver reads metadata from the first segment only
(Resource.py:711), so such a transfer cannot be received by either
implementation.

## UDPInterface (`Sources/ReticulumSwift/Interfaces/UDPInterface.swift`)

Counterpart of `RNS/Interfaces/UDPInterface.py`: one packet per datagram, no
framing, `DEFAULT_IFAC_SIZE` 16, bitrate guess 10 Mbit/s, frames over
`HW_MTU` 1064 (plus access code bytes) and empty datagrams dropped. Where it
differs:

- **Own broadcasts are dropped at the socket.** Python receives its own
  broadcast back and leaves it to `Transport.packet_hashlist`. Here a datagram
  whose source is the sending socket's port on one of this device's addresses
  is discarded before the transport sees it.
- **One long-lived sending socket**, bound once, instead of a new socket per
  packet. The wire is the same; the source port is stable for the session.
- **`hwMtu` reports 500, not 1064.** Python never raises a link MTU on this
  interface (`AUTOCONFIGURE_MTU` and `FIXED_MTU` are both false, so
  `Transport.next_hop_interface_hw_mtu` returns None). This port signals
  whatever `hwMtu` says in a link request, so it says the base MTU.
- **IPv4 literals only.** Python hands `forward_ip` to `sendto`, which would
  also resolve a host name. No `device` option (deriving the addresses from an
  interface name); the app always listens on every address (`0.0.0.0`).
- **A failed send reopens the sending socket once and retries**, because iOS
  reclaims a suspended app's sockets. Python logs the error and carries on
  (its sending socket is new for every packet anyway). The listening socket
  is replaced only when a read from it fails, and only after the old
  descriptor has closed, so the port is free to bind again.
- **Sockets that cannot be reopened are retried every five seconds**, with the
  interface reporting itself as reconnecting meanwhile. Python's server socket
  is opened once at start and never reopened.
- BSD sockets rather than Network.framework: Apple TN3151 says Network
  framework "does not support UDP broadcast".

## SerialInterface (`Sources/ReticulumSwift/Interfaces/SerialInterface.swift`)

Counterpart of `RNS/Interfaces/SerialInterface.py`: flag `0x7E`, escape `0x7D`
with mask `0x20`, one flag at each end of every packet, frames capped at
`HW_MTU` 564 bytes, a frame left unfinished for more than 100 ms discarded,
`DEFAULT_IFAC_SIZE` 8, defaults 9600 8N1, bitrate reported as the line speed,
half a second between opening the port and going online, and a lost port
reopened every five seconds (`StreamConnection`). Where it differs:

- **A flag straight after a flag keeps the frame open.** Python closes it as
  an empty frame. After a frame times out and its tail arrives late, that
  leaves Python treating every later closing flag as an opening one, so it
  loses every packet from then on. Here the receiver resynchronises on the
  next packet. What a sender puts on the wire is read the same either way.
- **The 100 ms timeout is checked when the next bytes arrive**, against the
  time the previous bytes were read. Python checks it on an 80 ms poll. A
  frame is dropped in the same cases, give or take the poll interval.
- **`hwMtu` reports 500**, for the reason given under UDPInterface.
- **Speeds are the standard termios rates.** pyserial also sets arbitrary
  rates on macOS with a separate ioctl; `SerialTransport` does not.
- **1.5 stop bits is not offered** (pyserial accepts it; termios has no flag
  for it, and the reference's own config parser reads `stopbits` as an int).

## KISS TNC interface (outside this package: `HailKit/Sources/UVProInterface/KISSTNCInterface.swift`)

Counterpart of `RNS/Interfaces/KISSInterface.py` and, when given a station
address, `AX25KISSInterface.py`. It is recorded here because this file is the
one list of differences from the reference. Same as Python: FEND `0xC0`, FESC
`0xDB`, TFEND `0xDC`, TFESC `0xDD`; the port nibble of the command byte is
dropped; frames are capped at `HW_MTU` 564 (580 with an AX.25 header); an
unfinished frame is discarded after 100 ms; two seconds between opening and
configuring; TX delay, TX tail, persistence, slot time and the ready command
sent in that order with defaults 350 ms, 20 ms, 64, 20 ms; flow control with a
five second give-up; `DEFAULT_IFAC_SIZE` 8; bitrate guess 1200; AX.25 UI frames
to `APZRNS-0` with control `0x03` and PID `0xF0`, and on receive the 16-byte
header is dropped unread. Where it differs:

- **The identification beacon does not re-arm itself.** Python compares the
  frame it just sent with the unpadded callsign, so a padded beacon (any
  callsign under 15 characters) starts the interval again and the station
  identifies every `id_interval` for ever once it has sent anything. Here an
  identification is sent one interval after the first packet since the last
  identification, and not again until something else is sent. That holds
  when the identification had to wait for the TNC under flow control too: it
  is queued as an identification and sent as one.
- **Packets held for the TNC are dropped when the port is lost.** Python keeps
  `packet_queue` across `reconnect_port` and sends the old packets to whatever
  answers afterwards.
- **Configuration values are KISS-escaped.** Python writes the value byte raw,
  so a persistence of 192 or 219 would put a bare FEND or FESC inside the
  command frame. `KISS.frame` escapes it.
- **Short callsigns are padded with `0x40`** (a shifted space, as AX.25
  specifies) by the existing `AX25` type, where Python pads with `0x20`. Both
  sides ignore the address bytes on receive.
- **A callsign must be letters and digits**, 3 to 6 of them. Python checks
  only the length.
- **A packet sent while the interface is not online throws**; Python drops it
  silently. The transport treats both as a packet that did not go.
- **KISS over TCP** is a bearer the Python interface does not have (it opens a
  serial port only). The bytes on the socket are the same KISS stream.
- **`hwMtu` reports 500**, for the reason given under UDPInterface.
- The 100 ms timeout and the flow-control and beacon timers are checked on
  arrival of bytes and on a 250 ms tick, not in a 50 ms polling loop.

## The msgpack decoder refuses deep nesting and counts with no bytes behind them

`unpackMsgPack` reads announce app data, requests and link packets from
strangers, and `decodeValue`/`decodeArray`/`decodeMap` recursed with no limit:
enough nested one-element arrays overran the stack. Nesting past 32 levels now
throws, and so does an array or map whose declared count is larger than the
bytes remaining (the capacity hint was already bounded; the count is now
refused outright). Python's decoder ends in a caught `RecursionError`. Covered
by `MessagePackLimitsTests`.

## Probes: a receipt its owner validates, and the responder (`rnprobe`, `respond_to_probes`)

Added for Hail's Probe tool, which matches `RNS/Utilities/rnprobe.py` on the
wire (16 random bytes in an ordinary SINGLE data packet; wait
`DEFAULT_TIMEOUT` 12 s + `first_hop_timeout`).

`ReticulumTransport.registerReceipt(hash:timeout:validating:)` is new. The
existing receipts (`registerReceipt(hash:timeout:callback:)`,
`registerProofCallback`) are concluded by *any* proof packet addressed to the
packet's truncated hash, with no signature check, and do not hand the proof
over. Python's `PacketReceipt.validate_proof` verifies the destination's
signature, ignores a proof that fails, and keeps `proof_packet`, which is how
`rnprobe` reads the RSSI/SNR/quality of the reply. The new receipt does those
three things: the owner's closure is given the proof packet (with
`receivingInterface` set) and returns whether it is good; a refused proof
leaves the receipt waiting. The older two paths are unchanged, so LXMF delivery
confirmation still accepts an unverified proof, which Python does not.
Tests: `ValidatedReceiptTests`.

The responder itself needed nothing in this package. Where it differs:

- **No proof strategy.** Python destinations default to `PROVE_NONE` and the
  probe destination sets `PROVE_ALL` (Transport.py:416). This port proves every
  SINGLE data packet delivered to any registered destination that holds private
  keys (`handleRegularData`), so `rnstransport.probe` answers by being
  registered, and so does every other destination Hail registers. A Python
  node's `nomadnetwork.node` destination stays silent to a
  probe; Hail's answer.
- **Links are not refused.** Python calls `accepts_links(False)` on the probe
  destination. This port has no such switch, so a link request to it is
  accepted and then carries nothing.
- **When it is announced.** Python announces it with the other management
  destinations, 15 s after start and every two hours. Hail announces it when
  it is switched on and with each of the device's own announces, and answers a
  path request for it at any time.
- **Proofs are implicit only** (the 64-byte signature), as before. Explicit
  proofs (hash + signature, 96 bytes) are accepted when received.

## A received segment may not be larger than its advertisement said

`Resource.assemble()` refuses a segment whose plaintext is larger than what
the advertisement allows: `MAX_EFFICIENT_SIZE` for a segment of a split
transfer, and `d` itself for an unsplit one. Python checks only the hash
(Resource.py:698), which the sender chooses, so a compressed segment can
advertise 100 bytes and decompress to 64 MB after the application accepted it
on the strength of the 100. Honest senders are unaffected: a split segment is
never more than `MAX_EFFICIENT_SIZE` and an unsplit one is exactly `d`
(Resource.py:283-318). Added for receiving files from other people (`rncp`),
where the size limit is a promise to the owner. Tests:
`testASegmentLargerThanAdvertisedIsRefused`.

The bound is handed to the decompressor (`ResourceCompression.decompress`,
`maxOutput:`), which never allocates past it, so the bomb is not produced and
then measured: before, each such segment cost up to 64 MB for a moment, on
`lxmf.delivery` as well as file receive. Test:
`testOutputPastTheCallersBoundIsRefusedAndExactlyTheBoundIsNot`.

Two fixes made alongside bring the port *into* line with Python and are not
deviations: a reject now carries the resource hash (Resource.py:159; a Python
sender ignores a reject without one, Link.py:1118), and a link that turns an
advertisement down now gives the resource a way to send that reject, which it
never had, so no reject was ever sent. Measured against `rncp`: a refused file
used to end after five advertisement retries, and now ends on the first.
Tests: `testARejectNamesItsResource`,
`testALinkThatRejectsAnAdvertisementSendsTheReject`.

That second fix first went further than Python and was recorded here as not a
deviation, which was wrong: it sent the reject for every advertisement not
accepted, including on a link with no resource strategy, where Python does
nothing (`elif self.resource_strategy == Link.ACCEPT_NONE: pass`, Link.py:1058)
and on an `ACCEPT_APP` link with no callback (Link.py:1060). The reject is now
sent only where Python sends it: an application was asked and said no
(Link.py:1064-1065). File receive, the one caller that needs the reject, sets
`.acceptApp` and its callbacks as the link request arrives, so it is unchanged.

A third fix of the same kind, found the same way: an identification is now
taken on any link that is not closed (Link.py:931, :963), where the port
required an established one. A sender identifies as soon as its own side is
active, so the identification arrives right behind the packet that establishes
this side; each inbound packet is handled on its own task
(`TransportInterfaceDelegate.interface(id:didReceivePacket:)`), and when the
identification was handled first it was dropped. Measured against `rncp`:
before, 1 to 2 files in 12 from an allowed sender were refused as anonymous;
after, 0 in 20. Test: `testAnIdentificationIsKeptOnALinkThatIsNotYetEstablished`.
That inbound packets are not handled in arrival order is the underlying
difference from Python and is not changed here.

## An inbound link request is clamped to the receiving interface

Brought into line with Python (Transport.py:2136-2155): the MTU a link request
for a local destination signals is lowered to what the receiving interface
carries, and the signalling bytes are rewritten, before the responder link is
built (`IncomingLinkRequest.clampingSignaling`, called from
`ReticulumTransport.handleLinkRequest`). Before, the responder took whatever
was asked, so an initiator on a 1 MiB Backbone path negotiated parts that
`FramedTransport` (4 x hardware MTU) drops.

One difference remains. Python clamps to `HW_MTU` only on an interface with
`AUTOCONFIGURE_MTU` or `FIXED_MTU`, and to the base 500 otherwise. This port
has no such flags and clamps to `hwMtu`, except I2P, which it holds at 500
(as `nextHopInterfaceHwMtu` does). So a request arriving on an RNode or BLE
interface may keep 508 where Python would give 500, and on a pipe 1064.
A request asking for 500, and a TCP one asking for 262144, are unchanged.
Tests: `testAnInboundLinkCannotAskForMoreThanTheInterfaceCarries`,
`testAnInboundLinkWithinTheInterfaceIsUnchanged`,
`testClampingKeepsTheModeAndLeavesAnUnsignalledRequestAlone`.

## A request handled before the LRRTT waits for it

**Site:** `Sources/ReticulumSwift/Link/Link+Request.swift` —
`handleIncomingRequest(requestID:plaintext:)`.

Python drops a request on a link that is not ACTIVE (Link.py, `handle_request`)
and handles packets in arrival order. This port does not handle them in order,
so a request sent straight after the LRRTT could be dropped although it arrived
second. It now waits up to two seconds for the handshake to finish.

The sending half is brought into line with Python: `Link.stateUpdates` reports
a link as active only once its LRRTT has been sent, as Python calls
`link_established` after sending it (Link.py, `validate_proof`). Before, a
request could be sent ahead of the LRRTT, and any peer dropped it.
Tests: `LinkEstablishedOrderTests`.

## A second Nearby link under a known name doesn't replace the first

The Bluetooth mesh handshake is a bare 16-byte identity, and a Multipeer display
name is free text. Neither proves anything, so a new link that names a peer we
already reach no longer takes that peer's place on arrival.

- **Bluetooth** (`LinkContention`). Packets go out on both links. The new one
  takes over when the old one drops, or has been quiet for 20 s while the new one
  talks. For two links in the same direction, any traffic counts as the old one
  talking. For one link each way only keepalives count, because a peer settling
  the same tie-break may still send packets on both. The tie-break itself is
  unchanged, and so is every byte on the wire. The Columba source was not
  available to check against; nothing is asked of the other side that it doesn't
  already do. Tests: `BLEIdentityClaimTests`.
- **Multipeer** (`NearbyPeerLinks`). Both links are served until one drops, two
  per name at most, seven in all.

This keeps a stranger from cutting off a live peer. It does not authenticate the
stranger, and a peer that is itself silent (suspended in the background, say) can
still be displaced. Proving identity needs a signed handshake, which is a wire
change.

Multipeer callbacks are handled in the order they came. A peer that sent data
but that the session says isn't connected is dropped when a send to it fails,
and only a real connect brings it back. So is a link that goes back to
connecting, or whose peer is found again, if it still isn't connected 20 s
later; that attempt is also cancelled. Before, it stayed registered and every
retry went to it. Tests: `MPCDeadPeerTests`, `NearbyPeerLinksTests`.

Multipeer sessions now ask for `.optional` encryption instead of `.none`. By
Apple's definition that prefers encryption and accepts a peer without it, so
older builds still connect, unencrypted.

## One Multipeer session per Nearby switch-on

A phone that had run Hail for ten hours crashed inside MultipeerConnectivity with
nine sessions alive where one is expected (#239). The crash was not reproduced,
so these close the ways a session could be left behind; they are not a proven fix.

- **A Bonjour failure restarts discovery only.** It used to replace the session as
  well, up to once a minute for as long as Bonjour kept failing, and dropped
  every connected peer each time.
- **`disconnect()` is final** for an `MPCInterface`, and takes everything down
  before its first `await`. A late `connect()` can't bring it back.
- **Two attaches that overlap leave one interface running.** `addMPCInterface`
  closes the earlier one, and `removeInterface` no longer deletes an interface
  added under the same id while the old one was closing.
- **A disconnected child lets go of the session**, and is not kept when its
  removal overtook its registration.
- **One invitation at a time per peer** (`NearbyInvitations`), and repeated
  failures back off from 2 s to a minute. It used to retry every 2 s, and two
  could be in flight to the same device.

- **An invitation with no outcome counts as failed** after 35 s and is retried.
  The framework doesn't always report one.
- **A dead link is cancelled when it is dropped**, not 20 s later, when the
  cancel could end the invitation that replaced it.
- **A link the session lists as connected can be dead**, on both sides, for
  minutes (seen on two devices, 22 Dec 2026). It is doubted when Hail was away
  for 20 s or more, when the peer was out of view that long, or when the peer
  invites us. Unless data comes over it, the session is replaced: never during a
  transfer (16 kB a second or more), and at most once a minute. Accepted risk: someone
  nearby who copies a peer's ID can reset idle links this way. They relink.
- **Coming back to the front** (`returnedToForeground(after:)`) also drops links
  the session no longer lists and restarts discovery.
- **The side that doesn't invite does so after 45 s** if the other one hasn't.
- Every decision not to invite is logged with its reason.
- **Data from a peer that is still connecting is held** (32 packets at most) and
  delivered in order when it connects, or after 20 s if it never reports that.
  A disconnect discards it. `MPCPeerInterface` also keeps packets that come
  before the transport has registered it; they used to be lost.

- **Calls into `MCSession` run on a queue of their own** (`NearbySession`), never on
  an actor. While the framework set up one peer, such a call seems to have waited
  for it, 7 to 10 s and once for good, and Nearby stopped for every device (Night,
  22 Dec 2026; read from logs and code, no stack trace). Who is connected is kept
  from the callbacks and checked with the framework, for half a second at most,
  where a peer it dropped without a callback would matter.
- **A call that hasn't returned in 20 to 25 s** means the session is stuck. Waiting
  sends fail and one new session is opened. The more earlier ones still haven't
  come back, the longer until the next: a minute, then two, up to about half an
  hour, and none beyond eight. The peer that was being set up is left alone for 2
  minutes, then 4 and so on, until it connects.
- **An invitation or an answer that waited its turn is dropped** if the peer has
  connected meanwhile. Traffic measured while calls were held up doesn't count as
  idle, so a paused transfer keeps its session.
- A call that takes a second or more is logged with its name.

`MPCSessionCount` logs each session opened and freed, with the number still in
memory. Tests: `NearbyInvitationsTests`, `OverlappingRemovalTests`,
`NearbySessionTests`, and `MPCSessionLifetimeTests`, which needs Apple's framework.

## A direct link keeps its route

`PathTable.record` takes a fresher announce with more hops, as upstream does,
but while a Bluetooth, Multipeer or local network link straight to that peer is
up it takes only the contents (ratchet, app data, blob) and keeps the direct
route. Upstream's rule assumes one announce goes out everywhere with one blob.
Hail announces to each joining peer separately (#259), so a relayed copy of the
last one looked newer, and a 5 MB file went through a third device while the
direct link stood idle (22 Dec 2026). When the link goes down, or the route is
marked unresponsive or expires, upstream's rule applies again.

An announce over such a link may also be up to 5 s older than the relayed one
whose route it replaces: a joining peer announces to both a moment apart, and
either can land first. An expired route counts as unknown, so a relay's answer
with an announce already seen is used (the same change as in #339).

## The application can hold back the proof of what it could not keep

**Site:** `ReticulumTransport.setOwnerSendsProofs(for:)`, `handleRegularData`;
`ResourceCallbacks.resourceAssembled`, `Link.handleResourceData`;
`Resource.makeProof()`.

**Python reference:** `Destination.set_proof_strategy` (`PROVE_NONE`,
`PROVE_APP`, `PROVE_ALL`) lets the application decide for a packet.
`Resource.assemble` proves a transfer before the application hears of it, with
no way to decline.

**Swift change:** a destination whose owner has said it sends its own proofs is
not proven by the transport. An inbound resource's last segment is proven after
`resourceAssembled` returns true, which is the default; earlier segments are
proven at once, as before. False leaves it unproven, which the sender sees as a
lost proof. Two consequences: a last segment whose metadata cannot be read, or
that arrives out of order, is no longer proven, and a proof that fails to send
no longer keeps `resourceConcluded` from being called.

Tests: `ResourceAssembledTests`, and `SaveFailureTests` in LXMF-swift.

## Our own announces report what happened on each interface

`ReticulumTransport.sendAnnounce(_:)` takes the same path as `send(packet:)`
and returns an `AnnounceSendReport`: sent, queued by the bandwidth cap, not
connected, filtered or failed, per interface. Python has no equivalent. What
goes on the wire is unchanged. Tests: `AnnounceSendReportTests`.

## Large transfers keep a fast link full

What goes on the wire is Python's, and either end works with a Python peer or
an older build. What differs is when it is sent, and only once a link has shown
it is fast (two rounds above `RATE_FAST`). A radio still gets one round at a
time, as in Python (Resource.py:907-937).

- **Requests overlap.** Python asks for a window of parts and asks again when
  all of them have come. A fast link is asked for more when half the window is
  left. The window doubles for as long as that makes the rounds faster, where
  Python adds one part a round.
- **No further ahead than a Python sender can answer.** It serves only the
  parts from 75 before the last hashmap boundary it was asked about
  (Resource.py:1057), so nothing is asked for more than 75 parts past the first
  gap, and the next hashes only when that floor will not pass the gap.
- **A lost part is asked for as soon as eight later ones have come,** not when
  the round times out. Transfer deadlines are checked every 250 ms while one is
  running, and the rate they are worked out from is measured up to the last
  part. It was measured up to now, so a part lost early in a transfer was never
  asked for again.
- **A segment does not wait for the one before it.** Python advertises segment
  2 when segment 1 is proven, which leaves the line idle for two round trips
  per megabyte. Up to `SEGMENTS_ON_WIRE` are sent at once here. A Python
  receiver appends segments to a file as they finish, so the last part of each
  is held until the one before it is proven, and they can only finish in order.
- **Only the part that finishes a segment can fail it.** Python handles a
  link's packets one at a time. Here they overlap, so a late copy from an
  earlier segment can be turned down while this one is being put together, and
  that must not end the transfer. Test: `ResourceAssembledTests`.
- **What one transfer learned about the link starts the next.** Python carries
  the window over (Resource.py:219-224); this carries the ceiling as well.

`AutoInterface` allows 8192 bytes where Python has 1196, and Multipeer
Connectivity 16384. Both ends clamp a link to the smaller (see "An inbound link
request is clamped to the receiving interface"), so a link to Python or an
older build stays at 1196. Above one Ethernet frame the system splits the
datagram. A send that finds the system's queue full waits for room; it used to
throw, and the part was lost.

Tests: `FastTransferTests`, `LargeTransferTests`.

## A link uses the best interface a peer was heard on, and its packet size

Python has no order among interfaces, and none of this applies until the app
installs one (`PathTable.setInterfacePriority`), apart from the second point.

- **The same announce on a better interface moves the route.** A peer in reach
  over Bluetooth and Wi-Fi is heard on both. Python, and this port until now,
  keeps whichever copy came first (`AnnounceHandler.process`,
  `PathTable.adoptBetterCopy`). The announce has to be the same one, already
  validated, at no more hops.
- **A link request asks for the packet size of the interface it leaves by.**
  Python reads it when the link is created (Link.py `__init__`), which is the
  same moment there. Here a stamp can take seconds in between, and a request can
  wait for a new route when the saved one names an interface that is gone. The
  link ID and the stamp leave these bytes out (`askingForRouteMtu`).
- **`hasFasterRoute(to:than:)`** tells LXMF that a link could be replaced by one
  on a better interface.
- **A link packet over 500 bytes is not broadcast when the link's interface is
  gone.** The send throws instead. Python never broadcasts one; this port does
  for small packets.

Tests: `RouteMtuTests`.

## Our own announces wait for the announce airtime limit, and are sent after it

Python never holds back an announce made on this device: only relayed ones
(`packet.hops > 0`, Transport.py:1825) meet the 2% limit. This port holds both,
because on a phone's radio our own are most of the announces there are. Until
now a held one went out only on a relaying device, and only in a second when it
also had something to relay. `ReticulumTransport` now wakes when the limit
allows, on every device, and sends one held announce per interface at a time.

A held announce of ours must not get the address blocked. RNS 1.6.2 nodes take
one an hour per address and forgive five early ones (`AnnounceRateTable`,
Storage.py), so `AnnounceAllowance` counts ours per interface the same way, and
a held one that would use the last early place waits until an hour after the
last accepted one. Announces sent at once are counted but never delayed.

A held announce of ours is dropped, not sent, when a newer one for the same
address goes out first, when the address is unregistered, and when the interface
is down as its turn comes, because the app announces again on reconnect. Relayed
ones still wait out a reconnect, and are dropped when relaying is switched off.
Tests: `HeldAnnounceTests`.

## A Bluetooth packet may end on any length

A 16-byte write is a peer's identity in the BLE handshake, and both ends drop
one that comes later. A packet whose last fragment was 16 bytes with its header
therefore never arrived, and its stale pieces spoiled the packets after it.

- `BLEFragmenter.fragment` never makes one: the fragment before it gives a byte
  to the last. Any reassembler accepts that, because it joins by sequence.
- `BLEPeerInterface` and the peripheral handshake in `BLEInterface` recognise
  one from an older sender by its header (`BLEFragmenter.isLastPiece`).
- `BLEReassembler` drops a packet that lost a fragment when the next packet's
  first fragment arrives, instead of dropping the new packet too. That holds
  whichever fragment was lost, the first included.

Tests: `BLEFragmentationTests`.

## A Bluetooth peer that names itself again gets our identity again

When a peer's app restarts, iOS can keep the Bluetooth link between the two
phones up, so nothing reports a disconnect. The new process writes its identity on
a link we already know, and that write was ignored as a repeat. If we send on our
own outgoing link, the new process has no record of it and drops everything there
until it gets our identity, so messages waited until the link was rebuilt (Night
and Day, 24 Dec 2026: 81 to 130 s).

`BLEPeerInterface.answerRepeatedIdentity` writes our identity on that link again,
at most once in 10 s, because the peer may answer the same way. No wire change.
Test: `BLEIdentityClaimTests.testAPeerThatNamesItselfAgainHearsOurIdentityAgain`.

The restarted app has also forgotten our announce, so it has no route to us over
that link and may use a longer one. `BLEInterface` therefore reports a peer that
names itself again (`onPeerReturned`), and `ReticulumTransport` calls
`onInterfacePeerSpawned` for it as for a new peer, which is when an app announces.
The app decides how often. Test: `testAPeerWhoseAppRestartedJoinsAgain`.

## The Bluetooth driver finds a restarted app's service again

When the app on the other iPhone restarts, its old mesh service is removed and the
new process publishes another one, while the Bluetooth link between the phones can
stay up. Apple says the characteristics of a changed service can no longer be used.
The driver never implemented `peripheral(_:didModifyServices:)`, so it went on
writing to the old ones, without an error.

`CoreBluetoothBLEDriver` now looks the service up again on the same link, carries on
with the new characteristics and writes our identity, which the new process needs
before it accepts anything there. The link isn't cancelled, because a lost link puts
the peer's address on the 60 s back-off. A failed identity write is now logged.
Android's stand-in for CoreBluetooth doesn't report service changes yet.

## A server that comes back is noticed sooner

Python retries a TCP connection every five seconds. This library doubles the
wait up to five minutes, to spare a phone's battery and the server. Doubling
also meant that a server down for two minutes could go unnoticed for more than
two more. `TCPInterface` now doubles up to 16 seconds and then grows by a
quarter (`ExponentialBackoff.doublingLimit`), so past the first minutes the wait
is about a third of the outage so far or less. The five-minute cap and the 25 percent spread are as
before. Radios keep their own shorter delays. Tests: `ExponentialBackoffTests`.

## One outgoing transfer at a time on a link

This is Python's own rule: `Resource.__advertise_job` holds an advertisement
back while the link has an outgoing resource. This library offered every
transfer at once. Python's receiving side hands each part to every resource on
the link, and `Resource.receive_part` puts one it has just proven back to
"transferring", so its owner never sees it finished: a mailbox acknowledged a
long text and then dropped it, without a word to the sender.

`Link.sendResource` still returns at once. A transfer that has to wait stays
`.queued`, where no deadline runs, and goes out when the one before it is
proven, refused, cancelled or timed out. A split transfer keeps its turn to its
last segment. When the link closes, those still waiting end as `.failed` with
`Resource.neverOffered` set, and with `offerWentUnanswered` too if the transfer
ahead of them met silence.

Tests: `ResourceTurnTests`.

## A link request works out its keys and link ID once

`LinkRequest` derived both public keys, and from them the link ID, each time they
were read, and the side that opened a link reads the ID for every packet. In a call
that was about 4.5% of the processor (Night, 25 Dec 2026). They are now worked out
when the request is made. What goes over the network is the same. Test:
`LinkRequestTests.testTheLinkIdIsWorkedOutOnce`.

## A link knows its connection as soon as it is asked for

`handleLinkRequest` told a link which interface its request came in on only after
the destination's link callback had run. It now does so before, because calls
share the room for links that aren't up yet between the connections. What goes
over the network is the same. Test:
`CallAttackTests.testALinkKnowsItsConnectionFromTheStart`.

## An identity keeps its public keys

`Identity` worked its public keys out from the private ones on every read, and
`hash` reads both. Comparing 10,000 path table entries with the app's own
addresses did that tens of thousands of times: 32 of the 45 seconds of CPU of a
start by push on an iPhone (29 December 2026), where iOS allows 48 in a minute.
They are now stored when the identity is made, as Python does. The keys and
hashes are the same.

## A Bluetooth restore identifier only where the app may use one

CoreBluetooth ends an app that makes a central with a restore identifier and
doesn't list `bluetooth-central` under `UIBackgroundModes`. Hail for Vision Pro
doesn't list it, so turning on Nearby there closed the app. The identifier is now
left out unless the app declares the mode (`BluetoothRestoration`). Nothing
changes on iPhone, iPad or Mac. Test: `BluetoothRestorationTests`.
