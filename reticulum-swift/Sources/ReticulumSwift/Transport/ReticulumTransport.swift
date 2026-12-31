// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  ReticulumTransport.swift
//  ReticulumSwift
//
//  Central transport actor for Reticulum packet routing.
//  Dispatches outbound packets to interfaces and routes inbound packets
//  to local destinations.
//
//  This is the core routing engine that connects:
//  - Interfaces (TCP connections to relays)
//  - PathTable (routing information from announces)
//  - Destinations (local registered destinations)
//  - CallbackManager (packet delivery to app)
//

import Foundation
import CryptoKit
import OSLog
import Security

// MARK: - Interface Protocol

/// Protocol for network interfaces that can send and receive packets.
///
/// This protocol abstracts the interface layer so ReticulumTransport
/// can work with any interface type (TCP, UDP, etc.).
///
/// TCPInterface (created in Plan 04-03) will implement this protocol.
public protocol NetworkInterface: AnyObject, Sendable {
    /// Unique identifier for this interface
    var id: String { get }

    /// Interface configuration
    var config: InterfaceConfig { get }

    /// Current connection state
    var state: InterfaceState { get }

    /// Hardware MTU for this interface (default 500).
    /// Used during link MTU discovery to negotiate larger payloads.
    var hwMtu: Int { get }

    /// A radio-rate bearer (LoRa, packet radio, serial TNC) where every byte is airtime. RNS 1.6
    /// stamps on path requests are skipped here until receivers enforce them (1.6.2).
    var isLowBandwidth: Bool { get }

    /// Radio signal strength (dBm) for the most recent reception, or nil on a
    /// bearer that has none. Defaulted in the extension below.
    ///
    /// **These three must be declared here, not only in the extension.** A
    /// member that exists solely in a protocol extension is dispatched
    /// statically: `interfaces[id]` is typed `any NetworkInterface`, so the
    /// call bound to the extension's `nil` and an override on a radio interface
    /// was never reached. The stats were being read off the radio once a second
    /// and discarded at the type system.
    var radioRssi: Double? { get }

    /// Signal-to-noise ratio (dB) for the most recent reception. See `radioRssi`.
    var radioSnr: Double? { get }

    /// A bearer-specific link quality figure, where one is genuinely measured.
    /// See `radioRssi`.
    var radioQuality: Double? { get }

    /// Connect to the interface
    func connect() async throws

    /// Disconnect from the interface
    func disconnect() async

    /// Send data through the interface
    func send(_ data: Data) async throws

    /// Whether this interface puts bytes on the air itself.
    ///
    /// `false` for a parent that only manages children — the BLE and
    /// Multipeer meshes and the local network each register a parent for
    /// discovery and lifecycle, and spawn one child per peer that does the
    /// actual sending. Broadcasting to such a parent as well as to its children
    /// either does nothing at all (BLE's parent `send` is empty) or sends the
    /// same packet to every peer a second time (the local network's parent
    /// loops over the same children the caller is already iterating).
    ///
    /// Declared here rather than only in the extension below, for the reason
    /// spelled out on `radioRssi`: a member that exists solely in a protocol
    /// extension is dispatched statically, so an override would never be seen
    /// through `any NetworkInterface`.
    var transmitsDirectly: Bool { get }

    /// Set the delegate for receiving events
    func setDelegate(_ delegate: InterfaceDelegate) async
}

/// Default hwMtu for interfaces that don't override it.
extension NetworkInterface {
    public var hwMtu: Int { 500 }
    public var isLowBandwidth: Bool { false }

    /// E16: Radio signal strength (RSSI) for the most recent reception.
    /// Override in radio interfaces (e.g., RNodeInterface). Default: nil (not a radio).
    public var radioRssi: Double? { nil }

    /// E16: Radio signal-to-noise ratio for the most recent reception.
    /// Override in radio interfaces. Default: nil.
    public var radioSnr: Double? { nil }

    /// E16: Radio link quality metric for the most recent reception.
    /// Override in radio interfaces. Default: nil.
    public var radioQuality: Double? { nil }

    /// Most interfaces are the thing that transmits. Only the mesh parents
    /// override this — see the declaration above.
    public var transmitsDirectly: Bool { true }
}

// MARK: - ReticulumTransport Actor

/// Central transport actor for Reticulum packet routing.
///
/// ReticulumTransport is the core routing engine that:
/// - Dispatches outbound broadcast packets (HEADER_1) to all interfaces
/// - Dispatches outbound routed packets (HEADER_2) via path table lookup
/// - Routes inbound packets to registered local destinations
/// - Manages interface lifecycle (add/remove)
/// - Registers destinations for packet delivery
///
/// Example usage:
/// ```swift
/// let transport = ReticulumTransport()
///
/// // Add an interface
/// let interface = await TCPInterface(config: config)
/// await transport.addInterface(interface)
///
/// // Register a destination
/// let dest = Destination(identity: myIdentity, appName: "myapp")
/// await transport.registerDestination(dest)
///
/// // Send a packet
/// try await transport.send(packet: myPacket)
/// ```
/// Entry in the per-interface announce bandwidth queue.
/// Matches Python's announce_queue entry format (Interface.py:~246).
/// Supports destination dedup (update-only-if-newer) and min-hop-first drain priority.
struct AnnounceQueueEntry {
    let destination: Data       // 16-byte destination hash
    let time: Date              // Arrival time
    let hops: UInt8             // Hop count at time of queuing
    let emitted: UInt64         // Emission timestamp from random blob bytes[5:10]
    let encoded: Data           // Full encoded packet bytes
    let isOwn: Bool             // Announced by this device, not relayed for another

    /// Extract emission timestamp from an announce packet's data payload.
    /// Python: Transport.announce_emitted(packet) reads random_blob at
    /// data[KEYSIZE//8 + NAME_HASH_LENGTH//8 : +10], then extracts bytes[5:10]
    /// as a big-endian timestamp.
    static func announceEmitted(from packetData: Data) -> UInt64 {
        // random_blob is at offset 80 (64 pubkeys + 16 name hash), length 10
        let blobOffset = 80
        guard packetData.count >= blobOffset + 10 else { return 0 }
        let blob = packetData.subdata(in: blobOffset..<(blobOffset + 10))
        return PathEntry.emissionTimestamp(from: blob)
    }
}

public actor ReticulumTransport {

    // MARK: - Properties

    /// Path table for routing lookups
    // Public for the embedding app's interface-priority policy — see
    // PathTable.setInterfacePriority. Was internal upstream.
    public let pathTable: PathTable

    /// Callback manager for packet delivery
    private let callbackManager: DefaultCallbackManager

    /// Announce handler for processing received announces
    private let announceHandler: AnnounceHandler

    /// Announce table for scheduled retransmissions (Python Transport.announce_table)
    private let announceTable = AnnounceTable()

    /// Whether this node acts as a transport node.
    /// When enabled, all valid announces are rebroadcast.
    /// When disabled, only announces for local destinations are rebroadcast.
    /// Reference: Python Transport.py:1741 (RNS.Reticulum.transport_enabled())
    public var transportEnabled: Bool = false

    /// Local transport identity hash (16 bytes).
    /// Used as transport_id in HEADER_2 retransmissions.
    /// Set when transport mode is enabled.
    public var transportIdentityHash: Data?

    /// What this node has carried for other people since it started relaying.
    public private(set) var relayCounters = RelayCounters()

    /// Record one forwarded packet. Called from the forwarding paths.
    func countForward(bytes: Int, isAnnounce: Bool = false, now: Date = Date()) {
        if isAnnounce {
            relayCounters.announcesRelayed += 1
        } else {
            relayCounters.packetsForwarded += 1
            relayCounters.bytesForwarded += bytes
        }
        relayCounters.lastForwardAt = now
        relayCounters.linksCarried = linkTable.count
    }

    /// Task handle for periodic announce retransmission
    private var retransmissionTask: Task<Void, Never>?

    /// Task handle for the upkeep a node that doesn't relay still needs.
    private var housekeepingTask: Task<Void, Never>?

    /// Registered interfaces by ID
    private var interfaces: [String: any NetworkInterface] = [:]

    /// Delegate wrappers for each interface (needed to prevent deallocation)
    private var delegateWrappers: [String: TransportDelegateWrapper] = [:]

    /// Interfaces that manage children instead of transmitting themselves.
    ///
    /// Belt and braces alongside `NetworkInterface.transmitsDirectly`: the
    /// three parent types are registered through their own `add…Interface`
    /// methods here, so the transport can record what they are without waiting
    /// for each interface file to adopt the property.
    private var nonTransmittingInterfaces: Set<String> = []

    /// Whether a broadcast should include this interface.
    ///
    /// A parent that fans out to children is not a second way to the mesh; it
    /// is the same way, counted twice. See `NetworkInterface.transmitsDirectly`.
    private func interfaceTransmitsDirectly(_ id: String) -> Bool {
        if nonTransmittingInterfaces.contains(id) { return false }
        return interfaces[id]?.transmitsDirectly ?? true
    }

    /// Declare that an interface does — or does not — transmit on its own.
    ///
    /// The mesh parents are registered automatically when they are added. This
    /// exists for the case that inverts it: an `AutoInterface` running in
    /// tunnel mode owns the socket itself and has no children to fan out to, so
    /// a host that installs an outbound hook must say so, or the local network
    /// stops carrying announces entirely.
    public func setTransmitsDirectly(id: String, _ transmits: Bool) {
        if transmits {
            nonTransmittingInterfaces.remove(id)
        } else {
            nonTransmittingInterfaces.insert(id)
        }
    }

    /// Registered local destinations by hash
    private var destinations: [Data: Destination] = [:]

    /// Destinations whose owner sends the proofs. See `setOwnerSendsProofs(for:)`.
    private var ownerProvenDestinations: Set<Data> = []

    /// Logger for transport events
    private let logger: Logger

    // MARK: - Link Management Properties

    /// Active links indexed by link ID
    private var activeLinks: [Data: Link] = [:]

    /// Pending link requests awaiting PROOF (indexed by link ID)
    private var pendingLinks: [Data: Link] = [:]

    /// Destination link callbacks: destHash -> callback when link is established
    /// Used by LXMF to set up resource handling on inbound links
    private var destinationLinkCallbacks: [Data: @Sendable (Link) async -> Void] = [:]

    // MARK: - Packet Proof Properties

    /// Pending packet proof callbacks (key = full 32-byte packet hash).
    /// When a link DATA packet proof arrives, the continuation is resumed with `true`.
    /// On timeout, resumed with `false`.
    /// A list, because one packet can be waited for from more than one place;
    /// each wait has its own timeout, found again by its id.
    /// `expected` is what a proof is checked against before it counts.
    private var pendingPacketProofs: [Data: [(id: UUID, expected: ExpectedProof, continuation: CheckedContinuation<Bool, Never>)]] = [:]

    /// Proof callbacks for sent packets (key = truncated packet hash, 16 bytes).
    /// When a PROOF arrives for a registered hash and its signature is the
    /// receiver's, the callback is invoked to notify the sender (e.g., LXMF
    /// delivery proof → message state = delivered). Any other proof leaves the
    /// entry waiting, as in Python's `PacketReceipt.validate_proof`.
    /// Entries expire after 5 minutes.
    private var pendingProofCallbacks: [Data: (expected: ExpectedProof, callback: @Sendable () async -> Void, registeredAt: Date)] = [:]

    // MARK: - Path Request Properties

    /// Timestamps of recent path requests for throttling
    var pathRequestTimestamps: [Data: Date] = [:]

    /// Cooldown period between path requests for same destination (seconds)
    /// E2: Changed from 5s to match Python Transport.PATH_REQUEST_MI = 20s
    private let pathRequestCooldown: TimeInterval = TransportConstants.PATH_REQUEST_MI

    /// Packets waiting for path discovery
    private var pendingPackets: [Data: [Packet]] = [:]

    /// Maximum packets to queue per destination
    private let maxPendingPacketsPerDestination: Int = 10

    /// PLAIN destination for receiving path requests from other nodes
    private var pathRequestDestination: Destination?

    /// C14: Per-interface earliest time the next announce can be sent (bandwidth cap)
    private var announceAllowedAt: [String: Date] = [:]

    /// The interfaces whose announce cap is holding announces right now, and
    /// when each is released. Read-only, for a screen that has to say how long
    /// an announce will wait (Hail's radio pairing check counts it down rather
    /// than guessing). Past release times are left out.
    public func announceHolds(now: Date = Date()) -> [String: Date] {
        announceAllowedAt.filter { $0.value > now }
    }

    /// C16: Held announces — announces deferred for path request responses (stub)
    /// Key = destination hash, Value = announce packet held until next retransmission cycle.
    /// Low priority for iOS single-interface client.
    private var heldAnnounces: [Data: Packet] = [:]

    /// E5: Per-interface announce queues for when an interface cannot carry an
    /// announce yet — its bandwidth cap is spent, or it is not connected.
    /// Python (Interface.py:246) drains min-hop first, deduplicates by destination
    /// (updating only if newer emission timestamp).
    private var announceQueues: [String: [AnnounceQueueEntry]] = [:]

    /// How many announces one interface may hold while it cannot send.
    ///
    /// Python's `MAX_QUEUED_ANNOUNCES` is 16384, which is a daemon's number: a
    /// server with a disk and no battery, holding for a network of thousands.
    /// This runs on a phone, the queue is per interface, and every entry keeps
    /// the whole encoded packet — so a UV-Pro that spends an afternoon
    /// reconnecting could otherwise hold megabytes of announces nobody will
    /// ever want. Entries dedupe by destination, so this is a ceiling on
    /// *distinct devices heard while one connection was down*, and 256 is far
    /// more than a mesh anybody is standing in the middle of.
    private static let maxQueuedAnnouncesPerInterface = 256

    /// Wakes when the next held announce may go out. Without it, only a
    /// relaying device, which has a loop running, would ever send one.
    private var announceQueueWake: Task<Void, Never>?

    /// What nodes still accept of our own announces, by interface and address.
    private var announceAllowances: [String: [Data: AnnounceAllowance]] = [:]

    /// Hold an announce for an interface that cannot carry it right now.
    ///
    /// Dedupes by destination and keeps the higher emission timestamp, which is
    /// what makes the queue survive an outage without growing per announce: ten
    /// announces from the same peer while the radio is down are one entry, and
    /// it is the newest one.
    ///
    /// Expired entries are dropped here as well as in the drain, because the
    /// drain skips an interface that is not connected — so a queue belonging to
    /// something that has been down all day is never otherwise swept.
    private func enqueueAnnounce(destination: Data, hops: UInt8, emitted: UInt64,
                                 encoded: Data, isOwn: Bool, on id: String, now: Date = Date()) {
        var queue = announceQueues[id] ?? []
        queue.removeAll { now.timeIntervalSince($0.time) > TransportConstants.QUEUED_ANNOUNCE_LIFE }

        let entry = AnnounceQueueEntry(destination: destination, time: now,
                                       hops: hops, emitted: emitted, encoded: encoded,
                                       isOwn: isOwn)

        if let existing = queue.firstIndex(where: { $0.destination == destination }) {
            // Python: only replace if this announce is the newer one.
            if emitted > queue[existing].emitted {
                queue[existing] = entry
            }
        } else {
            // Full: drop the oldest rather than the newest. Python drops the
            // arrival, which is right for a queue capped in the thousands and
            // wrong for one capped in the hundreds — the peer that just
            // announced is the one somebody is most likely to be waiting for,
            // and the oldest entry is the one closest to expiring anyway.
            if queue.count >= Self.maxQueuedAnnouncesPerInterface,
               let oldest = queue.indices.filter({ !queue[$0].isOwn })
                   .min(by: { queue[$0].time < queue[$1].time }) {
                queue.remove(at: oldest)
            }
            queue.append(entry)
        }

        announceQueues[id] = queue
        scheduleAnnounceQueueWake()
    }

    /// When this entry may go out on this interface, its place in the queue aside.
    private func releaseTime(of entry: AnnounceQueueEntry, on id: String) -> Date {
        let capSpentUntil = announceAllowedAt[id] ?? .distantPast
        guard entry.isOwn, let allowance = announceAllowances[id]?[entry.destination] else { return capSpentUntil }
        return max(capSpentUntil, allowance.heldAnnounceMayGoAt)
    }

    /// Sleep until the first held announce may go out, then send what is due.
    ///
    /// Only connected interfaces count. One that is down has nothing to wake
    /// for: our own announces aren't kept for it, and relayed ones are sent by
    /// the retransmission loop once it is back.
    private func scheduleAnnounceQueueWake() {
        announceQueueWake?.cancel()
        announceQueueWake = nil
        let due = announceQueues.compactMap { id, queue -> Date? in
            guard interfaces[id]?.state == .connected, interfaceTransmitsDirectly(id) else { return nil }
            return queue.map { releaseTime(of: $0, on: id) }.min()
        }.min()
        guard let due else { return }
        let delay = max(0.01, due.timeIntervalSinceNow)
        announceQueueWake = Task { [weak self] in
            do { try await Task.sleep(for: .seconds(delay)) } catch { return }
            await self?.announceQueueWoke()
        }
    }

    /// Lets go of the wake first: queueing another announce while this one is
    /// being sent replaces the wake, and must not cancel the send.
    private func announceQueueWoke() async {
        announceQueueWake = nil
        await drainAnnounceQueues()
    }

    /// One of our own announces went out on an interface: count it against what
    /// nodes accept, and drop a held one it replaces.
    private func ownAnnounceSent(_ destination: Data, emitted: UInt64, on id: String, at now: Date) {
        announceAllowances[id, default: [:]][destination, default: AnnounceAllowance()].recordSent(at: now)
        announceQueues[id]?.removeAll { $0.isOwn && $0.destination == destination && $0.emitted <= emitted }
        if announceQueues[id]?.isEmpty == true { announceQueues[id] = nil }
    }

    /// E11: Per-interface announce ingress timestamps for storm detection
    private var announceIngressTimestamps: [String: [Date]] = [:]
    private let ingressDequeSize = 6

    /// E12: Pending local path requests (dest hash → receiving interface ID)
    private var pendingLocalPathRequests: [Data: String] = [:]

    /// E13: Receipts whose owner checks the proof before it counts.
    ///
    /// Python's `PacketReceipt.validate_proof` verifies the signature and
    /// keeps the proof packet (`receipt.proof_packet`), which is how `rnprobe`
    /// reads the signal the reply arrived with. Keyed by truncated packet
    /// hash; a proof that fails validation leaves the receipt waiting for a
    /// real one.
    private var validatedReceipts: [Data: (validate: @Sendable (Packet) async -> Bool, timeout: Date)] = [:]

    /// E16: Radio stats caching
    private var radioRssiCache: [(packetHash: Data, value: Double)] = []
    private var radioSnrCache: [(packetHash: Data, value: Double)] = []
    private var radioQualityCache: [(packetHash: Data, value: Double)] = []
    private let maxRadioCacheSize = 512

    /// The radio readings recorded for one received packet.
    ///
    /// The caches above are written on every reception and were read by
    /// nothing, which is why every per-peer signal meter in the app falls back
    /// to hop-count arithmetic: the only figures reaching the app were the
    /// *interface's* last reception from anyone, stamped identically onto every
    /// peer heard through it. Keyed by packet hash is the right granularity —
    /// it is this announce, from this peer, on this bearer — and it was
    /// already being kept.
    ///
    /// Python exposes the same thing as `get_packet_rssi`/`_snr`/`_q`
    /// (Reticulum.py), which `Link.__update_phy_stats` and
    /// `LXMRouter.delivery_packet` both consult.
    public struct PacketRadioStats: Sendable {
        public let rssi: Double?
        public let snr: Double?
        public let quality: Double?

        public init(rssi: Double?, snr: Double?, quality: Double?) {
            self.rssi = rssi
            self.snr = snr
            self.quality = quality
        }

        public var isEmpty: Bool { rssi == nil && snr == nil && quality == nil }
    }

    /// The radio reading from each peer's most recent announce.
    ///
    /// Deliberately in memory and not in the path table. A signal figure is a
    /// statement about one reception a moment ago; persisting it across launches
    /// would put a reading from last week on screen under a live-looking meter,
    /// which is the class of thing this whole area keeps getting wrong. An empty
    /// map after a cold start is correct — nothing has been heard yet.
    private var announceRadioStats: [Data: PacketRadioStats] = [:]

    /// What this peer's last announce measured, if it arrived on a radio.
    public func radioStats(forAnnouncedDestination destination: Data) -> PacketRadioStats? {
        announceRadioStats[destination]
    }

    /// The radio stats cached for a given packet hash, if any were recorded.
    ///
    /// A linear scan over at most `maxRadioCacheSize` entries, searched newest
    /// first because the caller is always asking about a packet that has just
    /// arrived. Non-radio bearers record nothing, so this returns empty stats
    /// for them rather than zeroes.
    public func radioStats(forPacketHash hash: Data) -> PacketRadioStats {
        func newest(in cache: [(packetHash: Data, value: Double)]) -> Double? {
            cache.last(where: { $0.packetHash == hash })?.value
        }
        return PacketRadioStats(
            rssi: newest(in: radioRssiCache),
            snr: newest(in: radioSnrCache),
            quality: newest(in: radioQualityCache)
        )
    }

    /// Dedup cache for path request tags (matching Python max_pr_tags=32000)
    private var discoveryPrTags: [Data] = []
    private let maxPrTags = 32000

    /// Pending discovery path requests (for forwarding, keyed by dest hash)
    private var discoveryPathRequests: [Data: (timeout: Date, requestingInterfaceId: String?)] = [:]

    /// Path request constants matching Python Transport.py
    private static let PATH_REQUEST_GRACE: TimeInterval = 0.4
    private static let PATH_REQUEST_TIMEOUT: TimeInterval = 15.0

    // (Removed `lastReceivedInterfaceId` global — the path-request handler
    // now receives the inbound interface id directly through the callback
    // chain via `packet.receivingInterface`. The old global raced when any
    // other packet arrived between handler dispatch and the async
    // handler's read, which let the hub leak path-response announces to
    // peers other than the asker.)

    // MARK: - Transport Table Properties

    /// Link transport table: link_id → entry.
    /// Populated when forwarding LINKREQUESTs; used for PROOF routing and DATA forwarding.
    /// Python reference: Transport.py ~line 1482
    var linkTable: [Data: LinkTableEntry] = [:]

    /// Reverse transport table: truncated_packet_hash → entry.
    /// Populated when forwarding non-link DATA; used for PROOF routing back.
    /// Python reference: Transport.py ~line 1551
    var reverseTable: [Data: ReverseTableEntry] = [:]

    /// Packet dedup hashlist: rotating sets of seen packet hashes.
    /// Python reference: Transport.py ~line 1230
    let packetHashlist = PacketHashlist()

    /// E8: Cached IFAC signing seeds per interface.
    /// Key = interface ID, Value = 32-byte Ed25519 signing seed (bytes 32-63 of ifac_key).
    /// Uses Ed25519Pure (deterministic RFC 8032) for IFAC interop with Python.
    private(set) var ifacSigningSeeds: [String: Data] = [:]

    /// Called when a peer-spawning interface (AutoInterface / BLEInterface /
    /// MPCInterface) accepts a new peer. Distinct from `onInterfaceConnected`:
    /// `onInterfacePeerSpawned` fires on the *parent's* peer-add hook the
    /// moment a peer is registered, before the peer's own transport
    /// necessarily reaches `.connected`. App-side this is the right hook for
    /// "fire an announce when a new peer joins" so the new peer learns us
    /// even if their TCP/UDP child handshake races our state-change observer.
    /// Also fires for a Bluetooth peer that names itself again on a link that
    /// stayed up: its app restarted, and it has to learn us once more.
    private var onInterfacePeerSpawned: (@Sendable (String) async -> Void)?

    /// Called after an interface is gone, a peer's own or a whole connection.
    private var onInterfaceRemoved: (@Sendable (String) async -> Void)?

    /// See `onInterfaceRemoved`.
    public func setOnInterfaceRemoved(_ callback: (@Sendable (String) async -> Void)?) {
        self.onInterfaceRemoved = callback
    }

    /// Called when any registered interface (or peer-child interface)
    /// transitions to `.connected`. This includes TCP reconnects, RNode
    /// reconnects, and the `.connected` transition of peer-children spawned
    /// by AutoInterface / BLEInterface. App-side this is the hook for
    /// "fire an announce on every (re)connect of a stable interface" — for
    /// peer-spawn semantics use `onInterfacePeerSpawned` instead.
    private var onInterfaceConnected: (@Sendable (String) async -> Void)?

    /// Set the callback for when a peer is spawned on AutoInterface /
    /// BLEInterface / MPCInterface. See `onInterfacePeerSpawned`.
    public func setOnInterfacePeerSpawned(_ callback: (@Sendable (String) async -> Void)?) {
        self.onInterfacePeerSpawned = callback
    }

    /// Set the callback for when any interface transitions to `.connected`.
    /// See `onInterfaceConnected`.
    public func setOnInterfaceConnected(_ callback: (@Sendable (String) async -> Void)?) {
        self.onInterfaceConnected = callback
    }

    /// Compatibility shim: the legacy `setOnInterfaceAdded` registered a
    /// single callback that was invoked from BOTH the peer-spawn paths and
    /// the state-change-to-connected path. Existing callers that haven't
    /// been migrated to the split callbacks above get the same behavior by
    /// having this setter wire the same closure to both new hooks.
    @available(*, deprecated, message: "Use setOnInterfacePeerSpawned and/or setOnInterfaceConnected for granular control")
    public func setOnInterfaceAdded(_ callback: (@Sendable (String) async -> Void)?) {
        self.onInterfacePeerSpawned = callback
        self.onInterfaceConnected = callback
    }

    /// Diagnostic callback for packet receive events (set by app layer).
    public var onDiagnostic: (@Sendable (String) -> Void)?

    // MARK: - Announces heard

    private var announceHeardContinuation: AsyncStream<Data>.Continuation?

    /// Every announce this node accepts, by destination hash — including ones
    /// that change nothing.
    ///
    /// **Distinct from `PathTable.pathUpdates`, and that distinction is the
    /// point.** The path table yields only when a path is new, better, expired,
    /// or carries a newer timebase; a peer re-announcing from where it already
    /// was yields nothing, correctly, because nothing about the route changed.
    ///
    /// An announce *feed* is a different question — "who is out there and are
    /// they still talking" — and building it on path updates made a busy hub,
    /// where most announces are rebroadcasts of a stable picture, read as a
    /// dead mesh.
    ///
    /// Carries the destination hash alone: everything else about the peer is
    /// already in the path table, and a second copy travelling by another route
    /// is how two sources of truth start.
    public nonisolated var announcesHeard: AsyncStream<Data> {
        AsyncStream { continuation in
            Task { await self.setAnnounceHeardContinuation(continuation) }
        }
    }

    private func setAnnounceHeardContinuation(_ continuation: AsyncStream<Data>.Continuation) {
        self.announceHeardContinuation = continuation
        continuation.onTermination = { @Sendable _ in
            Task { await self.clearAnnounceHeardContinuation() }
        }
    }

    private func clearAnnounceHeardContinuation() {
        self.announceHeardContinuation = nil
    }

    /// Set the diagnostic callback (actor-isolated setter for cross-actor access).
    public func setOnDiagnostic(_ callback: @escaping @Sendable (String) -> Void) {
        self.onDiagnostic = callback
    }

    // MARK: - Initialization

    /// Create a new transport with optional dependency injection.
    ///
    /// - Parameters:
    ///   - pathTable: Path table for routing (defaults to new empty table)
    ///   - callbackManager: Callback manager for delivery (defaults to new manager)
    public init(
        pathTable: PathTable = PathTable(),
        callbackManager: DefaultCallbackManager = DefaultCallbackManager()
    ) {
        self.pathTable = pathTable
        self.callbackManager = callbackManager
        self.announceHandler = AnnounceHandler(pathTable: pathTable)
        self.logger = Logger(subsystem: "net.reticulum", category: "Transport")
    }

    // MARK: - Interface Management

    /// Add a network interface.
    ///
    /// The interface will be connected automatically and registered for events.
    ///
    /// - Parameter interface: Interface to add
    /// - Throws: InterfaceError if connection fails
    public func addInterface(_ interface: any NetworkInterface) async throws {
        let id = interface.id
        logger.info("Adding interface: \(id, privacy: .public)")

        // Store the interface
        interfaces[id] = interface
        startHousekeeping()
        pathTable.directLinks.added(interface)

        // E8: Cache IFAC Ed25519 signing seed if interface has IFAC configured
        // Python: ifac_identity = Identity.from_bytes(ifac_key) → signing key = bytes[32:64]
        if let ifacKey = interface.config.ifacKey, interface.config.ifacSize > 0, ifacKey.count == 64 {
            let signingSeed = ifacKey[32..<64]
            ifacSigningSeeds[id] = Data(signingSeed)
            logger.info("IFAC signing seed cached for interface \(id, privacy: .public), ifacSize=\(interface.config.ifacSize, privacy: .public)")
        }

        // Create and store delegate wrapper to forward events to this actor
        let wrapper = TransportDelegateWrapper(transport: self, interface: interface)
        delegateWrappers[id] = wrapper

        // Set wrapper as delegate
        await interface.setDelegate(wrapper)

        // Connect the interface
        try await interface.connect()

        logger.info("Interface \(id, privacy: .public) added and connected")
    }

    /// Remove a network interface.
    ///
    /// The interface will be disconnected before removal.
    ///
    /// - Parameter id: Interface ID to remove
    public func removeInterface(id: String) async {
        await removeInterface(id: id, only: nil)
    }

    /// Remove `id` only if it is still `instance`. A peer that drops and
    /// reconnects reuses its id, and the add and remove run as separate tasks
    /// in either order; without this check a late remove of the old child
    /// deletes the new one, leaving a link that reports up and carries nothing
    /// (Night and iPad mini, 5 Dec 2026).
    public func removeInterface(id: String, only instance: (any NetworkInterface)?) async {
        guard let interface = interfaces[id],
              instance.map({ ($0 as AnyObject) === (interface as AnyObject) }) ?? true else {
            logger.warning("Attempted to remove non-existent interface: \(id, privacy: .public)")
            return
        }

        logger.info("Removing interface: \(id, privacy: .public)")
        pathTable.directLinks.removed(id)
        await interface.disconnect()
        // Another may have been added under this id during the await. Deleting
        // that one would leave it running with nobody able to stop it (#239).
        guard let current = interfaces[id],
              (current as AnyObject) === (interface as AnyObject) else { return }
        interfaces.removeValue(forKey: id)
        delegateWrappers.removeValue(forKey: id)
        ifacSigningSeeds.removeValue(forKey: id)
        // Everything else keyed by interface id goes with it. A BLE or
        // Multipeer mesh spawns and drops a child per peer, so an id that is
        // never coming back must not leave a queue of announces behind it —
        // that is a leak measured in peers seen, not in peers connected.
        announceQueues.removeValue(forKey: id)
        announceAllowedAt.removeValue(forKey: id)
        announceAllowances.removeValue(forKey: id)
        nonTransmittingInterfaces.remove(id)
        await onInterfaceRemoved?(id)
    }

    /// Add an AutoInterface with peer lifecycle management.
    ///
    /// AutoInterface spawns sub-interfaces for each discovered peer.
    /// This method registers the parent for state tracking and wires up
    /// callbacks so discovered peers are automatically added to / removed
    /// from this transport.
    ///
    /// - Parameter autoInterface: The AutoInterface to add
    /// - Throws: InterfaceError if connection fails
    public func addAutoInterface(_ autoInterface: AutoInterface) async throws {
        let parentId = autoInterface.id
        logger.info("Adding AutoInterface: \(parentId, privacy: .public)")

        // Register parent for state tracking
        interfaces[parentId] = autoInterface
        startHousekeeping()
        // …but not as somewhere to send. Its children do the transmitting, and
        // `AutoInterface.send` loops over those same children — so a broadcast
        // that included the parent would reach every peer on the local network
        // twice.
        nonTransmittingInterfaces.insert(parentId)
        let wrapper = TransportDelegateWrapper(transport: self)
        delegateWrappers[parentId] = wrapper
        await autoInterface.setDelegate(wrapper)

        // Wire peer lifecycle callbacks
        await autoInterface.setPeerCallbacks(
            onPeerAdded: { [weak self] peer in
                guard let self = self else { return }
                Task {
                    try? await self.addInterface(peer)
                    await self.onInterfacePeerSpawned?(peer.id)
                }
            },
            onPeerRemoved: { [weak self] peerId in
                guard let self = self else { return }
                Task {
                    await self.removeInterface(id: peerId)
                }
            }
        )

        // Start the interface (discovery begins)
        try await autoInterface.connect()
        logger.info("AutoInterface \(parentId, privacy: .public) connected")
    }

    /// Add a BLEInterface with peer lifecycle management.
    ///
    /// BLEInterface spawns sub-interfaces for each connected BLE mesh peer.
    /// This method registers the parent for state tracking and wires up
    /// callbacks so discovered peers are automatically added to / removed
    /// from this transport.
    ///
    /// - Parameter bleInterface: The BLEInterface to add
    /// - Throws: InterfaceError if connection fails
    public func addBLEInterface(_ bleInterface: BLEInterface) async throws {
        let parentId = bleInterface.id
        logger.info("Adding BLEInterface: \(parentId, privacy: .public)")

        // Register parent for state tracking
        interfaces[parentId] = bleInterface
        startHousekeeping()
        // …but not as somewhere to send. Its children do the transmitting;
        // `BLEInterface.send` is empty, so a broadcast that included the parent
        // would be counted as forwarded and never leave the device.
        nonTransmittingInterfaces.insert(parentId)
        let wrapper = TransportDelegateWrapper(transport: self)
        delegateWrappers[parentId] = wrapper
        await bleInterface.setDelegate(wrapper)

        // Wire peer lifecycle callbacks
        await bleInterface.setPeerCallbacks(
            onPeerAdded: { [weak self] peer in
                guard let self = self else { return }
                Task {
                    try? await self.addInterface(peer)
                    await self.onInterfacePeerSpawned?(peer.id)
                }
            },
            onPeerRemoved: { [weak self] peerId in
                guard let self = self else { return }
                Task {
                    await self.removeInterface(id: peerId)
                }
            },
            // A peer whose app restarted holds none of our announces, though
            // the link never went down here.
            onPeerReturned: { [weak self] peerId in
                guard let self = self else { return }
                Task { await self.onInterfacePeerSpawned?(peerId) }
            }
        )

        // Start the interface (advertising + scanning begins)
        try await bleInterface.connect()
        logger.info("BLEInterface \(parentId, privacy: .public) connected")
    }

    #if canImport(MultipeerConnectivity)
    /// Add an MPCInterface with peer lifecycle management.
    ///
    /// MPCInterface spawns sub-interfaces for each connected Multipeer Connectivity peer.
    /// This method registers the parent for state tracking and wires up
    /// callbacks to add/remove child interfaces as peers connect/disconnect.
    public func addMPCInterface(_ mpcInterface: MPCInterface) async throws {
        let parentId = mpcInterface.id
        logger.info("Adding MPCInterface: \(parentId, privacy: .public)")

        // Two attaches can overlap (a restore at launch and the Nearby switch).
        // Close the earlier one: replaced without that, it runs on unseen.
        while let earlier = interfaces[parentId] {
            await removeInterface(id: parentId, only: earlier)
        }

        // Register parent for state tracking
        interfaces[parentId] = mpcInterface
        startHousekeeping()
        // …but not as somewhere to send. Its children do the transmitting, and
        // `MPCInterface.send` broadcasts to the whole session — so a broadcast
        // that included the parent would reach every peer twice.
        nonTransmittingInterfaces.insert(parentId)
        let wrapper = TransportDelegateWrapper(transport: self)
        delegateWrappers[parentId] = wrapper
        await mpcInterface.setDelegate(wrapper)

        // Wire peer lifecycle callbacks
        await mpcInterface.setPeerCallbacks(
            onPeerAdded: { [weak self] peer in
                guard let self = self else { return }
                Task {
                    try? await self.addInterface(peer)
                    // The add and the remove are separate tasks. A peer that
                    // was removed first is disconnected by now; don't keep it.
                    guard await peer.state == .connected else {
                        await self.removeInterface(id: peer.id, only: peer)
                        return
                    }
                    await self.onInterfacePeerSpawned?(peer.id)
                }
            },
            onPeerRemoved: { [weak self] peer in
                guard let self = self else { return }
                Task {
                    await self.removeInterface(id: peer.id, only: peer)
                }
            }
        )

        // Start the interface (advertising + browsing begins)
        try await mpcInterface.connect()
        logger.info("MPCInterface \(parentId, privacy: .public) connected")
    }
    #endif

    /// Get an interface by ID.
    ///
    /// - Parameter id: Interface ID
    /// - Returns: Interface if found, nil otherwise
    public func getInterface(id: String) -> (any NetworkInterface)? {
        return interfaces[id]
    }

    /// Number of registered interfaces.
    public var interfaceCount: Int {
        interfaces.count
    }

    /// Interfaces that could actually carry a packet right now.
    ///
    /// Distinct from `interfaceCount`, and the distinction matters: a registered
    /// interface that has not reached `.connected` is skipped by the send path
    /// *without an error*, so a caller checking only for registration can send
    /// into nothing and be told it succeeded.
    public var connectedInterfaceCount: Int {
        interfaces.values.filter { $0.state == .connected }.count
    }

    /// All interface IDs.
    public var interfaceIds: [String] {
        Array(interfaces.keys)
    }

    /// Snapshot of a registered interface's key properties.
    public struct InterfaceSnapshot: Sendable {
        public let id: String
        public let name: String
        public let type: InterfaceType
        public let state: InterfaceState
        /// True if this is an AutoInterfacePeer (spawned sub-interface)
        public let isAutoInterfacePeer: Bool
        /// True if this is a BLEPeerInterface (spawned BLE mesh sub-interface)
        public let isBLEPeerInterface: Bool
        /// For AutoInterfacePeers, the peer's IPv6 link-local address.
        /// For BLEPeerInterfaces, the peer's identity hex.
        public let peerAddress: String?
        /// Last error description (if interface failed to connect)
        public let lastErrorDescription: String?
    }

    /// Resolve an interface ID to a human-readable name.
    ///
    /// Returns the interface config name (e.g. "Relay Server", "Auto Discovery")
    /// or a formatted type name if the interface is no longer registered.
    /// For AutoInterface peers, includes the peer address.
    public func getInterfaceName(for interfaceId: String) async -> String? {
        if let iface = interfaces[interfaceId] {
            if let peer = iface as? AutoInterfacePeer {
                let addr = peer.peerAddress
                return "AutoInterface [\(addr)]"
            }
            if let blePeer = iface as? BLEPeerInterface {
                let identityHex = blePeer.peerIdentityHex
                return "BLE [\(identityHex.prefix(8))]"
            }
            let config = iface.config
            return "\(config.name) (\(config.type.rawValue.uppercased()))"
        }
        // Interface might have been removed — try to infer from ID pattern
        if interfaceId.hasPrefix("auto-") {
            // AutoInterface peer: "auto-auto0-fe80::..."
            let parts = interfaceId.split(separator: "-", maxSplits: 2)
            if parts.count >= 3 {
                return "AutoInterface [\(parts[2])]"
            }
            return "AutoInterface"
        }
        if interfaceId.hasPrefix("ble-") {
            let parts = interfaceId.split(separator: "-", maxSplits: 2)
            if parts.count >= 3 {
                return "BLE [\(parts[2])]"
            }
            return "BLE Mesh"
        }
        if interfaceId.hasPrefix("tcp") {
            return "TCP"
        }
        if interfaceId.hasPrefix("rnode") {
            return "RNode"
        }
        return nil
    }

    /// Get a snapshot of all registered interfaces and their states.
    public func getInterfaceSnapshots() async -> [InterfaceSnapshot] {
        var snapshots: [InterfaceSnapshot] = []
        for (_, iface) in interfaces {
            let state = iface.state
            let config = iface.config
            // Get error description from TCPInterface if available
            let errorDesc: String?
            if let tcp = iface as? TCPInterface {
                errorDesc = await tcp.lastErrorDescription
            } else if let i2p = iface as? I2PInterface {
                errorDesc = await i2p.lastErrorDescription
            } else {
                errorDesc = nil
            }
            if let peer = iface as? AutoInterfacePeer {
                let addr = peer.peerAddress
                snapshots.append(InterfaceSnapshot(
                    id: iface.id,
                    name: config.name,
                    type: config.type,
                    state: state,
                    isAutoInterfacePeer: true,
                    isBLEPeerInterface: false,
                    peerAddress: addr,
                    lastErrorDescription: errorDesc
                ))
            } else if let blePeer = iface as? BLEPeerInterface {
                let identityHex = blePeer.peerIdentityHex
                snapshots.append(InterfaceSnapshot(
                    id: iface.id,
                    name: config.name,
                    type: config.type,
                    state: state,
                    isAutoInterfacePeer: false,
                    isBLEPeerInterface: true,
                    peerAddress: identityHex,
                    lastErrorDescription: errorDesc
                ))
            } else {
                snapshots.append(InterfaceSnapshot(
                    id: iface.id,
                    name: config.name,
                    type: config.type,
                    state: state,
                    isAutoInterfacePeer: false,
                    isBLEPeerInterface: false,
                    peerAddress: nil,
                    lastErrorDescription: errorDesc
                ))
            }
        }
        return snapshots.sorted { $0.id < $1.id }
    }

    // MARK: - Destination Registration

    /// Register a local destination for packet delivery.
    ///
    /// Once registered, packets addressed to this destination will be
    /// delivered via the callback manager.
    ///
    /// - Parameter destination: Destination to register
    /// Check if a destination hash is registered.
    public func isDestinationRegistered(_ hash: Data) -> Bool {
        destinations[hash] != nil
    }

    /// Return hex hashes of all registered destinations (for diagnostics).
    public func registeredDestinationHashes() -> [String] {
        destinations.keys.map { $0.map { String(format: "%02x", $0) }.joined() }
    }

    /// Return hex hashes of all registered link callbacks (for diagnostics).
    public func registeredLinkCallbackHashes() -> [String] {
        destinationLinkCallbacks.keys.map { $0.map { String(format: "%02x", $0) }.joined() }
    }

    /// Local destinations that must not answer a path request. Hail patch,
    /// for linked devices: several devices hold one identity, and only the one
    /// that announces it may give out a route to it.
    private var silentDestinations: Set<Data> = []

    /// Stop, or start again, answering path requests for a local destination.
    /// Packets for it are still received.
    public func setSilent(_ silent: Bool, destination hash: Data) {
        if silent { silentDestinations.insert(hash) } else { silentDestinations.remove(hash) }
    }

    /// Leave confirming packets to the owner of a destination.
    ///
    /// `handleRegularData` proves every SINGLE packet it hands over, as soon as
    /// it has handed it over. An owner that can fail to keep what it was given
    /// says so here and sends the proof itself, once it has it. Set before the
    /// destination is registered, so no packet is proven in between.
    public func setOwnerSendsProofs(for destinationHash: Data) {
        ownerProvenDestinations.insert(destinationHash)
    }

    public func registerDestination(_ destination: Destination) {
        let hash = destination.hash
        destinations[hash] = destination
        destination.setCallbackManager(callbackManager)

        let hexFull = hash.map { String(format: "%02x", $0) }.joined()
        logger.info("registerDestination: hash=\(hexFull), destinations count=\(self.destinations.count)")
    }

    /// Register a callback for when a link is established to a destination.
    ///
    /// This is used by LXMF to set up resource handling (strategy + callbacks)
    /// on inbound links to delivery destinations.
    ///
    /// Reference: Python Transport.register_destination_link_callback()
    ///
    /// - Parameters:
    ///   - destHash: Destination hash to register callback for
    ///   - callback: Callback invoked when a link is established to this destination
    /// Stop configuring inbound links for a destination.
    ///
    /// The counterpart to `registerDestinationLinkCallback`, which had none.
    /// Without it a destination taken out of service keeps configuring every
    /// link that arrives for it — accepting resources, installing callbacks —
    /// so it goes on doing the work it was withdrawn from.
    public func removeDestinationLinkCallback(for destHash: Data) {
        destinationLinkCallbacks.removeValue(forKey: destHash)
        let hex = destHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        logger.info("Removed link callback for destination \(hex)")
    }

    public func registerDestinationLinkCallback(for destHash: Data, callback: @escaping @Sendable (Link) async -> Void) {
        destinationLinkCallbacks[destHash] = callback
        let hex = destHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        logger.info("Registered link callback for destination \(hex)")
    }

    /// Unregister a local destination.
    ///
    /// Packets addressed to this destination will no longer be delivered.
    ///
    /// - Parameter hash: 16-byte destination hash
    public func unregisterDestination(hash: Data) {
        ownerProvenDestinations.remove(hash)
        if destinations.removeValue(forKey: hash) != nil {
            let hexPrefix = hash.prefix(4).map { String(format: "%02x", $0) }.joined()
            logger.info("Unregistered destination: \(hexPrefix, privacy: .public)...")
        }
        // An address that is gone must not be announced later.
        for id in announceQueues.keys {
            announceQueues[id]?.removeAll { $0.isOwn && $0.destination == hash }
        }
    }

    /// Check if a destination hash is registered locally.
    ///
    /// - Parameter hash: 16-byte destination hash
    /// - Returns: true if destination is registered
    public func isLocalDestination(_ hash: Data) -> Bool {
        return destinations[hash] != nil
    }

    /// Number of registered destinations.
    public var destinationCount: Int {
        destinations.count
    }

    // MARK: - Link Management

    /// Look up the HW_MTU of the next-hop interface for a destination.
    /// Matches Python Transport.next_hop_interface_hw_mtu().
    public func nextHopInterfaceHwMtu(for destinationHash: Data) async -> Int? {
        guard let pathEntry = await pathTable.lookup(destinationHash: destinationHash) else {
            return nil
        }
        guard let iface = interfaces[pathEntry.interfaceId] else {
            return nil
        }
        // Python returns HW_MTU only for interfaces with AUTOCONFIGURE_MTU or
        // FIXED_MTU (Transport.next_hop_interface_hw_mtu), and I2PInterfacePeer
        // has neither: a link over I2P runs at the base MTU. Signalling 1064
        // would have a Python hub pass frames its own reader truncates there.
        if iface is I2PInterface { return nil }
        return iface.hwMtu
    }

    /// Initiate a link to a destination.
    ///
    /// Creates a new outbound Link, registers it as pending, and sends the
    /// LINKREQUEST packet. The link will be moved to active once PROOF is received.
    ///
    /// - Parameters:
    ///   - destination: Target destination
    ///   - identity: Local identity for authentication
    /// - Returns: The created Link actor
    /// - Throws: TransportError if destination has no known path
    /// The link request cost `destination` announced (RNS 1.6), read back from the announce
    /// payload cached with its path, so it survives a relaunch with the path table.
    func announcedLinkCost(for destinationHash: Data) async -> Double? {
        guard let entry = await pathTable.lookup(destinationHash: destinationHash),
              let raw = entry.announceData,
              let parsed = try? AnnounceValidator.parse(data: raw, destinationHash: destinationHash,
                                                        hasRatchet: entry.ratchet != nil) else { return nil }
        return parsed.announcedLinkCost
    }

    public func initiateLink(to destination: Destination, identity: Identity) async throws -> Link {
        // Check we have a path to the destination
        guard await pathTable.hasPath(for: destination.hash) else {
            throw TransportError.noPathAvailable(destinationHash: destination.hash)
        }

        // Query next-hop interface HW_MTU for link MTU discovery
        let hwMtu = await nextHopInterfaceHwMtu(for: destination.hash)
        let destHex = destination.hash.prefix(8).map { String(format: "%02x", $0) }.joined()
        logger.info("[MTU_DISCOVERY] dest=\(destHex, privacy: .public), hwMtu=\(String(describing: hwMtu), privacy: .public)")
        if hwMtu == nil {
            // Debug: log why lookup failed
            if let pathEntry = await pathTable.lookup(destinationHash: destination.hash) {
                let ifaceId = pathEntry.interfaceId
                let registered = Array(interfaces.keys)
                logger.info("[MTU_DISCOVERY] pathEntry.interfaceId='\(ifaceId, privacy: .public)', registered=\(registered.joined(separator: ","), privacy: .public)")
            } else {
                logger.info("[MTU_DISCOVERY] No path entry found (despite hasPath check)")
            }
        }

        // Create link with interface HW_MTU for MTU negotiation
        // RNS 1.6: a destination that announced a link request cost wants a stamped key.
        // Material is `destination_hash | ephemeral signing public key` (Link.py `__initiate`).
        var stamped: (encryption: Curve25519.KeyAgreement.PrivateKey, signing: Curve25519.Signing.PrivateKey)?
        if Stamps.stampLinkRequests, let cost = await announcedLinkCost(for: destination.hash), cost > 0 {
            // The cost is the other side's say-so, and every retry would pay
            // it again. Refused before any work when it can't be met in time.
            guard cost <= Stamps.highestLinkCostTried else {
                logger.notice("Link request to \(destHex, privacy: .public) not tried: it asks for a stamp of cost \(cost, privacy: .public)")
                throw TransportError.stampGenerationFailed(destinationHash: destination.hash)
            }
            let signing = Curve25519.Signing.PrivateKey()
            let material = destination.hash + signing.publicKey.rawRepresentation
            let deadline = Date().addingTimeInterval(Stamps.linkStampTimeout)
            let key = await Task.detached(priority: .userInitiated) {
                Stamps.generateStampedKey(material: material, cost: cost, shouldStop: { Date() > deadline || Task.isCancelled })
            }.value
            guard let key, let enc = try? Curve25519.KeyAgreement.PrivateKey(rawRepresentation: key.privateKey) else {
                logger.notice("Stamp generation for link request to \(destHex, privacy: .public) timed out or failed")
                throw TransportError.stampGenerationFailed(destinationHash: destination.hash)
            }
            stamped = (enc, signing)
        }
        let link = Link(destination: destination, identity: identity, hwMtu: hwMtu, stampedKeys: stamped)

        // Set send callback - routes via attached interface when known
        // The Link builds complete packets (with header, context, etc.)
        await link.setSendCallback { [weak self, weak link] packetBytes in
            guard let self = self else { throw TransportError.notConnected }
            let ifaceId = await link?.attachedInterfaceId
            try await self.sendRawBytes(packetBytes, interfaceId: ifaceId)
        }

        // Get packet FIRST so we can use it to compute link_id
        let packet = try await link.getLinkRequestPacket()
        let packetRaw = packet.encode()

        // Compute link_id from the ACTUAL packet that will be sent
        // Python RNS formula (Link.link_id_from_lr_packet):
        //   hashable_part = packet.get_hashable_part()  # = (raw[0] & 0x0F) + raw[2:]
        //   if len(packet.data) > Link.ECPUBSIZE:       # ECPUBSIZE = 64 bytes
        //       diff = len(packet.data) - Link.ECPUBSIZE
        //       hashable_part = hashable_part[:-diff]   # Trim signaling bytes
        //   return truncated_hash(hashable_part)
        var hashable = Data()
        hashable.append(packetRaw[0] & 0x0F)
        hashable.append(contentsOf: packetRaw[2...])
        let hashablePreTrim = hashable.count

        let ecPubSize = 64
        let dataLength = packetRaw.count - 19  // header(2) + dest(16) + context(1)
        if dataLength > ecPubSize {
            let trimCount = dataLength - ecPubSize
            hashable = hashable.dropLast(trimCount)
        }
        let hashablePostTrim = hashable.count
        let actualLinkId = Hashing.truncatedHash(Data(hashable))

        // Also get the link's cached link_id for comparison
        let cachedLinkId = await link.linkId

        let actualHex = actualLinkId.prefix(8).map { String(format: "%02x", $0) }.joined()
        let cachedHex = cachedLinkId.prefix(8).map { String(format: "%02x", $0) }.joined()
        let packetDestHex = packet.destination.prefix(8).map { String(format: "%02x", $0) }.joined()
        let packetRawHex = packetRaw.map { String(format: "%02x", $0) }.joined()
        let hashableHex = Data(hashable).map { String(format: "%02x", $0) }.joined()

        logger.debug("LINKREQUEST raw len=\(packetRaw.count): \(packetRawHex)")
        logger.debug("LINKREQUEST hashable pre=\(hashablePreTrim), post=\(hashablePostTrim): \(hashableHex)")
        logger.debug("LINKREQUEST dest=\(packetDestHex), actualLinkId=\(actualHex), cachedLinkId=\(cachedHex)")

        // Use the ACTUAL link_id computed from the packet that will be sent
        let linkId = actualLinkId
        let actualFullHex = actualLinkId.map { String(format: "%02x", $0) }.joined()
        logger.debug("Registering pending link: linkId=\(actualHex) (full: \(actualFullHex)), pendingLinks before: \(self.pendingLinks.count)")
        await link.setRequestInterface(pathTable.lookup(destinationHash: destination.hash)?.interfaceId)
        pendingLinks[linkId] = link
        let afterKeys = pendingLinks.keys.map { $0.map { String(format: "%02x", $0) }.joined() }
        logger.debug("pendingLinks after: \(self.pendingLinks.count), keys=\(afterKeys)")

        // A backstop, well past what any caller waits: nothing else ends a link
        // whose proof never comes, or whose caller went away.
        let hops = await pathTable.lookup(destinationHash: destination.hash)?.hopCount ?? 1
        await link.startEstablishmentTimeout(LinkConstants.establishmentTimeout(hops: Int(hops)))
        await link.markRequestSent()
        let linkState = await link.state
        logger.debug("Link marked as sent, state=\(String(describing: linkState)). Sending LINKREQUEST packet...")
        await logRoute(of: "link request", to: destination.hash)
        do {
            try await send(packet: packet)
        } catch {
            // Nobody gets this link back, so nobody else would clear it away.
            pendingLinks.removeValue(forKey: linkId)
            await link.close(reason: .transportError)
            throw error
        }
        logger.info("LINKREQUEST sent successfully, waiting for PROOF")

        return link
    }

    /// Register an existing link (for inbound links - Phase 6+).
    ///
    /// - Parameter link: Link to register as active
    public func registerLink(_ link: Link) async {
        let linkId = await link.linkId
        activeLinks[linkId] = link
    }

    /// Unregister a link.
    ///
    /// Removes the link from both active and pending collections.
    ///
    /// - Parameter linkId: Link identifier (16 bytes)
    public func unregisterLink(linkId: Data) {
        activeLinks.removeValue(forKey: linkId)
        pendingLinks.removeValue(forKey: linkId)
    }

    /// Get a link by ID.
    ///
    /// Searches both active and pending links.
    ///
    /// - Parameter linkId: Link identifier (16 bytes)
    /// - Returns: Link if found, nil otherwise
    public func getLink(linkId: Data) -> Link? {
        return activeLinks[linkId] ?? pendingLinks[linkId]
    }

    /// Number of active links.
    public var activeLinkCount: Int {
        activeLinks.count
    }

    /// The active links, as references, for a read-only look at each one's
    /// own figures (round trip, MTU). Synchronous on purpose: it copies the
    /// table in one step with no suspension point, so it can't block the
    /// transport or let its work interleave or reorder. Each link's figures
    /// are then read on that link, outside the transport.
    public func activeLinksSnapshot() -> [Link] {
        Array(activeLinks.values)
    }

    /// Test seam: the links still waiting for a proof.
    var pendingLinksForTesting: [Link] { Array(pendingLinks.values) }

    /// Number of pending links.
    public var pendingLinkCount: Int {
        pendingLinks.count
    }

    /// Number of links this node is the *middle* of, right now.
    ///
    /// Distinct from `activeLinkCount`, which counts links this node is an
    /// endpoint of — the conversations it is having, not the ones it is
    /// carrying for other people. A relay's owner means this one.
    ///
    /// Live, which is the point. `RelayCounters.linksCarried` samples the same
    /// table but only inside `countForward`, so it holds whatever the table
    /// said the last time a packet happened to cross — stale by however long
    /// the mesh has been quiet, and zero on a relay that has links but has not
    /// forwarded anything yet.
    ///
    /// Validated only. An entry is written when a LINKREQUEST is forwarded and
    /// `validated` flips when the LINKPROOF comes back the other way, so the
    /// unvalidated ones are handshakes in flight — real, but not yet carrying
    /// anything. Counting them would let a card say it is carrying a link that
    /// is about to be culled at `proofTimeout` without ever having passed a
    /// byte. `cullTransportTables` removes both kinds on their own schedules,
    /// so this needs no expiry of its own.
    public var relayedLinkCount: Int {
        linkTable.values.count { $0.validated }
    }

    // MARK: - Packet Proof Handling

    /// Wait for a proof that a link DATA packet was delivered.
    ///
    /// Registers the packet's full hash and suspends until either:
    /// - A matching proof arrives (returns `true`)
    /// - The timeout expires (returns `false`)
    ///
    /// Used by propagation send to confirm the propagation node accepted the message.
    ///
    /// - Parameters:
    ///   - expected: The sent packet's hash, and the key its proof must be signed with
    ///   - timeout: Maximum time to wait for proof (seconds)
    /// - Returns: `true` if a valid proof was received, `false` on timeout
    public func waitForPacketProof(_ expected: ExpectedProof, timeout: TimeInterval = 15) async -> Bool {
        let packetHash = expected.packetHash
        return await withCheckedContinuation { continuation in
            let id = UUID()
            pendingPacketProofs[packetHash, default: []].append((id: id, expected: expected, continuation: continuation))

            // Start timeout task
            Task { [weak self] in
                try? await Task.sleep(for: .seconds(timeout))
                guard let self = self else { return }
                if let cont = await self.removePacketProof(for: packetHash, id: id) {
                    cont.resume(returning: false)
                }
            }
        }
    }

    /// Remove and return one wait for a packet's proof (actor-isolated helper).
    private func removePacketProof(for hash: Data, id: UUID) -> CheckedContinuation<Bool, Never>? {
        guard let index = pendingPacketProofs[hash]?.firstIndex(where: { $0.id == id }) else { return nil }
        let waiter = pendingPacketProofs[hash]?.remove(at: index)
        if pendingPacketProofs[hash]?.isEmpty == true { pendingPacketProofs.removeValue(forKey: hash) }
        return waiter?.continuation
    }

    /// Register a callback to be invoked when a delivery proof arrives for a sent packet.
    ///
    /// Used by LXMF to receive delivery confirmations for opportunistic and
    /// direct messages. The callback is invoked once, when a proof signed with
    /// the expected key arrives, then removed. A proof that doesn't verify is
    /// ignored and the callback goes on waiting.
    /// Callbacks expire after 5 minutes if no proof arrives.
    ///
    /// - Parameters:
    ///   - expected: The sent packet's hash, and the key its proof must be signed with
    ///   - callback: Closure to invoke when proof arrives
    public func registerProofCallback(_ expected: ExpectedProof, callback: @Sendable @escaping () async -> Void) {
        let truncatedHash = expected.truncatedHash
        let hex = truncatedHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        logger.debug("Registered proof callback for \(hex), total=\(self.pendingProofCallbacks.count + 1)")
        pendingProofCallbacks[truncatedHash] = (expected: expected, callback: callback, registeredAt: Date())
    }

    /// Remove a pending proof callback (e.g., on send failure).
    public func removeProofCallback(truncatedHash: Data) {
        pendingProofCallbacks.removeValue(forKey: truncatedHash)
    }

    /// Handle a DATA packet proof on an active link.
    ///
    /// The proof data contains (NOT encrypted — Python Packet.pack() special-cases
    /// PROOF+LINK to skip encryption):
    /// - packet_hash (32 bytes): Full SHA256 hash of the original packet
    /// - signature (64 bytes): Link.sign(packet_hash) — validates delivery
    ///
    /// We match the packet_hash against pending proof registrations, and the
    /// signature against the key each was registered with. Only this explicit
    /// form counts on a link (Python: `PacketReceipt.validate_link_proof`).
    ///
    /// - Parameters:
    ///   - packet: PROOF packet received
    ///   - link: Active link the proof was received on
    private func handleDataProof(_ packet: Packet, link: Link) async {
        // Link PROOF packets are NOT encrypted (Python Packet.py line 198-199:
        // elif packet_type == PROOF and destination.type == LINK: ciphertext = data)
        // proof_data = packet_hash(32) + link.sign(packet_hash)(64) = 96 bytes
        let proofData = packet.data
        guard proofData.count == ExpectedProof.explicitLength else {
            logger.warning("Link proof has the wrong length: \(proofData.count) bytes")
            return
        }

        let proofHash = Data(proofData.prefix(32))
        let proofHex = proofHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        logger.debug("Received DATA proof, packetHash=\(proofHex)..., totalLen=\(proofData.count)")

        // Check against pending packet proofs (continuation-style API)
        if let waiters = pendingPacketProofs[proofHash] {
            let left = waiters.filter { !$0.expected.isProven(by: proofData) }
            pendingPacketProofs[proofHash] = left.isEmpty ? nil : left
            if left.count < waiters.count {
                logger.info("Proof confirmed delivery for packetHash=\(proofHex)")
            } else {
                logger.warning("Ignored a proof with a bad signature for packetHash=\(proofHex)")
            }
            for waiter in waiters where waiter.expected.isProven(by: proofData) {
                waiter.continuation.resume(returning: true)
            }
        } else {
            // Don't say "no match" here — the callback-style API
            // (`pendingProofCallbacks`, used by LXMF DIRECT) is
            // checked next and is the common path for link-context
            // proofs. A bare "no pending proof match" log on a
            // successful callback dispatch misleads anyone triaging
            // a delivery problem into thinking nothing handled the
            // proof.
            let pendingHashes = pendingPacketProofs.keys.map { $0.prefix(8).map { String(format: "%02x", $0) }.joined() }
            logger.debug("No continuation-style proof match for \(proofHex). Checking callback API. Pending continuations: \(pendingHashes)")
        }

        // ALSO check the callback-style API. LXMF DIRECT-small uses
        // `registerProofCallback(truncatedHash:)` to learn when its
        // link-data packet has been proven; without this branch the
        // callback dict would be checked only for non-link proofs and
        // a DIRECT delivery proof would silently never advance the
        // outbound message state to `.delivered`. Mirrors the symmetric
        // check at the non-link proof path (callback + receipt are
        // both fired non-exclusively).
        let truncatedHash = Data(proofHash.prefix(TRUNCATED_HASH_LENGTH))
        if let entry = pendingProofCallbacks[truncatedHash] {
            if entry.expected.isProven(by: proofData) {
                pendingProofCallbacks.removeValue(forKey: truncatedHash)
                logger.info("Matched delivery proof callback (link) for \(proofHex), invoking callback")
                Task { await entry.callback() }
            } else {
                logger.warning("Ignored a proof with a bad signature for \(proofHex) (link)")
            }
        }

        // Sweep expired callbacks here too. The non-link proof path
        // already does this around line 1693, but if a Swift LXMF
        // DIRECT proof is dropped on the wire, the registered
        // callback would otherwise sit in the dict until an
        // unrelated non-link PROOF arrived to trigger cleanup —
        // a subtle leak under intermittent loss. 5-minute TTL
        // matches the non-link sweep.
        let now = Date()
        pendingProofCallbacks = pendingProofCallbacks.filter {
            now.timeIntervalSince($0.value.registeredAt) < 300
        }
    }

    /// Send raw packet bytes, optionally to a specific interface.
    ///
    /// Used by Link callbacks to send pre-built packets (LRRTT, keepalive, etc.)
    /// The bytes are sent directly without additional wrapping.
    /// When interfaceId is provided, sends only on that interface (matching Python's
    /// behavior of routing link traffic via the attached interface).
    ///
    /// - Parameters:
    ///   - bytes: Encoded packet bytes to send
    ///   - interfaceId: Optional specific interface to send on (nil = all)
    /// - Throws: TransportError if send fails
    func sendRawBytes(_ bytes: Data, interfaceId: String? = nil) async throws {
        let bytesHex = bytes.prefix(20).logHex
        logger.debug("sendRawBytes called with \(bytes.count) bytes: \(bytesHex)... interfaceId=\(interfaceId ?? "all")")

        // If a specific interface is requested, send only on that one
        if let targetId = interfaceId {
            guard let interface = interfaces[targetId], interface.state == .connected else {
                // A packet sized for a fast interface doesn't fit the others, and
                // the far end only takes a link's packets on the link's own
                // interface. A window of file parts would bury a radio.
                guard bytes.count <= MTU else { throw TransportError.interfaceNotFound(id: targetId) }
                // Fall back to broadcast if the specified interface is unavailable
                logger.warning("Specified interface \(targetId, privacy: .public) unavailable, falling back to broadcast")
                try await sendRawBytes(bytes, interfaceId: nil)
                return
            }
            // E8: Apply IFAC before transmitting
            let transmitData = applyIFAC(raw: bytes, interfaceId: targetId)
            try await interface.send(transmitData)
            logger.debug("Sent \(transmitData.count) bytes via attached interface '\(targetId)'")
            return
        }

        var successCount = 0
        var lastError: Error?

        for (id, interface) in interfaces {
            guard interface.state == .connected else {
                logger.debug("Skipping disconnected interface '\(id)'")
                continue
            }
            // A parent interface is registered so its state can be tracked,
            // NOT as somewhere to send: `addAutoInterface`, `addBLEInterface`
            // and `addMPCInterface` each put theirs in
            // `nonTransmittingInterfaces` because the parent's own `send`
            // broadcasts to every peer, and the children are already sending
            // one copy each. Three of the six loops over `interfaces` consulted
            // that set and these did not, so every packet crossing a BLE mesh
            // — or now a Multipeer session — went out TWICE to every peer:
            // once from the parent's broadcast and once from each child.
            //
            // Live on the BLE mesh long before Multipeer existed, and exactly
            // the doubling `addMPCInterface`'s own comment warns about.
            guard interfaceTransmitsDirectly(id) else { continue }

            do {
                // E8: Apply IFAC per-interface before transmitting
                let transmitData = applyIFAC(raw: bytes, interfaceId: id)
                try await interface.send(transmitData)
                successCount += 1
                logger.debug("Sent \(transmitData.count) bytes via interface '\(id)'")
            } catch {
                lastError = error
                logger.warning("Failed to send raw bytes on interface '\(id)': \(error.localizedDescription)")
            }
        }

        if successCount == 0 {
            if let error = lastError {
                throw TransportError.sendFailed(interfaceId: "all", underlying: error.localizedDescription)
            } else {
                throw TransportError.noInterfacesAvailable
            }
        }
    }

    /// Send encrypted data over a link.
    ///
    /// Creates a link DATA packet and sends it via broadcast transport.
    ///
    /// - Parameters:
    ///   - linkId: Link identifier
    ///   - data: Already-encrypted data to send
    private func sendLinkData(linkId: Data, data: Data) async throws {
        // Create link DATA packet
        let header = PacketHeader(
            headerType: .header1,       // Link packets use HEADER_1
            hasContext: false,
            hasIFAC: false,
            transportType: .broadcast,  // Local broadcast to interface
            destinationType: .link,     // Link destination type
            packetType: .data,
            hopCount: 0
        )

        let packet = Packet(
            header: header,
            destination: linkId,        // Link ID as destination
            transportAddress: nil,
            context: 0x00,
            data: data
        )

        try await send(packet: packet)
    }

    // MARK: - Fastest Route

    /// Our own link request, asking for the packet size of the interface it is
    /// about to leave by.
    ///
    /// The size is settled once, for the life of the link. It used to be read
    /// when the link was created, and the route can change before the request
    /// leaves: while its stamp is worked out, or while it waits for a route
    /// because the known one named an interface from an earlier run. Two phones
    /// then sent 500-byte packets over an interface that takes 16 KB.
    private func askingForRouteMtu(_ packet: Packet) async -> Packet {
        guard packet.header.transportType == .broadcast,
              let entry = await pathTable.lookup(destinationHash: packet.destination),
              interfaces[entry.interfaceId] != nil else { return packet }
        let mtu = await nextHopInterfaceHwMtu(for: packet.destination) ?? MTU
        return Packet(header: packet.header, destination: packet.destination,
                      transportAddress: packet.transportAddress, context: packet.context,
                      data: IncomingLinkRequest.signaling(mtu, in: packet.data))
    }

    /// Whether the route to `destination` now runs over a connected interface,
    /// and `link` uses one that the app ranks below it or that has been removed.
    /// See `PathTable.setInterfacePriority`.
    public func hasFasterRoute(to destination: Data, than link: Link) async -> Bool {
        guard let attached = await link.attachedInterfaceId,
              let entry = await pathTable.lookup(destinationHash: destination),
              entry.interfaceId != attached,
              interfaces[entry.interfaceId]?.state == .connected else { return false }
        guard interfaces[attached] != nil else { return true }
        return await pathTable.outranks(entry.interfaceId, attached)
    }

    // MARK: - Outbound Packet Dispatch

    /// Send a packet through the transport.
    ///
    /// Packet dispatch depends on header type:
    /// - HEADER_1 (broadcast): May be converted to HEADER_2 if path has nextHop
    /// - HEADER_2 (transport/routed): Sent via path table lookup
    ///
    /// For HEADER_1 packets addressed to destinations with multi-hop paths,
    /// the packet is automatically converted to HEADER_2 with the nextHop
    /// as the transport address.
    ///
    /// - Parameter packet: Packet to send
    /// - Throws: TransportError if send fails
    public func send(packet original: Packet) async throws {
        let packet = original.header.packetType == .linkRequest ? await askingForRouteMtu(original) : original

        // Check if we have any interfaces
        guard !interfaces.isEmpty else {
            throw TransportError.noInterfacesAvailable
        }

        let destHex = packet.destination.prefix(8).logHex
        logger.debug("Packet send: dest=\(destHex), packetType=\(String(describing: packet.header.packetType)), transportType=\(String(describing: packet.header.transportType))")

        // Determine dispatch strategy based on header type
        switch packet.header.transportType {
        case .broadcast:
            // ANNOUNCE packets must ALWAYS be sent as HEADER_1/BROADCAST by the originator.
            // Only transport nodes convert announces to HEADER_2 when re-broadcasting.
            // Converting our own announce to HEADER_2 causes the transport node to mishandle it.
            if packet.header.packetType == .announce {
                logger.debug("ANNOUNCE: sending as HEADER_1 with per-interface filtering")
                try await sendAnnounceFiltered(packet)
            } else {
                // HEADER_1: Check if we need to convert to HEADER_2 for multi-hop routing
                // This applies to LINKREQUEST and other packets going to remote destinations
                let pathEntry = await pathTable.lookup(destinationHash: packet.destination)
                if let entry = pathEntry {
                    logger.debug("PathEntry found: hopCount=\(entry.hopCount), nextHop=\(entry.nextHop?.prefix(8).logHex.description ?? "nil"), interfaceId='\(entry.interfaceId)'")
                } else {
                    logger.debug("PathEntry NOT found for dest=\(destHex)")
                }

                // If the path entry references an interface we no longer have
                // (e.g. stale path from a previous app run), invalidate it and
                // request a fresh path. We queue the packet in that case so
                // processPendingPackets can re-send it once a new path arrives,
                // instead of falling through to a broadcast.
                let resolvedEntry: PathEntry? = {
                    guard let entry = pathEntry else { return nil }
                    let outboundId = entry.interfaceId
                    if !outboundId.isEmpty, interfaces[outboundId] == nil {
                        logger.warning("Path entry references missing interface '\(outboundId)' — invalidating stale path to \(destHex)...")
                        return nil
                    }
                    return entry
                }()
                let hadStalePath = resolvedEntry == nil && pathEntry != nil
                if hadStalePath, let staleInterfaceId = pathEntry?.interfaceId {
                    // Queue FIRST — before any await that releases the actor. Both
                    // pathTable.remove and requestPath have real suspension points;
                    // an announce arriving during either would trigger
                    // processPendingPackets on an empty queue, stranding this
                    // packet until the next unsolicited announce.
                    //
                    // Use the conditional remove so that if an announce did arrive
                    // during the suspension and replaced the entry with a fresh
                    // interface id, we don't erase the just-learned path.
                    queuePendingPacket(packet, for: packet.destination)
                    await pathTable.remove(destinationHash: packet.destination, ifInterface: staleInterfaceId)
                    await requestPath(for: packet.destination, automated: true)
                    logger.info("Queuing packet to \(destHex)... after invalidating stale path; broadcasting skipped")
                    return
                }

                // Python converts to HEADER_2 only if hops > 1 (Transport.py line ~500)
                // hops == 1 means destination is one hop away, send HEADER_1 directly
                // hops > 1 means destination needs multi-hop routing via transport node
                if let entry = resolvedEntry,
                   entry.hopCount > 1,
                   let nextHop = entry.nextHop {
                    // Convert to HEADER_2 for routed delivery (multi-hop)
                    let routedPacket = convertToHeader2(packet: packet, nextHop: nextHop)
                    let nextHopHex = nextHop.prefix(8).logHex
                    logger.debug("Converting to HEADER_2: dest=\(destHex), nextHop=\(nextHopHex), hops=\(entry.hopCount)")
                    // M1: Send on specific interface when path is known
                    let outboundId = entry.interfaceId.isEmpty ? nil : entry.interfaceId
                    if let outboundId {
                        try await sendOnRoute(routedPacket.encode(), interfaceId: outboundId, to: packet.destination)
                    } else {
                        try await sendToAllInterfaces(routedPacket)
                    }
                } else {
                    // Direct delivery (single hop or no path) - send as HEADER_1
                    if let entry = resolvedEntry {
                        if entry.hopCount > 1 && entry.nextHop == nil {
                            logger.warning("hopCount=\(entry.hopCount) but nextHop is nil! Sending as HEADER_1 (transport will route)")
                        } else if entry.hopCount == 1 {
                            logger.debug("Single hop (hops=1): sending as HEADER_1")
                        }
                        // M1: Send on specific interface when path is known
                        let outboundId = entry.interfaceId.isEmpty ? nil : entry.interfaceId
                        if let outboundId {
                            logger.debug("Sending as HEADER_1 via specific interface '\(outboundId)'")
                            try await sendOnRoute(packet.encode(), interfaceId: outboundId, to: packet.destination)
                        } else {
                            logger.debug("Sending as HEADER_1 (direct broadcast)")
                            try await sendToAllInterfaces(packet)
                        }
                    } else {
                        // M2: Record outbound hash for broadcast (prevents self-reception on shared medium)
                        let packetHash = packet.getFullHash()
                        await packetHashlist.record(packetHash)
                        logger.debug("Sending as HEADER_1 (broadcast, no path)")
                        try await sendToAllInterfaces(packet)
                    }
                }
            }

        case .transport:
            // HEADER_2: Route via path table
            try await sendViaPath(packet)
        }
    }

    /// Send link data packet on the link's attached interface.
    ///
    /// Link DATA packets are ALWAYS sent as HEADER_1 to the link's
    /// `attached_interface`, never converted to HEADER_2. This mirrors
    /// python `Transport.outbound` (RNS/Transport.py:1063, 1122-1130):
    /// the path-table lookup at :1063 keys on `packet.destination_hash`
    /// which for link packets equals the link_id — and link_ids are
    /// never inserted into the path_table. So python falls through to
    /// the broadcast loop at :1122 where the LINK destination guard at
    /// :1128-1130 forces transmission on `attached_interface` only.
    ///
    /// The transport node (e.g. rnsd between iPhone and the echo bot)
    /// matches the inbound HEADER_1 packet's destination_hash against
    /// its own `Transport.active_links` registry and forwards on the
    /// peer's leg. Sending a HEADER_2 packet here breaks that path:
    /// rnsd interprets HEADER_2 as a transport-routed packet, but the
    /// destination_hash is a link_id (not a routable destination), and
    /// the packet is silently dropped. This was the root cause of
    /// `direct_echo` failing on the iOS smoke pipeline (state=SENT but
    /// echo bot never received the message).
    ///
    /// - Parameter packet: Link DATA packet (destination = linkId)
    /// - Throws: TransportError if no interfaces available or send fails
    public func sendLinkData(packet: Packet) async throws {
        guard !interfaces.isEmpty else {
            throw TransportError.noInterfacesAvailable
        }

        let linkId = packet.destination
        let linkIdHex = linkId.prefix(8).logHex
        let attachedId = await activeLinks[linkId]?.attachedInterfaceId

        if let attachedId {
            logger.debug("Link DATA: HEADER_1 to attached interface, linkId=\(linkIdHex), iface=\(attachedId)")
            try await sendToInterface(packet.encode(), interfaceId: attachedId)
        } else {
            // Mirrors python `RNS/Transport.py:1124-1130`: every interface
            // fails the `interface != packet.destination.attached_interface`
            // guard when `attached_interface` is `None`, so the packet is
            // not transmitted at all. Silent drop is correct — broadcasting
            // here would spray link DATA across LoRa / BLE / other
            // physical media a stale-or-unestablished link should not be
            // touching. Logged as a warning so the case is debuggable, but
            // wire behavior matches python.
            logger.warning("Link DATA: linkId=\(linkIdHex) has no attached interface; dropping (matches python)")
        }
    }

    /// Convert a HEADER_1 packet to HEADER_2 for multi-hop routing.
    ///
    /// This is required when sending packets to destinations that are
    /// reachable via a transport node (learned from HEADER_2 announces).
    ///
    /// Wire format changes:
    /// - HEADER_1: [flags:1][hops:1][dest:16][context:1][data]
    /// - HEADER_2: [flags:1][hops:1][transport:16][dest:16][context:1][data]
    ///
    /// The header byte is modified to set:
    /// - Bit 6 (0x40): HEADER_2 type
    /// - Bit 4 (0x10): Transport type
    ///
    /// - Parameters:
    ///   - packet: Original HEADER_1 packet
    ///   - nextHop: 16-byte transport node hash to route through
    /// - Returns: New packet with HEADER_2 format
    private func convertToHeader2(packet: Packet, nextHop: Data) -> Packet {
        // Create new header with HEADER_2 and transport type
        let newHeader = PacketHeader(
            headerType: .header2,
            hasContext: packet.header.hasContext,
            hasIFAC: packet.header.hasIFAC,
            transportType: .transport,
            destinationType: packet.header.destinationType,
            packetType: packet.header.packetType,
            hopCount: packet.header.hopCount
        )

        // Create new packet with transport address
        let routedPacket = Packet(
            header: newHeader,
            destination: packet.destination,
            transportAddress: nextHop,
            context: packet.context,
            data: packet.data
        )

        let encodedHex = routedPacket.encode().prefix(20).logHex
        logger.debug("HEADER_2 packet encoded: \(encodedHex)...")

        return routedPacket
    }

    /// Send a packet to all connected interfaces (broadcast).
    ///
    /// - Parameter packet: Packet to broadcast
    /// - Throws: TransportError if all sends fail
    private func sendToAllInterfaces(_ packet: Packet) async throws {
        let encoded = packet.encode()
        let destHex = packet.destination.prefix(8).logHex
        let headerHex = encoded.prefix(2).logHex
        let fullHex = encoded.prefix(40).logHex

        logger.debug("Sending \(encoded.count) bytes: header=\(headerHex), dest=\(destHex), context=0x\(String(packet.context, radix: 16)), headerType=\(String(describing: packet.header.headerType)), transportType=\(String(describing: packet.header.transportType)), destType=\(String(describing: packet.header.destinationType)), packetType=\(String(describing: packet.header.packetType)), interfaces=\(self.interfaces.count)")
        logger.debug("First 40 bytes: \(fullHex)")
        var successCount = 0
        var lastError: Error?

        for (id, interface) in interfaces {
            // Skip disconnected interfaces
            guard interface.state == .connected else {
                logger.debug("Skipping disconnected interface: \(id)")
                continue
            }
            // See the note in `send` — a parent broadcasts, its children
            // already sent, and both together is one copy too many.
            guard interfaceTransmitsDirectly(id) else { continue }

            do {
                // E8: Apply IFAC per-interface before transmitting
                let transmitData = applyIFAC(raw: encoded, interfaceId: id)
                try await interface.send(transmitData)
                successCount += 1
                logger.debug("Broadcast sent \(transmitData.count) bytes via '\(id)'")
            } catch {
                lastError = error
                logger.warning("Broadcast failed on '\(id)': \(error.localizedDescription)")
            }
        }

        // If no interfaces succeeded, throw error
        if successCount == 0 {
            logger.error("sendToAllInterfaces failed: no interfaces succeeded")
            if let error = lastError {
                throw TransportError.sendFailed(interfaceId: "all", underlying: error.localizedDescription)
            } else {
                throw TransportError.noInterfacesAvailable
            }
        }

        logger.debug("Broadcast complete: \(successCount) interface(s)")
    }

    /// Send one of our own announces and report what happened on each interface.
    ///
    /// Same path as `send(packet:)` takes for an announce; that one discards
    /// the report.
    ///
    /// - Parameter excluded: Interfaces to leave out.
    /// - Throws: `TransportError.noInterfacesAvailable` with no interfaces, or
    ///   `sendFailed` if nothing was sent and an interface failed.
    public func sendAnnounce(_ packet: Packet, excluding excluded: Set<String> = []) async throws -> AnnounceSendReport {
        precondition(packet.header.packetType == .announce, "not an announce")
        guard !interfaces.isEmpty else { throw TransportError.noInterfacesAvailable }
        return try await sendAnnounceFiltered(packet, excluding: excluded)
    }

    /// Send an announce with per-interface mode filtering and bandwidth cap.
    ///
    /// Matches Python Transport.outbound() behavior for announces:
    /// - Per-interface AnnounceFilter based on outgoing mode
    /// - Per-interface announce bandwidth cap (announce_allowed_at)
    /// - Queue announces that exceed bandwidth cap
    ///
    /// For outbound (originator) announces, sourceMode is nil (we are the source).
    ///
    /// - Parameter packet: Announce packet to send
    /// - Returns: What happened on each interface.
    /// - Throws: TransportError if all sends fail
    @discardableResult
    private func sendAnnounceFiltered(_ packet: Packet, excluding excluded: Set<String> = []) async throws -> AnnounceSendReport {
        let encoded = packet.encode()
        let destHex = packet.destination.prefix(4).logHex
        let isLocal = isLocalDestination(packet.destination)
        let now = Date()

        var successCount = 0
        var lastError: Error?
        var report = AnnounceSendReport()

        for (id, interface) in interfaces {
            // See the note in `send`. An announce doubled on a BLE mesh is
            // doubled airtime on every radio attached beside it.
            guard interfaceTransmitsDirectly(id) else { continue }
            guard !excluded.contains(id) else {
                report.outcomes[id] = .excluded
                continue
            }
            guard interface.state == .connected else {
                report.outcomes[id] = .notConnected
                continue
            }

            // Apply AnnounceFilter: for originator announces, sourceMode is nil
            guard AnnounceFilter.shouldForward(
                outgoingMode: interface.config.mode,
                sourceMode: nil,
                isLocalDestination: isLocal
            ) else {
                logger.debug("Filtered out announce for \(destHex) on interface '\(id)' (mode=\(String(describing: interface.config.mode)))")
                report.outcomes[id] = .filtered
                continue
            }

            // Per-interface announce bandwidth cap (C14)
            if let allowedAt = announceAllowedAt[id], now < allowedAt {
                // Queue announce for later delivery (E5) with dedup by
                // destination. Shared with the retransmission path so one queue
                // has one shape and one bound — see `enqueueAnnounce`.
                enqueueAnnounce(
                    destination: packet.destination,
                    hops: packet.header.hopCount,
                    emitted: AnnounceQueueEntry.announceEmitted(from: packet.data),
                    encoded: encoded,
                    isOwn: true,
                    on: id,
                    now: now
                )
                report.outcomes[id] = .queued
                continue
            }

            do {
                // E8: Apply IFAC per-interface before transmitting
                let transmitData = applyIFAC(raw: encoded, interfaceId: id)
                try await interface.send(transmitData)
                successCount += 1
                report.outcomes[id] = .sent
                ownAnnounceSent(packet.destination,
                                emitted: AnnounceQueueEntry.announceEmitted(from: packet.data),
                                on: id, at: now)

                // Update bandwidth tracking
                let bitrate = interface.config.bitrate
                if bitrate > 0 {
                    let txTime = Double(encoded.count * 8) / Double(bitrate)
                    let waitTime = txTime / TransportConstants.ANNOUNCE_CAP
                    announceAllowedAt[id] = now.addingTimeInterval(waitTime)
                }

                logger.debug("Sent announce for \(destHex) via '\(id)'")
            } catch {
                lastError = error
                report.outcomes[id] = .failed(error.localizedDescription)
                logger.warning("Failed to send announce on \(id, privacy: .public): \(error.localizedDescription, privacy: .public)")
            }
        }

        if successCount == 0 {
            if let error = lastError {
                throw TransportError.sendFailed(interfaceId: "all", underlying: error.localizedDescription)
            } else {
                // All interfaces were filtered — not necessarily an error for announces
                logger.debug("Announce for \(destHex, privacy: .public) filtered on all interfaces")
            }
        }
        return report
    }

    /// Send a packet via path table lookup (routed).
    ///
    /// If no path is available, the packet is queued and a path request is sent.
    /// The packet will be delivered when a path is learned (announce received).
    ///
    /// - Parameter packet: Packet to route
    /// - Throws: TransportError if send fails (but NOT for missing path)
    private func sendViaPath(_ packet: Packet) async throws {
        let destHash = packet.destination
        let destHex = destHash.prefix(8).logHex

        // Look up path in path table
        guard let pathEntry = await pathTable.lookup(destinationHash: destHash) else {
            // No path available - queue packet and request path
            logger.info("No path to \(destHex)..., queuing packet")
            queuePendingPacket(packet, for: destHash)
            await requestPath(for: destHash, automated: true)
            return  // Don't throw - packet is queued for later delivery
        }

        let interfaceId = pathEntry.interfaceId
        logger.debug("Found path to \(destHex)... via interface '\(interfaceId)'")

        // Get the interface. If it's missing (e.g. stored path references an
        // interface from a previous app run), invalidate the stale path and
        // re-request so a fresh path can be learned.
        guard let interface = interfaces[interfaceId] else {
            logger.warning("Interface '\(interfaceId)' not found (have: \(Array(self.interfaces.keys))) — invalidating stale path to \(destHex)...")
            // Queue before any await to avoid the actor-reentrancy race where
            // an announce arriving during pathTable.remove or requestPath
            // triggers processPendingPackets on an empty queue. Use the
            // conditional remove so a fresh announce that landed during our
            // suspension isn't overwritten by our invalidation.
            queuePendingPacket(packet, for: destHash)
            await pathTable.remove(destinationHash: destHash, ifInterface: interfaceId)
            await requestPath(for: destHash, automated: true)
            return
        }

        // Check interface is connected. If not, treat as transient — queue
        // the packet but don't invalidate the path (interface may reconnect).
        // Also kick off a path re-request: if topology changed and the
        // destination is now reachable via a different interface, the new
        // announce will arrive and flush the queue. Without this, a queued
        // packet can sit indefinitely if the interface never reconnects and
        // the remote node doesn't happen to re-announce on its own.
        guard interface.state == .connected else {
            logger.warning("Interface '\(interfaceId)' not connected (state=\(String(describing: interface.state))) — queuing packet and re-requesting path")
            queuePendingPacket(packet, for: destHash)
            await requestPath(for: destHash, automated: true)
            return
        }

        // Send the packet
        let encoded = packet.encode()
        logger.debug("Sending \(encoded.count) bytes via '\(interfaceId)' (type=\(String(describing: packet.header.packetType)))")
        do {
            try await interface.send(applyIFAC(raw: encoded, interfaceId: interfaceId))
            logger.debug("Routed packet sent via interface '\(interfaceId)'")
        } catch {
            logger.error("Send failed via '\(interfaceId)': \(error.localizedDescription)")
            await dropRoute(to: destHash, over: interfaceId)
            throw TransportError.sendFailed(interfaceId: interfaceId, underlying: error.localizedDescription)
        }
    }

    /// The bytes that name this client's tunnel to the node behind
    /// `interfaceId`, ready for `TCPInterface.setConnectionPreamble`.
    ///
    /// Nil if signing fails: the connection still works, and the node only
    /// needs a fresh announce after a reconnect, as before.
    public func tunnelPreamble(identity: Identity, interfaceName: String, interfaceId: String) -> Data? {
        do {
            let packet = try TunnelSynthesis.packet(identity: identity, interfaceName: interfaceName)
            return applyIFAC(raw: packet.encode(), interfaceId: interfaceId)
        } catch {
            logger.error("Could not name the tunnel on \(interfaceId, privacy: .public): \(error.localizedDescription, privacy: .public)")
            return nil
        }
    }

    /// Send data directly to a specific interface.
    ///
    /// - Parameters:
    ///   - data: Data to send
    ///   - interfaceId: Interface ID
    /// - Throws: TransportError if interface not found or send fails
    public func sendToInterface(_ data: Data, interfaceId: String) async throws {
        guard let interface = interfaces[interfaceId] else {
            throw TransportError.interfaceNotFound(id: interfaceId)
        }

        guard interface.state == .connected else {
            throw TransportError.notConnected
        }

        // E8: Apply IFAC before transmitting
        let transmitData = applyIFAC(raw: data, interfaceId: interfaceId)

        do {
            try await interface.send(transmitData)
        } catch {
            throw TransportError.sendFailed(interfaceId: interfaceId, underlying: error.localizedDescription)
        }

        // Nodes count an announce however it was sent.
        if let packet = try? Packet(from: data), packet.header.packetType == .announce,
           isLocalDestination(packet.destination) {
            ownAnnounceSent(packet.destination,
                            emitted: AnnounceQueueEntry.announceEmitted(from: packet.data),
                            on: interfaceId, at: Date())
        }
    }

    /// Send on the interface a route names, and give the route up if that fails.
    private func sendOnRoute(_ data: Data, interfaceId: String, to destination: Data) async throws {
        do {
            try await sendToInterface(data, interfaceId: interfaceId)
        } catch {
            await dropRoute(to: destination, over: interfaceId)
            throw error
        }
    }

    /// Forget a route whose own interface would not take a packet, and ask for
    /// another, so that the next try does not pick the same dead one.
    ///
    /// Only when something else is connected to ask through. With nothing else
    /// up there is no better route to be had, and the one we hold is good again
    /// the moment its interface is.
    private func dropRoute(to destination: Data, over interfaceId: String) async {
        guard hasConnection(besides: interfaceId),
              await pathTable.expirePath(destinationHash: destination, ifInterface: interfaceId) else { return }
        logger.notice("\(interfaceId, privacy: .public) would not send; dropped the route to \(destination.prefix(8).logHex) and asking for another")
        // Not awaited: stamping the request takes a moment, and the caller has
        // an error to report. Not held to the usual interval either: an answer
        // to an earlier request was refused while this route stood.
        Task { await self.requestPath(for: destination) }
    }

    /// A link request sent over `interfaceId` was never answered: forget that
    /// route, unless a better one has replaced it, and ask for another. Returns
    /// whether a different connection is up to carry the next try.
    ///
    /// `emitted` is when the announce behind the dialled route was made. A
    /// route from a later one, learned during the dial, was not tried and stays.
    ///
    /// A relay keeps its route when there is no other connection, as before.
    public func linkNeverAnswered(to destination: Data, over interfaceId: String, emitted: UInt64) async -> Bool {
        let other = hasConnection(besides: interfaceId)
        if other || !transportEnabled {
            await pathTable.expirePath(destinationHash: destination, ifInterface: interfaceId, emitted: emitted)
        }
        onDiagnostic?("[ROUTE] \(destination.prefix(8).logHex) no answer on \(interfaceId), \(other ? "another connection is up" : "nothing else is up")")
        return other
    }

    /// Say in the log which connection a send is about to use.
    public func logRoute(of kind: String, to destination: Data, link: Link? = nil) async {
        guard let onDiagnostic else { return }
        let route = await pathTable.lookup(destinationHash: destination)
        let linked = await link?.attachedInterfaceId
        onDiagnostic("[ROUTE] \(kind) to \(destination.prefix(8).logHex) on \(linked ?? route?.interfaceId ?? "no known route") hops=\(route.map { String($0.hopCount) } ?? "?")")
    }

    private func hasConnection(besides interfaceId: String) -> Bool {
        interfaces.contains { $0.key != interfaceId && $0.value.state == .connected && interfaceTransmitsDirectly($0.key) }
    }

    /// Give up a link that would not take a packet, and the route it rode.
    ///
    /// A link reads active until its keepalives run out, minutes after its
    /// interface died, and would be picked for every retry until then. One that
    /// was heard from moments ago is left alone: that was a blip, and closing it
    /// would end any transfer it is carrying.
    public func linkWouldNotSend(_ link: Link) async {
        guard let interfaceId = await link.attachedInterfaceId, hasConnection(besides: interfaceId) else { return }
        if let heard = await link.lastInboundAt, Date().timeIntervalSince(heard) < Self.recentlyHeard { return }
        await link.close(reason: .transportError)
        await dropRoute(to: await link.destinationHash, over: interfaceId)
    }

    private static let recentlyHeard: TimeInterval = 5

    // MARK: - Inbound Packet Routing

    /// Receive and route an inbound packet.
    ///
    /// Called by interfaces when a packet is received. Routes the packet to:
    /// - Link (for PROOF and link DATA packets)
    /// - Local destination (for LINKREQUEST and regular DATA)
    /// - Announce handler (for announce packets)
    /// - Forward (if in gateway mode, not yet implemented)
    ///
    /// - Parameters:
    ///   - packet: Received packet
    ///   - interfaceId: ID of interface that received the packet
    ///   - signal: The receiving radio's figures for this packet, captured when
    ///     the interface delivered it (see `TransportDelegateWrapper`). Nil off
    ///     a radio, and in tests that inject packets directly.
    public func receive(packet: Packet, from interfaceId: String, signal: PacketRadioStats? = nil) async {
        let destHash = packet.destination
        let destHex = destHash.prefix(8).logHex
        onDiagnostic?("[RECV] type=\(packet.header.packetType) dest=\(destHex) from=\(interfaceId) len=\(packet.data.count)")

        // C1+C2+C5: packet_filter() equivalent — runs UNCONDITIONALLY (not gated on transportEnabled)
        // Python reference: Transport.py packet_filter()

        // C5: Transport ID pre-filter: HEADER_2 non-announce packets addressed to a
        // transport address that isn't ours should be dropped before dedup.
        if packet.header.headerType == .header2,
           packet.header.packetType != .announce,
           let transportAddr = packet.transportAddress,
           transportAddr != transportIdentityHash {
            onDiagnostic?("[FILTER] HEADER_2 non-announce not addressed to us, dropping dest=\(destHex)")
            return
        }

        // C1: PLAIN/GROUP hop limit filter
        // Python: drop all plain/group announces; drop non-announce with hops > 0
        if packet.header.destinationType == .plain || packet.header.destinationType == .group {
            if packet.header.packetType == .announce {
                onDiagnostic?("[FILTER] Dropping plain/group announce dest=\(destHex)")
                return
            }
            if packet.header.hopCount > 0 {
                onDiagnostic?("[FILTER] Dropping plain/group non-announce with hops>0 dest=\(destHex)")
                return
            }
        }

        // C2: Context bypass — skip dedup for these contexts
        let skipDedup = (
            packet.context == PacketContext.KEEPALIVE ||
            packet.context == PacketContext.RESOURCE ||
            packet.context == PacketContext.RESOURCE_REQ ||
            packet.context == PacketContext.RESOURCE_PRF ||
            packet.context == PacketContext.CACHE_REQUEST ||
            packet.context == PacketContext.CHANNEL
        )

        // Packet dedup: unconditional (not gated on transportEnabled), announces bypass
        // Python reference: Transport.py ~line 1230
        if !skipDedup && packet.header.packetType != .announce {
            let packetHash = packet.getFullHash()
            let isNew = await packetHashlist.shouldAccept(packetHash)
            if !isNew {
                onDiagnostic?("[DEDUP] Duplicate packet dropped dest=\(destHex)")
                return
            }

            // D5: Defer hash recording for link_table packets and LRPROOF.
            // On shared-medium interfaces, a packet might arrive at a transport node
            // before it reaches the actual link endpoint. If the hash were recorded
            // immediately, the endpoint would reject it as duplicate.
            // Python reference: Transport.py lines 1362-1369
            let isLinkTablePacket = linkTable[destHash] != nil
            let isLRProof = (packet.header.packetType == .proof && packet.context == PacketContext.LRPROOF)
            let deferRecording = isLinkTablePacket || isLRProof

            if !deferRecording {
                await packetHashlist.record(packetHash)
            }
        }

        // E16: Cache radio stats for this packet. They arrive with the packet
        // rather than being read off the interface here: by this point the
        // dedup awaits above have let the interface parse the next frame, so
        // its "latest reception" can already belong to a later packet.
        if let signal {
            let ph = packet.getFullHash()
            if let v = signal.rssi {
                radioRssiCache.append((ph, v))
                if radioRssiCache.count > maxRadioCacheSize { radioRssiCache.removeFirst() }
            }
            if let v = signal.snr {
                radioSnrCache.append((ph, v))
                if radioSnrCache.count > maxRadioCacheSize { radioSnrCache.removeFirst() }
            }
            if let v = signal.quality {
                radioQualityCache.append((ph, v))
                if radioQualityCache.count > maxRadioCacheSize { radioQualityCache.removeFirst() }
            }
        }

        // Route based on packet type
        switch packet.header.packetType {
        case .announce:
            logger.debug("Processing ANNOUNCE packet from interface \(interfaceId)")
            await processAnnounce(packet: packet, from: interfaceId)

        case .linkRequest:
            // LINKREQUEST goes to registered destination (if we're the target)
            onDiagnostic?("[RECV] LINKREQUEST for dest=\(destHex)")
            await handleLinkRequest(packet, from: interfaceId)

        case .proof:
            // C9+C10: Restructured proof dispatch matching Python priority order.
            // Python checks: link_table → pending_links → active_links → reverse_table → local callbacks
            let proofDestHex = destHash.prefix(8).logHex
            let proofFullHex = destHash.logHex
            logger.debug("PROOF received: dest=\(proofDestHex), full=\(proofFullHex), context=0x\(String(format: "%02x", packet.context)), dataLen=\(packet.data.count)")

            // C9: Transport link proof forwarding — check linkTable FIRST (before pendingLinks)
            // This matches Python priority: transport forwarding takes precedence over local delivery
            if transportEnabled, let linkEntry = linkTable[destHash] {
                if packet.context == PacketContext.LRPROOF {
                    // E1: LRPROOF uses validated forwarding (signature check)
                    logger.debug("Forward LRPROOF for link=\(proofDestHex)")
                    await forwardLinkProof(packet, linkEntry: linkEntry, from: interfaceId)
                } else {
                    // E1: Non-LRPROOF proofs use simple bidirectional forwarding (no signature validation)
                    logger.debug("Forward non-LRPROOF for link=\(proofDestHex)")
                    await forwardLinkData(packet, linkEntry: linkEntry, from: interfaceId)
                }
            } else if let link = pendingLinks[destHash] {
                logger.info("Found pending link for PROOF dest=\(proofDestHex), processing...")
                await handleLinkProof(packet, link: link, from: interfaceId)
            } else if let link = activeLinks[destHash] {
                // PROOF on active link: could be data proof or resource proof
                if packet.context == ResourcePacketContext.resourceProof {
                    logger.debug("RESOURCE proof on active link \(proofDestHex), data=\(packet.data.count) bytes")
                    await link.handleResourcePacket(context: packet.context, data: packet.data)
                } else {
                    logger.debug("DATA proof on active link \(proofDestHex)")
                    await handleDataProof(packet, link: link)
                }
            } else {
                // C10: Sequential proof routing — forward via reverse table AND check local callbacks.
                // Python checks reverse_table AND receipts non-exclusively (both can match).
                var handled = false

                // Forward via reverse table (C11: works even without transportEnabled)
                if let reverseEntry = reverseTable.removeValue(forKey: destHash) {
                    logger.debug("Forward DATA PROOF for \(proofDestHex)")
                    await forwardDataProof(packet, reverseEntry: reverseEntry, from: interfaceId)
                    handled = true
                }

                // ALSO check local proof callbacks (not exclusive with reverse table)
                if let entry = pendingProofCallbacks[destHash] {
                    if entry.expected.isProven(by: packet.data) {
                        pendingProofCallbacks.removeValue(forKey: destHash)
                        logger.info("Matched delivery proof callback for \(proofDestHex), invoking callback")
                        Task { await entry.callback() }
                    } else {
                        logger.warning("Ignored a proof with a bad signature for \(proofDestHex)")
                    }
                    handled = true
                }

                // E13: Check receipts — Python checks ALL receipts regardless of reverse table match
                if let pending = validatedReceipts[destHash] {
                    var proof = packet
                    proof.receivingInterface = interfaceId
                    if await pending.validate(proof) {
                        validatedReceipts.removeValue(forKey: destHash)
                        handled = true
                    }
                }

                if !handled {
                    let cbCount = pendingProofCallbacks.count
                    logger.debug("No match for PROOF \(proofDestHex), pendingCallbacks=\(cbCount)")
                    await handleAnnounceProof(packet, from: interfaceId)
                }
            }

            // Clean up expired proof callbacks (older than 5 minutes)
            let now = Date()
            pendingProofCallbacks = pendingProofCallbacks.filter { now.timeIntervalSince($0.value.registeredAt) < 300 }

        case .data:
            // A cache request: the far end is asking us to re-send a packet it
            // knows the hash of. In practice that is always a resource proof —
            // the one packet in a transfer with no retransmission of its own —
            // and the link that sent it is the link holding it.
            //
            // This used to log and drop, so a lost proof cost the whole
            // transfer: the sender waited out its retry budget and failed
            // something that had in fact arrived complete.
            if packet.context == PacketContext.CACHE_REQUEST {
                if packet.header.destinationType == .link,
                   let link = activeLinks[destHash] {
                    await link.handleCacheRequest(packet.data)
                } else {
                    onDiagnostic?("[RECV] CACHE_REQUEST for an unknown link, dropping")
                }
                return
            }

            let dataDestHex = destHash.prefix(8).logHex
            logger.debug("DATA packet received: destType=\(String(describing: packet.header.destinationType)), dest=\(dataDestHex), ctx=0x\(String(format: "%02x", packet.context)), dataLen=\(packet.data.count)")
            if packet.header.destinationType == .link {
                // Link DATA packet - route to link
                logger.debug("Routing to handleLinkData()")
                await handleLinkData(packet, from: interfaceId)
            } else {
                // Regular data - deliver to local destination
                logger.debug("Routing to handleRegularData()")
                await handleRegularData(packet, from: interfaceId)
            }
        }
    }

    /// Handle incoming LINKREQUEST (for destinations we own).
    ///
    /// Creates a responder Link, sends PROOF, and sets up for LRRTT receipt.
    ///
    /// - Parameters:
    ///   - packet: LINKREQUEST packet
    ///   - interfaceId: ID of interface that received the packet
    private func handleLinkRequest(_ packet: Packet, from interfaceId: String) async {
        let hexPrefix = packet.destination.prefix(4).map { String(format: "%02x", $0) }.joined()

        // Check if we have this destination registered
        guard let destination = destinations[packet.destination] else {
            // Not a local destination — try forwarding if transport is enabled
            if transportEnabled {
                await forwardLinkRequest(packet, from: interfaceId)
            } else {
                onDiagnostic?("[LINKREQUEST] dest \(hexPrefix) NOT registered, ignoring")
            }
            return
        }
        if let limit = destination.maxInboundLinks {
            var open = 0
            for link in activeLinks.values where !link.initiator && link.destination.hash == packet.destination {
                // One that has ended keeps its place here until the next cleanup.
                if await !link.state.isTerminal { open += 1 }
            }
            guard open < limit else {
                onDiagnostic?("[LINKREQUEST] dest \(hexPrefix) already has \(open) links, ignoring")
                return
            }
        }
        onDiagnostic?("[LINKREQUEST] dest \(hexPrefix) found, processing")

        // Parse the incoming LINKREQUEST
        let incomingRequest: IncomingLinkRequest
        do {
            // Python clamps the signalled MTU to the receiving interface before
            // the destination sees the request (Transport.inbound, "link
            // requests to local destinations"). Without it an initiator on a
            // 1 MiB Backbone path negotiates parts this interface's reader drops.
            // I2P runs links at the base MTU, as in nextHopInterfaceHwMtu.
            let receiving = interfaces[interfaceId]
            let receivingMtu = (receiving == nil || receiving is I2PInterface || receiving is I2PListener)
                ? 500 : receiving!.hwMtu
            let requestData = IncomingLinkRequest.clampingSignaling(in: packet.data, toHardwareMTU: receivingMtu)
            incomingRequest = try IncomingLinkRequest(data: requestData, packet: packet)
        } catch {
            logger.warning("Failed to parse LINKREQUEST for \(hexPrefix, privacy: .public)...: \(error.localizedDescription, privacy: .public)")
            return
        }

        let linkIdHex = incomingRequest.linkId.prefix(8).map { String(format: "%02x", $0) }.joined()
        logger.info("Received LINKREQUEST for dest=\(hexPrefix), linkId=\(linkIdHex)")

        // Get destination's identity for signing PROOF
        guard let identity = destination.identity else {
            logger.warning("Cannot respond to LINKREQUEST: destination \(hexPrefix, privacy: .public)... has no identity")
            return
        }

        guard identity.hasPrivateKeys else {
            logger.warning("Cannot respond to LINKREQUEST: destination \(hexPrefix, privacy: .public)... identity has no private keys")
            return
        }

        // Create responder link
        let link = Link(
            incomingRequest: incomingRequest,
            destination: destination,
            identity: identity
        )

        // Set up send callback for the link - routes via attached interface when known
        await link.setSendCallback { [weak self, weak link] (data: Data) async throws -> Void in
            guard let self = self else { return }
            let ifaceId = await link?.attachedInterfaceId
            try await self.sendRawBytes(data, interfaceId: ifaceId)
        }

        // Configure link with destination callbacks IMMEDIATELY (before LRRTT).
        // This prevents a race condition where a resource advertisement arrives
        // and is processed before the LRRTT completes. Without this, the resource
        // strategy is still .acceptNone when the advertisement is checked, causing
        // the resource to be rejected and the link to close prematurely.
        // NOTE: Callbacks should only CONFIGURE the link here (set strategy,
        // handlers). Do NOT send data — encryption keys aren't derived yet.
        // H2: Track which interface the link came in on. Hail patch: known before
        // the callback, which shares room between the connections by it.
        await link.setAttachedInterface(interfaceId)
        if let destCallback = destinationLinkCallbacks[packet.destination] {
            await destCallback(link)
            logger.debug("Pre-configured link \(linkIdHex) with destination callbacks")
        }

        // Chain any established callback set by destCallback with transport logging.
        let existingEstablishedCallback = await link.linkEstablishedCallback
        let diagCallback = self.onDiagnostic
        let capturedLogger = self.logger
        await link.setLinkEstablishedCallback { [weak self] (establishedLink: Link) async -> Void in
            let linkIdHex = await establishedLink.linkId.prefix(8).map { String(format: "%02x", $0) }.joined()
            diagCallback?("[LINK] \(linkIdHex) established (responder)")
            capturedLogger.info("Link \(linkIdHex) established (responder)")
            // Invoke any callback set by the destination (e.g., an application's own link handler)
            if existingEstablishedCallback != nil {
                diagCallback?("[LINK] invoking dest established callback for \(linkIdHex)")
                await existingEstablishedCallback?(establishedLink)
                diagCallback?("[LINK] dest established callback done for \(linkIdHex)")
            } else {
                diagCallback?("[LINK] no dest established callback for \(linkIdHex)")
            }
            _ = self // prevent unused warning
        }

        // Create and send PROOF
        do {
            let proofPacket = try await link.createProofPacket()
            let proofData = proofPacket.encode()

            // Everything the LRRTT needs comes before the proof that asks for
            // it: from a phone next to this one it is back in milliseconds, and
            // it used to find no such link and be dropped.
            try await link.deriveResponderKeys()
            activeLinks[incomingRequest.linkId] = link
            // Someone who opens a link and goes quiet doesn't get to keep it.
            await link.startEstablishmentTimeout(
                LinkConstants.establishmentTimeout(hops: Int(packet.header.hopCount) + 1))

            logger.info("Sending PROOF (\(proofData.count) bytes) for link \(linkIdHex)")

            // Send PROOF via the interface that received the request.
            // Route through sendToInterface (NOT interface.send directly)
            // so applyIFAC runs on the outbound bytes. Calling
            // interface.send directly skipped IFAC, producing a raw
            // LINKPROOF that every IFAC-configured peer rejected with
            // "IFAC validation failed" — specifically breaking 3-peer
            // IFAC link establishment, since in that topology the
            // LINKPROOF has to traverse a middle transport which drops
            // the packet for missing IFAC before it reaches the sender.
            if interfaces[interfaceId] != nil {
                try await sendToInterface(proofData, interfaceId: interfaceId)
            } else {
                // Broadcast to all interfaces as fallback
                try await sendRawBytes(proofData)
            }

            logger.info("LINKREQUEST accepted for \(hexPrefix, privacy: .public)..., PROOF sent, awaiting LRRTT")

        } catch {
            logger.warning("Failed to create/send PROOF for \(hexPrefix, privacy: .public)...: \(error.localizedDescription, privacy: .public)")
            activeLinks.removeValue(forKey: incomingRequest.linkId)
            await link.close(reason: TeardownReason.timeout)
        }
    }

    /// Get the link callback for a destination (if registered).
    private func getDestinationLinkCallback(for destHash: Data) async -> (@Sendable (Link) async -> Void)? {
        return destinationLinkCallbacks[destHash]
    }

    /// Handle PROOF for a pending link.
    ///
    /// Validates the proof and moves the link from pending to active. A proof
    /// that doesn't check out is ignored and the link goes on waiting: anyone
    /// can send one, and closing on it let a stray packet stop a connection
    /// whose real proof was a moment behind.
    ///
    /// - Parameters:
    ///   - packet: PROOF packet
    ///   - link: The pending link that this proof is for
    ///   - interfaceId: ID of interface that received the PROOF (H2)
    private func handleLinkProof(_ packet: Packet, link: Link, from interfaceId: String) async {
        let proofDestHex = packet.destination.prefix(8).logHex
        let proofDataHex = packet.data.prefix(20).logHex
        logger.debug("Processing PROOF for dest=\(proofDestHex), data length=\(packet.data.count) bytes, data: \(proofDataHex)...")

        // C12: LRPROOF hop count check on local delivery
        // Python checks post-incremented hops against expected_hops from path table.
        // We don't currently track expected_hops on Link, so this is a no-op when
        // expectedHops defaults to PATHFINDER_M (always accepted). Implement when
        // Link gains an expectedHops property.

        do {
            logger.debug("Calling link.processProof...")
            // H2: the link takes the interface it was established on, and moves
            // from pending to active, before it is used. The answer to its first
            // packet used to find no active link when the other end was close.
            let linkId = packet.destination
            try await link.processProof(packet.data, from: interfaceId) { [weak self] in
                await self?.activate(link, linkId: linkId)
            }
            logger.debug("link.processProof succeeded!")

            // M10: Mark path as responsive after successful link establishment
            let destHash = await link.destinationHash
            await pathTable.markPathResponsive(destHash)

            // L5: Record LRPROOF hash to prevent re-processing on shared-medium interfaces
            await packetHashlist.record(packet.getFullHash())

            let hexPrefix = linkId.prefix(8).logHex
            logger.info("Link \(hexPrefix) moved to activeLinks, total=\(self.activeLinks.count)")

        } catch LinkError.invalidProof(let reason) {
            logger.warning("Ignored a link proof that doesn't check out: \(reason, privacy: .public)")
        } catch LinkError.invalidState {
            // A second copy, by another route, of a proof already accepted.
            logger.debug("Ignored a link proof for a link that isn't waiting for one")
        } catch {
            // The proof was good and the link could not be brought up from it.
            logger.error("PROOF processing failed: \(error.localizedDescription)")
            await link.close(reason: .proofInvalid)
            pendingLinks.removeValue(forKey: packet.destination)
            activeLinks.removeValue(forKey: packet.destination)

            let hexPrefix = packet.destination.prefix(4).logHex
            logger.warning("Link \(hexPrefix, privacy: .public)... could not be set up: \(error.localizedDescription, privacy: .public)")
        }
    }

    /// Move a link from pending to active, or end one given up on meanwhile.
    private func activate(_ link: Link, linkId: Data) async {
        guard pendingLinks.removeValue(forKey: linkId) != nil else {
            await link.close(reason: .initiatorClosed)
            return
        }
        activeLinks[linkId] = link
    }

    /// Handle announce PROOF (path request response).
    ///
    /// - Parameters:
    ///   - packet: PROOF packet
    ///   - interfaceId: ID of interface that received the packet
    private func handleAnnounceProof(_ packet: Packet, from interfaceId: String) async {
        // Announce PROOF handling - may be needed for path request responses
        // For now, just log
        let hexPrefix = packet.destination.prefix(4).map { String(format: "%02x", $0) }.joined()
        logger.debug("Received announce PROOF for \(hexPrefix, privacy: .public)...")
    }

    /// Handle link DATA packet.
    ///
    /// Decrypts the packet and processes it (keep-alive, resource, identify, or user data).
    /// Routing priority:
    /// 1. Check wire-format context (packet.context) for LINKIDENTIFY (0xFB)
    /// 2. Check decrypted payload for keep-alive (1 byte)
    /// 3. Check decrypted payload for resource packets (context 0x01-0x07 with valid structure)
    /// 4. Otherwise treat as LXMF user data
    ///
    /// - Parameter packet: Link DATA packet
    private func handleLinkData(_ packet: Packet, from interfaceId: String) async {
        let linkHex = packet.destination.prefix(8).logHex
        logger.debug("handleLinkData: dest=\(linkHex), context=0x\(String(format: "%02x", packet.context)), activeLinks=\(self.activeLinks.count), dataLen=\(packet.data.count)")

        guard let link = activeLinks[packet.destination] else {
            // Not a local link — try forwarding if transport is enabled
            if transportEnabled, let linkEntry = linkTable[packet.destination] {
                await forwardLinkData(packet, linkEntry: linkEntry, from: interfaceId)
            } else {
                logger.warning("No active link found for \(linkHex), ignoring packet")
            }
            return
        }

        // H2: Validate that link DATA arrives on the same interface it was established on.
        // Python (Transport.py:1993-1994): On interface mismatch, REMOVE the packet hash
        // from the hashlist so it can be re-accepted when it arrives on the correct interface.
        let attachedId = await link.attachedInterfaceId
        if let attachedId, attachedId != interfaceId {
            logger.warning("Dropping packet for \(linkHex): wrong interface (expected=\(attachedId), got=\(interfaceId))")
            await packetHashlist.remove(packet.getFullHash())
            return
        }

        // FIRST: Check wire-format context for special link packets
        // These are handled BEFORE decryption because the context is in the wire format

        // KEEPALIVE (0xFA) - NOT encrypted per Python RNS Packet.pack()
        // Python sends raw 0xFF (initiator) or 0xFE (responder) without encryption
        if packet.context == LinkConstants.CONTEXT_KEEPALIVE {
            logger.debug("KEEPALIVE packet detected (context=0xFA), data=\(packet.data.count) bytes")
            // Pass raw data directly - NOT encrypted
            await link.processKeepalive(packet.data)
            return
        }

        // RESOURCE packets (0x01-0x07) - handle based on type
        // Python RNS Packet.pack(): context RESOURCE (0x01) is NOT link-encrypted
        // Other resource contexts (0x02-0x07) ARE link-encrypted
        if ResourcePacketContext.isResourceContext(packet.context) {
            logger.debug("Resource packet detected (context=\(packet.context)), data=\(packet.data.count) bytes")

            if packet.context == ResourcePacketContext.resource {
                // Data parts (0x01): NOT link-encrypted, pass through directly
                await link.handleResourcePacket(context: packet.context, data: packet.data)
            } else {
                // Control packets (0x02-0x07): link-encrypted, decrypt first
                do {
                    let plaintext = try await link.decrypt(packet.data)
                    logger.debug("Decrypted resource control packet: \(plaintext.count) bytes")
                    await link.handleResourcePacket(context: packet.context, data: plaintext)
                } catch {
                    logger.error("Failed to decrypt resource packet: \(error.localizedDescription)")
                }
            }
            return
        }

        // LINKIDENTIFY (0xFB) - peer revealing identity (encrypted)
        if packet.context == LinkConstants.CONTEXT_LINKIDENTIFY {
            logger.debug("LINKIDENTIFY packet detected (context=0xFB)")
            do {
                let plaintext = try await link.decrypt(packet.data)
                logger.debug("Decrypted LINKIDENTIFY payload: \(plaintext.count) bytes")
                // plaintext is: public_keys (64) + signature (64) = 128 bytes
                try await link.handleIdentifyPacket(plaintext)
            } catch {
                logger.error("Failed to decrypt/handle LINKIDENTIFY: \(error.localizedDescription)")
            }
            return
        }

        // LINKCLOSE (0xFC) - peer closing the link (encrypted)
        // Python sends encrypted(link_id) and validates plaintext == link_id on receive
        if packet.context == LinkConstants.CONTEXT_LINKCLOSE {
            logger.debug("LINKCLOSE packet detected (context=0xFC)")
            do {
                let plaintext = try await link.decrypt(packet.data)
                let expectedLinkId = await link.linkId
                if plaintext == expectedLinkId {
                    await link.close(reason: .destinationClosed)
                    activeLinks.removeValue(forKey: packet.destination)
                    let hexPrefix = packet.destination.prefix(8).logHex
                    logger.info("Link \(hexPrefix) closed by remote peer (verified)")
                } else {
                    logger.warning("LINKCLOSE payload mismatch, ignoring")
                }
            } catch {
                logger.error("Failed to decrypt LINKCLOSE: \(error.localizedDescription)")
            }
            return
        }

        // LRRTT (0xFE) - RTT measurement packet (completes link establishment for responder)
        if packet.context == LinkConstants.CONTEXT_LRRTT {
            logger.debug("LRRTT packet detected (context=0xFE)")
            // Only process if we're the responder and link is in handshake state
            let linkState = await link.state
            let isInitiator = link.initiator

            if !isInitiator && linkState == .handshake {
                logger.debug("Processing LRRTT for responder link")
                do {
                    let plaintext = try await link.decrypt(packet.data)
                    logger.debug("Decrypted LRRTT: \(plaintext.count) bytes")
                    try await link.processLRRTT(plaintext)
                    let hexPrefix = packet.destination.prefix(8).logHex
                    logger.info("Link \(hexPrefix) establishment complete (responder)")
                } catch {
                    // As with a bad proof: ignored, and the real one may still
                    // come. The establishment timeout ends the link if not.
                    logger.warning("Ignored an LRRTT that doesn't check out: \(error.localizedDescription)")
                }
            } else {
                logger.debug("Ignoring LRRTT (initiator=\(isInitiator), state=\(String(describing: linkState)))")
            }
            return
        }

        // CHANNEL (0x0E) - typed message channel data (encrypted)
        if packet.context == PacketContext.CHANNEL {
            do {
                let plaintext = try await link.decrypt(packet.data)
                await link.handleChannelData(plaintext)
            } catch {
                logger.error("Failed to decrypt CHANNEL data: \(error.localizedDescription)")
            }
            return
        }

        // REQUEST (0x09) - incoming request from peer (encrypted)
        // Python: link.decrypt(packet.data), unpack msgpack([timestamp, pathHash, data])
        if packet.context == RequestPacketContext.request {
            logger.debug("REQUEST packet detected (context=0x09), dataLen=\(packet.data.count)")
            do {
                let plaintext = try await link.decrypt(packet.data)
                logger.debug("Decrypted REQUEST: \(plaintext.count) bytes")

                // G15. This branch decrypted the request and dropped it, under
                // a note saying we are typically the client — which was true
                // until something wanted to be asked for things. A propagation
                // node is exactly that: `/get` and `/offer` are requests other
                // people make of it.
                //
                // The request id is the requesting packet's own truncated
                // hash, which is what the requester is waiting on and what
                // `respond(to:)` keys the answer by (Link.py:996).
                await link.handleIncomingRequest(
                    requestID: packet.getTruncatedHash(),
                    plaintext: plaintext
                )
            } catch {
                logger.error("Failed to decrypt REQUEST: \(error.localizedDescription)")
            }
            return
        }

        // RESPONSE (0x0A) - response to our request (encrypted)
        // Python: link.decrypt(packet.data), unpack msgpack([requestId, responseData])
        if packet.context == RequestPacketContext.response {
            logger.debug("RESPONSE packet detected (context=0x0A), dataLen=\(packet.data.count)")
            do {
                let plaintext = try await link.decrypt(packet.data)
                logger.debug("Decrypted RESPONSE: \(plaintext.count) bytes")

                // Unpack msgpack([requestId, responseData])
                // responseData can be ANY msgpack type (array, binary, map, etc.)
                // Re-pack elements[1] back to bytes for the receipt handler
                if let value = try? unpackMsgPack(plaintext),
                   case .array(let elements) = value,
                   elements.count >= 2,
                   case .binary(let requestId) = elements[0] {
                    let responseData = packMsgPack(elements[1])
                    logger.debug("RESPONSE for request \(requestId.prefix(8).map { String(format: "%02x", $0) }.joined()), data=\(responseData.count) bytes")
                    await link.handleRequestResponse(requestId: requestId, data: responseData)
                } else {
                    logger.warning("Failed to parse RESPONSE msgpack from plaintext \(plaintext.count) bytes")
                }
            } catch {
                logger.error("Failed to decrypt RESPONSE: \(error.localizedDescription)")
            }
            return
        }

        // Decrypt and process (encrypted link data)
        // Resource packets (0x01-0x07) are already handled above by wire context.
        // Everything here is regular encrypted link data (context 0x00 = NONE).
        do {
            let plaintext = try await link.decrypt(packet.data)
            logger.debug("Decrypted \(plaintext.count) bytes")

            // Try generic packet callback first (Python: link.set_packet_callback)
            // Other protocols use this for raw per-link data delivery
            let delivered = await link.deliverToPacketCallback(data: plaintext, packet: packet)
            if delivered {
                logger.debug("Delivered to packet callback, dataLen=\(plaintext.count)")
                return
            }
            logger.debug("No packetCallback — fell through to LXMF routing, dataLen=\(plaintext.count)")

            // Regular data packet - deliver via callback
            // For LXMF direct delivery, the plaintext is a complete LXMF message:
            // [dest_hash:16][source_hash:16][signature:64][msgpack_payload]
            // Extract destination hash from first 16 bytes and deliver to that callback
            guard plaintext.count >= 16 else {
                let hexPrefix = packet.destination.prefix(4).logHex
                logger.warning("Link data too short for LXMF on link \(hexPrefix, privacy: .public)...")
                return
            }

            let lxmfDestHash = Data(plaintext.prefix(16))
            guard accepts(lxmfDestHash, over: link) else {
                logger.warning("Dropped link data for \(lxmfDestHash.prefix(4).logHex, privacy: .public)...: not an address this link is for")
                return
            }
            let lxmfDestHex = lxmfDestHash.prefix(4).logHex
            let linkHex = packet.destination.prefix(4).logHex
            logger.debug("Delivering \(plaintext.count, privacy: .public) bytes from link \(linkHex, privacy: .public)... to LXMF dest \(lxmfDestHex, privacy: .public)...")

            // Deliver to the LXMF destination's callback. Pass the
            // ORIGINAL link packet — its destination is the linkId,
            // and the LXMF delivery callback uses
            // `packet.getFullHash()` / `getTruncatedHash()` to compute
            // the proof reply. Rewriting `destination` to lxmfDestHash
            // would change those hashes, so the proof we send back
            // would not match the receipt the sender registered for
            // the original link-DATA packet — DIRECT delivery would
            // never advance to `delivered` for the sender even though
            // the message arrived correctly.
            //
            // The receiving interface is attached here as the plain-packet
            // path does (Hail patch). It is local metadata, not part of
            // the wire bytes, so the hashes above are unchanged; without it
            // every DIRECT message arrived with no interface recorded.
            var linkPacket = packet
            linkPacket.receivingInterface = interfaceId
            await callbackManager.deliver(
                data: plaintext,
                packet: linkPacket,
                to: lxmfDestHash
            )
        } catch {
            let hexPrefix = packet.destination.prefix(4).logHex
            logger.warning("Failed to decrypt link data for \(hexPrefix, privacy: .public)...: \(error.localizedDescription, privacy: .public)")
        }
    }

    /// Whether data that names `address` may be delivered from `link`.
    ///
    /// The address comes from the data itself, so on its own it says nothing. In
    /// Python the link's packet callback belongs to one LXMF router, which only
    /// takes messages for its own delivery destinations.
    ///
    /// - On a link opened to one of our destinations: that destination.
    /// - On a link we opened, where the other end answers over it: a destination
    ///   of the identity the link was opened with.
    private func accepts(_ address: Data, over link: Link) -> Bool {
        guard link.initiator else { return address == link.destination.hash }
        guard let owner = destinations[address]?.identity else { return false }
        return owner.publicKeys == link.localIdentity.publicKeys
    }

    /// Check if data has valid LXMF message structure.
    ///
    /// LXMF messages have format: [dest_hash:16][source_hash:16][signature:64][msgpack]
    /// This function validates the structure to distinguish from resource packets.
    ///
    /// - Parameter data: Decrypted payload data
    /// - Returns: true if the data appears to be an LXMF message
    private func isValidLXMFStructure(_ data: Data) -> Bool {
        // LXMF minimum: 16 (dest) + 16 (source) + 64 (sig) + 1 (msgpack) = 97 bytes
        guard data.count >= 97 else { return false }

        // The signature starts at byte 32 and is 64 bytes
        // Ed25519 signatures have specific properties we could check,
        // but for simplicity, just verify the structure looks right:
        // - Bytes 0-15: destination hash (random bytes)
        // - Bytes 16-31: source hash (random bytes)
        // - Bytes 32-95: Ed25519 signature
        // - Bytes 96+: msgpack data

        // Check if byte 96 looks like valid msgpack start
        // Common msgpack prefixes:
        // - 0x80-0x8f: fixmap
        // - 0x90-0x9f: fixarray
        // - 0xa0-0xbf: fixstr
        // - 0xc0-0xdf: various types
        // - 0xe0-0xff: negative fixint
        let msgpackStart = data[data.startIndex.advanced(by: 96)]

        // Msgpack data typically starts with a map or array for LXMF
        // Maps: 0x80-0x8f (fixmap) or 0xde-0xdf (map16/32)
        // Arrays: 0x90-0x9f (fixarray) or 0xdc-0xdd (array16/32)
        let looksLikeMsgpack = (msgpackStart >= 0x80 && msgpackStart <= 0x9f) ||
                               (msgpackStart >= 0xdc && msgpackStart <= 0xdf)

        return looksLikeMsgpack
    }

    /// Handle regular (non-link) DATA packet.
    ///
    /// For SINGLE destination packets, decrypts the data using the destination's
    /// identity before delivering to the callback. This is required for OPPORTUNISTIC
    /// LXMF delivery which sends encrypted single-packet messages.
    ///
    /// - Parameters:
    ///   - packet: DATA packet
    ///   - interfaceId: ID of interface that received the packet
    private func handleRegularData(_ packet: Packet, from interfaceId: String) async {
        let destHash = packet.destination
        let hexPrefix = destHash.prefix(8).logHex

        logger.debug("handleRegularData: destHash=\(hexPrefix), registeredDests=\(self.destinations.count), destType=\(String(describing: packet.header.destinationType))")

        // Check if destination is local
        guard let destination = destinations[destHash] else {
            // Not local — try forwarding if transport is enabled and this is a HEADER_2 addressed to us
            if transportEnabled,
               packet.header.headerType == .header2,
               let transportAddr = packet.transportAddress,
               transportAddr == transportIdentityHash {
                await forwardDataPacket(packet, from: interfaceId)
            } else {
                logger.debug("Destination \(hexPrefix) NOT registered locally, dropping packet")
            }
            return
        }

        logger.debug("Destination \(hexPrefix) IS local, proceeding to decrypt")

        // Determine data to deliver - decrypt if needed
        var deliveryData = packet.data

        // SINGLE destination packets are encrypted to the destination's identity
        // They must be decrypted using Identity.decrypt() with the identity hash as HKDF salt
        if packet.header.destinationType == .single {
            guard let identity = destination.identity else {
                logger.warning("Cannot decrypt SINGLE packet: destination \(hexPrefix, privacy: .public)... has no identity")
                return
            }

            guard identity.hasPrivateKeys else {
                logger.warning("Cannot decrypt SINGLE packet: destination \(hexPrefix, privacy: .public)... identity has no private keys")
                return
            }

            do {
                // IMPORTANT: HKDF salt is the IDENTITY hash (SHA256(publicKeys)[:16]),
                // NOT the destination hash. This matches Python RNS Identity.get_salt().
                let identityHash = identity.hash
                logger.debug("Attempting decrypt, identityHash=\(identityHash.prefix(8).map { String(format: "%02x", $0) }.joined()), ciphertext len=\(packet.data.count)")

                // Use ratchet fallback chain if destination has ratchets enabled
                let ratchetKeys: [Data]
                let enforce: Bool
                if let ratchetMgr = destination.ratchetManager {
                    ratchetKeys = await ratchetMgr.allRatchetPrivateKeys()
                    enforce = destination.ratchetsEnforced
                } else {
                    ratchetKeys = []
                    enforce = false
                }

                if !ratchetKeys.isEmpty {
                    deliveryData = try identity.decrypt(
                        packet.data,
                        identityHash: identityHash,
                        ratchets: ratchetKeys,
                        enforceRatchets: enforce
                    )
                } else {
                    deliveryData = try identity.decrypt(packet.data, identityHash: identityHash)
                }

                let dataHex = deliveryData.prefix(16).logHex
                logger.debug("Decrypted SINGLE packet: \(deliveryData.count) bytes, data[0:16]=\(dataHex)")
            } catch {
                logger.error("Decryption failed: \(error.localizedDescription)")
                logger.warning("Failed to decrypt SINGLE packet for \(hexPrefix, privacy: .public)...: \(error.localizedDescription, privacy: .public)")
                return
            }
        }

        // Attach the receiving interface ID (NOT the human-readable name)
        // to the packet before delivery. Callbacks (notably the path-request
        // handler) need the stable id to look up the interface in the
        // `interfaces` map and decide where to send a targeted response.
        // Earlier code stored the name when available, which made
        // `packet.receivingInterface` ambiguous (sometimes name, sometimes
        // id) and forced handlers to fall back to the racy
        // `lastReceivedInterfaceId` global instead — which let path-response
        // routing leak to peers that just happened to be the most-recent
        // sender of any packet at handler-dispatch time. If a caller wants
        // a display name they can call `getInterfaceName(for:)`.
        var deliveryPacket = packet
        deliveryPacket.receivingInterface = interfaceId

        // Deliver decrypted data via callback manager
        logger.debug("Calling callbackManager.deliver() for destHash=\(hexPrefix)")
        await callbackManager.deliver(
            data: deliveryData,
            packet: deliveryPacket,
            to: destHash
        )
        logger.debug("callbackManager.deliver() returned for destHash=\(hexPrefix)")

        // Send proof back for SINGLE destination opportunistic packets.
        // Python Transport calls packet.prove() after local delivery for SINGLE destinations.
        // Proof format: HEADER_1 / PROOF / BROADCAST / SINGLE
        //   destination = packet.getTruncatedHash() (16 bytes)
        //   data        = identity.sign(packet.getFullHash()) (64 bytes)
        //
        // Reference: Python RNS/Packet.py ProofDestination.type = RNS.Destination.SINGLE.
        // The destinationType MUST be .single (not .plain) — the wire-format flag is set
        // from the proof destination's type, and using .plain produces a malformed proof
        // that Python/Android receivers cannot validate against the original packet.
        if packet.header.destinationType == .single,
           !ownerProvenDestinations.contains(destHash),
           let identity = destination.identity,
           identity.hasPrivateKeys {
            do {
                let signature = try identity.sign(packet.getFullHash())
                let proofHeader = PacketHeader(
                    headerType: .header1,
                    hasContext: false,
                    hasIFAC: false,
                    transportType: .broadcast,
                    destinationType: .single,
                    packetType: .proof,
                    hopCount: 0
                )
                let proofPacket = Packet(
                    header: proofHeader,
                    destination: packet.getTruncatedHash(),
                    transportAddress: nil,
                    context: 0x00,
                    data: signature
                )
                let encoded = proofPacket.encode()
                // Route through sendToInterface (NOT interface.send directly) so applyIFAC
                // runs on the outbound bytes. Calling iface.send directly skips IFAC and
                // produces a raw proof that IFAC-configured peers reject as "IFAC validation
                // failed" — the same anti-pattern previously fixed for LINKPROOF send.
                if interfaces[interfaceId] != nil {
                    try await sendToInterface(encoded, interfaceId: interfaceId)
                    logger.debug("Proof sent for packet \(hexPrefix), sig=\(signature.prefix(8).map { String(format: "%02x", $0) }.joined())...")
                }
            } catch {
                logger.error("Failed to send proof: \(error.localizedDescription)")
            }
        }
    }

    /// Process an announce packet via the announce handler.
    ///
    /// Implements Python Transport.py announce processing with:
    /// - Local rebroadcast detection via AnnounceTable
    /// - AnnounceFilter for per-interface mode filtering
    /// - Queued retransmission instead of immediate rebroadcast
    /// - Rate limiting via interface config
    /// - Transport enabled check before rebroadcast
    ///
    /// - Parameters:
    ///   - packet: Announce packet to process
    ///   - interfaceId: ID of interface that received the announce
    private func processAnnounce(packet: Packet, from interfaceId: String) async {
        // L6: Apply ingress storm detection only for unknown destinations
        // Known destinations are legitimate updates and should not be rate-limited
        let hasPath = await pathTable.hasPath(for: packet.destination)
        if !hasPath {
            recordAnnounceIngress(interfaceId: interfaceId)
            if shouldIngressLimit(interfaceId: interfaceId) {
                onDiagnostic?("[ANNOUNCE] Ingress limit reached for interface \(interfaceId)")
                return
            }
        }

        // C3: Drop announces for our own destinations to prevent path table corruption
        // Python reference: Transport.py received_announce() checks destination in local_client_interfaces
        if isLocalDestination(packet.destination) {
            onDiagnostic?("[ANNOUNCE] Ignoring announce for own destination")
            return
        }

        // Get interface mode
        let mode = getInterfaceMode(for: interfaceId)

        // L2: Rebroadcast detection moved to after validation (inside .recordedAndRebroadcast case)

        // Process via announce handler
        let result = await announceHandler.process(
            packet: packet,
            from: interfaceId,
            interfaceMode: mode
        )

        // Attribute this announce's own radio reading to the peer that sent it.
        //
        // The per-packet caches have been written on every reception and read by
        // nothing, which is why every per-peer signal meter in the app falls
        // back to hop-count arithmetic: what reached the app was the
        // *interface's* last reception from anyone, stamped identically onto
        // every peer heard through it — so a five-hop node whose announce landed
        // during a strong reception drew the same bars as the peer in the room.
        // Keyed by packet hash, the reading is this announce, from this peer,
        // over this bearer.
        if case .ignored = result {} else {
            let stats = radioStats(forPacketHash: packet.getFullHash())
            if !stats.isEmpty {
                announceRadioStats[packet.destination] = stats
            }
        }

        // Anything that was not rejected is an announce we heard, whether or
        // not it moved a path. See `announcesHeard`.
        //
        // **Not `.alreadySeen`.** That is the same announce arriving twice —
        // over two interfaces, or relayed back — rather than the peer
        // transmitting again, so it is not evidence of anything a liveness feed
        // wants. Yielding on it also doubled the rate on a two-interface node,
        // which is every node with a radio and a hub.
        if case .ignored = result {} else {
            announceHeardContinuation?.yield(packet.destination)
        }

        // Handle result
        switch result {
        case .ignored(let reason):
            let hexPrefix = packet.destination.prefix(4).logHex
            logger.debug("Announce ignored (\(String(describing: reason), privacy: .public)) for \(hexPrefix, privacy: .public)...")

        case .recorded(let destHash):
            // C17: Check pending discovery path requests on announce arrival
            if transportEnabled, let prEntry = discoveryPathRequests.removeValue(forKey: destHash) {
                if let prInterfaceId = prEntry.requestingInterfaceId {
                    let transportId = transportIdentityHash ?? Data(repeating: 0, count: 16)
                    let pathResponsePacket = Packet(
                        header: PacketHeader(
                            headerType: .header2,
                            hasContext: packet.header.hasContext,
                            hasIFAC: false,
                            transportType: .transport,
                            destinationType: packet.header.destinationType,
                            packetType: .announce,
                            hopCount: packet.header.hopCount
                        ),
                        destination: packet.destination,
                        transportAddress: transportId,
                        context: PacketContext.PATH_RESPONSE,
                        data: packet.data
                    )
                    let encoded = pathResponsePacket.encode()
                    do {
                        try await sendToInterface(encoded, interfaceId: prInterfaceId)
                        onDiagnostic?("[TRANSPORT] Sent PATH_RESPONSE for \(destHash.prefix(4).map { String(format: "%02x", $0) }.joined()) to \(prInterfaceId)")
                    } catch {
                        onDiagnostic?("[TRANSPORT] Failed to send PATH_RESPONSE: \(error)")
                    }
                }
            }
            let hexPrefix = destHash.prefix(4).logHex
            logger.info("Path recorded for destination \(hexPrefix, privacy: .public)...")
            await processPendingPackets(for: destHash)

        case .recordedAndRebroadcast(let destHash, let rebroadcastPacket):
            let hexPrefix = destHash.prefix(4).logHex
            let isLocal = isLocalDestination(destHash)

            // L2: Local rebroadcast detection (moved here, after validation)
            // For HEADER_2 announces, check if this is our own rebroadcast heard back
            if packet.header.headerType == .header2, packet.transportAddress != nil {
                let detected = await announceTable.recordLocalRebroadcast(
                    destinationHash: destHash,
                    incomingHops: packet.header.hopCount
                )
                if detected {
                    logger.debug("Local rebroadcast detected for \(hexPrefix, privacy: .public)...")
                }
            }

            // C17: Check pending discovery path requests on announce arrival
            if transportEnabled, let prEntry = discoveryPathRequests.removeValue(forKey: destHash) {
                if let prInterfaceId = prEntry.requestingInterfaceId {
                    let transportId = transportIdentityHash ?? Data(repeating: 0, count: 16)
                    let pathResponsePacket = Packet(
                        header: PacketHeader(
                            headerType: .header2,
                            hasContext: rebroadcastPacket.header.hasContext,
                            hasIFAC: false,
                            transportType: .transport,
                            destinationType: rebroadcastPacket.header.destinationType,
                            packetType: .announce,
                            hopCount: rebroadcastPacket.header.hopCount
                        ),
                        destination: rebroadcastPacket.destination,
                        transportAddress: transportId,
                        context: PacketContext.PATH_RESPONSE,
                        data: rebroadcastPacket.data
                    )
                    let encoded = pathResponsePacket.encode()
                    do {
                        try await sendToInterface(encoded, interfaceId: prInterfaceId)
                        onDiagnostic?("[TRANSPORT] Sent PATH_RESPONSE for \(hexPrefix) to \(prInterfaceId)")
                    } catch {
                        onDiagnostic?("[TRANSPORT] Failed to send PATH_RESPONSE: \(error)")
                    }
                }
            }

            // Transport.py:1741: Only rebroadcast if transport_enabled or local destination
            if transportEnabled || isLocal {
                // C18: PATH_RESPONSE bypasses rate limiting (Python Transport.py)
                // Rate limiting check (Transport.py:1691-1720)
                let sourceInterface = interfaces[interfaceId]
                if packet.context != PacketContext.PATH_RESPONSE,
                   let rateTarget = sourceInterface?.config.announceRateTarget {
                    let blocked = await announceTable.isRateBlocked(
                        destinationHash: destHash,
                        rateTarget: rateTarget,
                        rateGrace: sourceInterface?.config.announceRateGrace ?? 0,
                        ratePenalty: sourceInterface?.config.announceRatePenalty ?? 0
                    )
                    if blocked {
                        logger.info("Announce for \(hexPrefix, privacy: .public)... rate-blocked")
                        await processPendingPackets(for: destHash)
                        return
                    }
                }

                // M5: PATH_RESPONSE bypasses announce table — send immediately
                if packet.context == PacketContext.PATH_RESPONSE {
                    let transportId = transportIdentityHash ?? Data(repeating: 0, count: 16)
                    let prHeader = PacketHeader(
                        headerType: .header2,
                        hasContext: rebroadcastPacket.header.hasContext,
                        hasIFAC: false,
                        transportType: .transport,
                        destinationType: rebroadcastPacket.header.destinationType,
                        packetType: .announce,
                        hopCount: rebroadcastPacket.header.hopCount
                    )
                    let prPacket = Packet(
                        header: prHeader,
                        destination: rebroadcastPacket.destination,
                        transportAddress: transportId,
                        context: PacketContext.PATH_RESPONSE,
                        data: rebroadcastPacket.data
                    )
                    try? await sendToAllInterfaces(prPacket)
                    logger.info("PATH_RESPONSE for \(hexPrefix, privacy: .public)... sent immediately")
                } else {
                    // Queue for retransmission via AnnounceTable
                    let receivedFrom: Data
                    if let transportId = rebroadcastPacket.transportAddress {
                        receivedFrom = transportId
                    } else {
                        receivedFrom = destHash
                    }

                    await announceTable.insert(
                        destinationHash: destHash,
                        packet: rebroadcastPacket,
                        hops: rebroadcastPacket.header.hopCount,
                        receivedFrom: receivedFrom,
                        receivingInterfaceId: interfaceId
                    )
                    logger.info("Announce for \(hexPrefix, privacy: .public)... queued for retransmission")
                }
            } else if let _ = pendingLocalPathRequests.removeValue(forKey: destHash) {
                // E12: Retransmit for pending local path request
                let receivedFrom: Data
                if let transportId = rebroadcastPacket.transportAddress {
                    receivedFrom = transportId
                } else {
                    receivedFrom = destHash
                }
                await announceTable.insert(
                    destinationHash: destHash,
                    packet: rebroadcastPacket,
                    hops: rebroadcastPacket.header.hopCount,
                    receivedFrom: receivedFrom,
                    isLocalClient: true,
                    receivingInterfaceId: interfaceId
                )
            } else {
                logger.debug("Transport disabled, not rebroadcasting \(hexPrefix, privacy: .public)...")
            }

            await processPendingPackets(for: destHash)
        }
    }

    /// Retransmit announces from the announce table as HEADER_2 packets.
    ///
    /// Called periodically (~1s) to process queued announce retransmissions.
    /// Packets are rebroadcast as HEADER_2 with the local transport identity hash.
    /// Per-interface AnnounceFilter is applied before sending.
    ///
    /// Reference: Python Transport.py:518-579
    private func processAnnounceRetransmissions() async {
        let actions = await announceTable.processRetransmissions()
        guard !actions.isEmpty else { return }

        for action in actions {
            // Build HEADER_2 retransmission packet
            let transportId = transportIdentityHash ?? Data(repeating: 0, count: 16)

            let newHeader = PacketHeader(
                headerType: .header2,
                hasContext: action.packet.header.hasContext,  // Preserve original (ratchet flag)
                hasIFAC: false,
                transportType: .transport,
                destinationType: action.packet.header.destinationType,
                packetType: .announce,
                hopCount: action.hops
            )

            let retransmitPacket = Packet(
                header: newHeader,
                destination: action.packet.destination,
                transportAddress: transportId,
                context: action.blockRebroadcasts ? PacketContext.PATH_RESPONSE : PacketContext.NONE,
                data: action.packet.data
            )

            let encoded = retransmitPacket.encode()
            let destHex = action.destinationHash.prefix(4).map { String(format: "%02x", $0) }.joined()

            // C13: Determine source interface mode from the receiving interface
            let sourceMode: InterfaceMode?
            if let recvIfId = action.receivingInterfaceId {
                sourceMode = getInterfaceMode(for: recvIfId)
            } else {
                sourceMode = nil
            }

            for (id, interface) in interfaces {
                // C13: Skip the interface the announce was received from (Python behavior)
                if let recvIfId = action.receivingInterfaceId, id == recvIfId { continue }

                // Skip specific interface override
                if let attachedId = action.attachedInterfaceId, id != attachedId { continue }

                // A mesh parent is not a way out; its children are. Sending
                // here as well would either transmit nothing (BLE) or send the
                // same announce to every peer twice (local network).
                guard interfaceTransmitsDirectly(id) else { continue }

                // Apply AnnounceFilter per-outgoing-interface
                // Python Transport.py:1041: announce filter only runs when
                // attached_interface is None (broadcast). When attached_interface
                // is set, it's a targeted response (e.g. path request reply)
                // that bypasses filtering.
                //
                // Runs before the queueing decision, not after it: an announce
                // this interface would refuse to carry has no business taking
                // up a place in the queue in order to be refused later.
                if action.attachedInterfaceId == nil {
                    let outgoingMode = interface.config.mode
                    let isLocal = isLocalDestination(action.destinationHash)
                    guard AnnounceFilter.shouldForward(
                        outgoingMode: outgoingMode,
                        sourceMode: sourceMode,
                        isLocalDestination: isLocal
                    ) else {
                        continue
                    }
                }

                // Not now — but not never.
                //
                // Two reasons an interface cannot carry this announce yet: its
                // C14 bandwidth budget is spent, or it is simply not connected.
                // The second used to `continue`, which dropped the announce for
                // that side for good. Relaying between a radio and the phones
                // beside it *is* announce rebroadcast, and a UV-Pro reconnects
                // several times an hour — so every announce that arrived during
                // a reconnect window was lost for the radio, and relaying looked
                // intermittent while being switched firmly on. The drain gates
                // on `.connected`, so a queued announce goes out when the
                // interface comes back.
                let budgetSpent = announceAllowedAt[id].map { Date() < $0 } ?? false
                if interface.state != .connected || budgetSpent {
                    enqueueAnnounce(
                        destination: action.destinationHash,
                        hops: action.hops,
                        emitted: AnnounceQueueEntry.announceEmitted(from: action.packet.data),
                        encoded: encoded,
                        isOwn: false,
                        on: id
                    )
                    continue
                }

                do {
                    // E8: Apply IFAC per-interface before transmitting
                    let transmitData = applyIFAC(raw: encoded, interfaceId: id)
                    try await interface.send(transmitData)
                    // An announce carried for somebody else — on a quiet mesh this moves
                    // before anything else does, so it is the first sign a relay works.
                    countForward(bytes: transmitData.count, isAnnounce: true)

                    // C14: Update announce bandwidth tracking
                    let bitrate = interface.config.bitrate
                    if bitrate > 0 {
                        let txTime = Double(encoded.count * 8) / Double(bitrate)
                        let waitTime = txTime / TransportConstants.ANNOUNCE_CAP
                        announceAllowedAt[id] = Date().addingTimeInterval(waitTime)
                    }

                    logger.debug("Retransmitted announce for \(destHex, privacy: .public)... via \(id, privacy: .public)")
                } catch {
                    logger.warning("Failed to retransmit announce to \(id, privacy: .public): \(error.localizedDescription, privacy: .public)")
                }
            }
        }

        // E3: Reinsert held announces after retransmission cycle
        for (destHash, heldPacket) in heldAnnounces {
            await announceTable.insert(
                destinationHash: destHash,
                packet: heldPacket,
                hops: heldPacket.header.hopCount,
                receivedFrom: destHash,
                blockRebroadcasts: true
            )
        }
        heldAnnounces.removeAll()
    }

    /// E5: Send the next held announce on each interface that may carry one.
    ///
    /// Python (Interface.py:246): min-hop first, then oldest arrival.
    ///
    /// Each entry leaves the queue, and its airtime is booked, before the send
    /// suspends. An announce queued during the send would otherwise be lost,
    /// and a second drain could send the same one twice.
    private func drainAnnounceQueues() async {
        for id in Array(announceQueues.keys) {
            let now = Date()
            guard let interface = interfaces[id] else { continue }
            // Our own announce isn't kept for an interface that went down: the
            // app announces again when it is back, and this one would be extra.
            let connected = interface.state == .connected
            announceQueues[id]?.removeAll {
                now.timeIntervalSince($0.time) > TransportConstants.QUEUED_ANNOUNCE_LIFE || ($0.isOwn && !connected)
            }
            guard let queue = announceQueues[id], !queue.isEmpty else {
                announceQueues[id] = nil
                continue
            }
            // A mesh parent transmits nothing of its own; its children each
            // hold their own queue.
            guard connected, interfaceTransmitsDirectly(id) else { continue }
            guard let next = queue.indices
                .filter({ releaseTime(of: queue[$0], on: id) <= now })
                .min(by: { (queue[$0].hops, queue[$0].time) < (queue[$1].hops, queue[$1].time) })
            else { continue }

            let entry = queue[next]
            announceQueues[id]?.remove(at: next)
            let bitrate = interface.config.bitrate
            if bitrate > 0 {
                let txTime = Double(entry.encoded.count * 8) / Double(bitrate)
                announceAllowedAt[id] = now.addingTimeInterval(txTime / TransportConstants.ANNOUNCE_CAP)
            }
            do {
                // E8: IFAC is applied here rather than at queueing time.
                // The queue holds the plain encoding — the same bytes the
                // immediate path hands to `applyIFAC` — so an announce that
                // waited out a reconnect goes onto an IFAC'd connection
                // wearing the same authentication as one that did not.
                // Sending `entry.encoded` raw put unauthenticated bytes on
                // any connection with a network name, and every queued
                // announce would have been dropped at the far end.
                try await interface.send(applyIFAC(raw: entry.encoded, interfaceId: id))
                if entry.isOwn {
                    ownAnnounceSent(entry.destination, emitted: entry.emitted, on: id, at: now)
                    onDiagnostic?("[ANNOUNCE] held announce for \(entry.destination.prefix(8).logHex) sent on \(id)")
                }
            } catch {
                logger.warning("Failed to send queued announce via \(id, privacy: .public)")
            }
        }
        scheduleAnnounceQueueWake()
    }

    /// H3: Clean up closed links from pendingLinks and activeLinks dictionaries.
    /// Prevents unbounded memory growth from accumulated dead links.
    ///
    /// Python also expires the path to a destination whose link never came up
    /// (`Transport.jobs`). Callers here do that themselves when they give up on
    /// a link, which is minutes before its own timeout can close it; by then
    /// the path may be a new one, and good. See port-deviations.md.
    private func cleanupLinks() async {
        for (linkId, link) in pendingLinks {
            let linkState = await link.state
            if linkState.isTerminal {
                pendingLinks.removeValue(forKey: linkId)
            }
        }
        for (linkId, link) in activeLinks {
            let linkState = await link.state
            if linkState.isTerminal {
                activeLinks.removeValue(forKey: linkId)
            }
        }
    }

    /// Throttle counter for periodic cleanup in retransmission loop (H4/H3).
    private var tableCullCounter: Int = 0

    /// H3/H4: Periodic cleanup of links and paths, throttled to every ~5 seconds.
    private func periodicTableCleanup() async {
        tableCullCounter += 1
        guard tableCullCounter % 5 == 0 else { return }
        let activeIds = Set(interfaces.keys)
        await pathTable.cleanup(activeInterfaceIds: activeIds, keepingKeysFor: PathEntry.standardExpiration)
        await cleanupLinks()
    }

    /// Clear out what has ended or expired, on a node that doesn't relay.
    ///
    /// Python runs its table jobs on every instance. Here they ran only from
    /// the retransmission loop, which only a relaying node starts, so on an
    /// ordinary phone finished links, receipts and expired paths stayed until
    /// the app closed.
    ///
    /// Not the same pass as `periodicTableCleanup`: that one also drops paths
    /// whose interface is gone, and on a phone a path restored at launch names
    /// an interface that hasn't come up yet.
    func runHousekeeping(cleaningPaths: Bool) async {
        cleanupDiscoveryPathRequests()
        await cleanupLinks()
        if cleaningPaths {
            await pathTable.cleanup(keepingKeysFor: PathEntry.standardExpiration)
        }
    }

    /// How often `runHousekeeping` runs. Paths are cleaned every fourth time.
    private var housekeepingInterval: TimeInterval = 15
    func setHousekeepingIntervalForTesting(_ interval: TimeInterval) { housekeepingInterval = interval }

    /// Started with the first interface and left running; it does nothing while
    /// the retransmission loop is doing the same work.
    private func startHousekeeping() {
        guard housekeepingTask == nil else { return }
        let interval = housekeepingInterval
        housekeepingTask = Task { [weak self] in
            var pass = 0
            while !Task.isCancelled {
                try? await Task.sleep(for: .seconds(interval), tolerance: .seconds(interval / 3))
                guard let self else { return }
                pass += 1
                if await self.retransmissionTask == nil {
                    await self.runHousekeeping(cleaningPaths: pass % 4 == 0)
                }
            }
        }
    }

    /// Clean up expired discovery path requests and periodic maintenance.
    private func cleanupDiscoveryPathRequests() {
        // E12: Cull pending local path requests for removed interfaces
        pendingLocalPathRequests = pendingLocalPathRequests.filter { interfaces[$0.value] != nil || $0.value.isEmpty }
        // E13: Cull expired receipts
        validatedReceipts = validatedReceipts.filter { Date() <= $0.value.timeout }
        let now = Date()
        discoveryPathRequests = discoveryPathRequests.filter { $0.value.timeout > now }
    }

    /// Start the periodic announce retransmission task.
    ///
    /// Called when transport is set up. Runs every ~1 second.
    public func startRetransmissionLoop() {
        guard retransmissionTask == nil else { return }
        retransmissionTask = Task { [weak self] in
            while !Task.isCancelled {
                try? await Task.sleep(for: .seconds(1))
                guard let self = self else { break }
                await self.processAnnounceRetransmissions()
                await self.drainAnnounceQueues()
                await self.cleanupDiscoveryPathRequests()
                await self.cullTransportTables()
                await self.periodicTableCleanup()
            }
        }
    }

    /// Stop the periodic announce retransmission task.
    public func stopRetransmissionLoop() {
        retransmissionTask?.cancel()
        retransmissionTask = nil
    }

    /// Enable or disable transport mode at runtime.
    ///
    /// When enabled, this node rebroadcasts announces and forwards path requests
    /// for other devices on the network.
    ///
    /// - Parameters:
    ///   - enabled: Whether transport mode should be active.
    ///   - identity: Identity whose hash is used as transport_id in HEADER_2 packets.
    ///               Required when enabling; ignored when disabling.
    public func setTransportEnabled(_ enabled: Bool, identity: Identity? = nil) {
        // Refuse rather than relay anonymously. `transportIdentityHash` is the
        // address this node stamps into every HEADER_2 packet it retransmits;
        // enabling without one forwards packets claiming a transport id of
        // sixteen zero bytes, which every other node would then try to route to.
        if enabled, identity == nil {
            logger.error("Refusing to enable transport without an identity")
            return
        }

        transportEnabled = enabled
        // Counters answer "is this working now", so they start from zero each
        // time relaying is switched on rather than accumulating across sessions
        // — a lifetime total keeps looking healthy long after a radio has come
        // unplugged.
        relayCounters = RelayCounters()
        if enabled {
            relayCounters.since = Date()
            transportIdentityHash = identity?.hash
            startRetransmissionLoop()
            Task { await packetHashlist.load() }
        } else {
            transportIdentityHash = nil
            stopRetransmissionLoop()
            // Announces held for other people go with the relaying.
            for id in announceQueues.keys {
                announceQueues[id]?.removeAll { !$0.isOwn }
            }
            Task { await packetHashlist.save() }
            linkTable.removeAll()
            reverseTable.removeAll()
        }
    }

    /// Get the interface mode for a given interface ID.
    ///
    /// - Parameter interfaceId: Interface ID
    /// - Returns: Interface mode, defaults to .full if interface not found
    func getInterfaceMode(for interfaceId: String) -> InterfaceMode {
        guard let interface = interfaces[interfaceId] else {
            return .full // Default to full mode
        }
        return interface.config.mode
    }

    // MARK: - E8: IFAC Validation

    /// E8: Validate IFAC on raw wire bytes.
    ///
    /// Matches Python Transport.py inbound() IFAC validation:
    /// 1. If interface has no IFAC, reject packets with IFAC flag set
    /// 2. If interface has IFAC, require IFAC flag set
    /// 3. Extract IFAC, generate HKDF mask, unmask packet
    /// 4. Reconstruct original packet (strip IFAC, clear flag)
    /// 5. Re-sign and verify IFAC matches
    ///
    /// - Parameters:
    ///   - raw: Raw wire bytes
    ///   - interfaceId: ID of the receiving interface
    /// - Returns: Validated packet data (IFAC stripped), or nil if validation failed
    public func validateIFAC(raw: Data, interfaceId: String) -> Data? {
        guard let interface = interfaces[interfaceId] else { return raw }
        let config = interface.config

        guard let ifacKey = config.ifacKey, config.ifacSize > 0 else {
            // No IFAC on this interface — reject if packet has IFAC flag set
            if raw.count >= 1, raw[0] & 0x80 == 0x80 { return nil }
            return raw
        }

        guard let signingSeed = ifacSigningSeeds[interfaceId] else {
            // No cached signing seed — shouldn't happen if addInterface worked
            logger.error("IFAC signing seed not cached for \(interfaceId, privacy: .public)")
            return nil
        }

        let ifacSize = config.ifacSize

        // Require IFAC flag set
        guard raw.count >= 1, raw[0] & 0x80 == 0x80 else {
            // Interface requires IFAC but packet doesn't have it — drop
            return nil
        }

        // Ensure packet is long enough: 2 header + ifacSize + at least 1 byte payload
        guard raw.count > 2 + ifacSize else { return nil }

        // Extract IFAC (not masked, readable directly)
        let ifac = raw[2 ..< 2 + ifacSize]

        // Generate mask: HKDF(derive_from=ifac, salt=ifac_key, length=raw.count)
        let mask = KeyDerivation.deriveKey(
            length: raw.count,
            inputKeyMaterial: Data(ifac),
            salt: ifacKey
        )

        // Unmask: XOR bytes 0-1 and bytes after 2+ifacSize; leave IFAC untouched
        var unmasked = Data(count: raw.count)
        for i in 0 ..< raw.count {
            if i <= 1 || i > ifacSize + 1 {
                // Unmask header and payload
                unmasked[i] = raw[i] ^ mask[i]
            } else {
                // Don't unmask the IFAC itself
                unmasked[i] = raw[i]
            }
        }

        // Clear IFAC flag and reconstruct original packet (strip IFAC)
        let newHeader = Data([unmasked[0] & 0x7F, unmasked[1]])
        let newRaw = newHeader + unmasked[(2 + ifacSize)...]

        // Compute expected IFAC using deterministic Ed25519: sign(original_packet)[-ifacSize:]
        guard let signature = Ed25519Pure.sign(message: newRaw, seed: signingSeed) else {
            logger.error("Ed25519Pure sign failed on \(interfaceId, privacy: .public)")
            return nil
        }
        let expectedIfac = signature.suffix(ifacSize)

        guard Data(ifac) == expectedIfac else {
            logger.debug("IFAC validation failed on \(interfaceId, privacy: .public)")
            return nil
        }

        return newRaw
    }

    /// E8: Apply IFAC to outbound packet bytes.
    ///
    /// Matches Python Transport.transmit() IFAC application:
    /// 1. Sign the raw packet, take last ifacSize bytes as IFAC
    /// 2. Generate HKDF mask from IFAC
    /// 3. Set IFAC flag, insert IFAC between header and payload
    /// 4. Mask everything except the IFAC itself
    ///
    /// - Parameters:
    ///   - raw: Raw packet bytes to transmit
    ///   - interfaceId: ID of the outgoing interface
    /// - Returns: IFAC-protected bytes, or original bytes if no IFAC configured
    public func applyIFAC(raw: Data, interfaceId: String) -> Data {
        guard let config = interfaces[interfaceId]?.config,
              let ifacKey = config.ifacKey,
              config.ifacSize > 0,
              let signingSeed = ifacSigningSeeds[interfaceId] else {
            return raw
        }

        let ifacSize = config.ifacSize

        // Sign the original packet with deterministic Ed25519, take last ifacSize bytes
        guard let signature = Ed25519Pure.sign(message: raw, seed: signingSeed) else { return raw }
        let ifac = signature.suffix(ifacSize)

        // Generate mask: HKDF(derive_from=ifac, salt=ifac_key, length=raw.count+ifacSize)
        let mask = KeyDerivation.deriveKey(
            length: raw.count + ifacSize,
            inputKeyMaterial: Data(ifac),
            salt: ifacKey
        )

        // Set IFAC flag and assemble: header(2) + ifac + payload
        let newHeader = Data([raw[0] | 0x80, raw[1]])
        let newRaw = newHeader + ifac + raw[2...]

        // Mask: XOR everything except the IFAC bytes
        var masked = Data(count: newRaw.count)
        for i in 0 ..< newRaw.count {
            if i == 0 {
                // Mask first byte, but force IFAC flag on
                masked[i] = (newRaw[i] ^ mask[i]) | 0x80
            } else if i == 1 || i > ifacSize + 1 {
                // Mask second header byte and payload
                masked[i] = newRaw[i] ^ mask[i]
            } else {
                // Don't mask the IFAC itself
                masked[i] = newRaw[i]
            }
        }

        return masked
    }

    /// Backward-compatible IFAC validation using InterfaceConfig directly.
    /// Delegates to the interfaceId-based method by looking up the interface.
    public func validateIFAC(raw: Data, interfaceConfig: InterfaceConfig) -> Data? {
        return validateIFAC(raw: raw, interfaceId: interfaceConfig.id)
    }

    // MARK: - E11: Announce Ingress Tracking

    /// E11: Check if announce ingress rate exceeds threshold (storm detection).
    private func shouldIngressLimit(interfaceId: String) -> Bool {
        guard let ts = announceIngressTimestamps[interfaceId], ts.count >= ingressDequeSize else { return false }
        return ts.last!.timeIntervalSince(ts.first!) < 1.0  // 6 announces in <1s = storm
    }

    /// E11: Record an announce ingress event.
    private func recordAnnounceIngress(interfaceId: String) {
        var ts = announceIngressTimestamps[interfaceId] ?? []
        ts.append(Date())
        while ts.count > ingressDequeSize { ts.removeFirst() }
        announceIngressTimestamps[interfaceId] = ts
    }

    // MARK: - E13: Receipt Registration

    /// Register a receipt that is concluded only by a proof its owner accepts.
    ///
    /// `validate` is handed the proof packet, with `receivingInterface` set to
    /// the interface it arrived on, and returns whether the proof is good.
    /// A proof it refuses is ignored and the receipt goes on waiting, as
    /// Python's `PacketReceipt.validate_proof` does.
    ///
    /// - Parameters:
    ///   - hash: 16-byte truncated hash of the packet that was sent
    ///   - timeout: Expiry time in seconds
    ///   - validate: Checks the proof; true concludes the receipt
    public func registerReceipt(
        hash: Data,
        timeout: TimeInterval,
        validating validate: @escaping @Sendable (Packet) async -> Bool
    ) {
        validatedReceipts[hash] = (validate: validate, timeout: Date().addingTimeInterval(timeout))
    }

    /// Stop waiting for a proof registered with `registerReceipt(hash:timeout:validating:)`.
    public func removeValidatedReceipt(hash: Data) {
        validatedReceipts.removeValue(forKey: hash)
    }

    // MARK: - Path Table Access

    /// Get the path table for direct access.
    ///
    /// Used for testing and advanced routing operations.
    public func getPathTable() -> PathTable {
        return pathTable
    }

    /// List all registered interface IDs (for debugging).
    public func listInterfaceIds() -> [String] {
        return Array(interfaces.keys)
    }

    /// Get the callback manager for registering packet callbacks.
    ///
    /// Used by LXMRouter to register callbacks for LXMF delivery destinations.
    ///
    /// - Returns: DefaultCallbackManager instance
    public func getCallbackManager() -> DefaultCallbackManager {
        return callbackManager
    }

    /// Get the announce handler for direct access.
    ///
    /// Used for testing and advanced operations.
    public func getAnnounceHandler() -> AnnounceHandler {
        return announceHandler
    }

    /// Get the announce table for direct access.
    ///
    /// Exposed primarily for conformance bridge observables —
    /// path-response answering logic enqueues cached announces here
    /// for re-transmission. Absence after a path-request is how tests
    /// distinguish "refused to answer" from "normal quiescence".
    public func getAnnounceTable() -> AnnounceTable {
        return announceTable
    }

    // MARK: - Observability for conformance bridge

    /// True if the path table has a route to `destinationHash`.
    public func hasPath(for destinationHash: Data) async -> Bool {
        return await pathTable.hasPath(for: destinationHash)
    }

    /// Hop count to `destinationHash`, or nil if no path is known.
    public func hopsTo(_ destinationHash: Data) async -> UInt8? {
        return await pathTable.lookup(destinationHash: destinationHash)?.hopCount
    }

    /// Full path entry for `destinationHash`, or nil if no path is known.
    public func pathEntry(for destinationHash: Data) async -> PathEntry? {
        return await pathTable.lookup(destinationHash: destinationHash)
    }

    /// True if a pending discovery path request exists for `destinationHash`.
    ///
    /// Exposed for path-discovery conformance tests that assert mode-gated
    /// recursive forwarding fired (or didn't) by observing the
    /// discoveryPathRequests map.
    public func hasDiscoveryPathRequest(for destinationHash: Data) -> Bool {
        return discoveryPathRequests[destinationHash] != nil
    }

    /// Send an unconditional path-request packet.
    ///
    /// Kept for its callers, but it no longer has to do anything special:
    /// `requestPath(for:)` is unthrottled by default now, which is what Python's
    /// `RNS.Transport.request_path` has always been. This used to remove the
    /// throttle entry, call through, and put it back if the call returned
    /// without writing a fresh one — a dance made necessary purely by the
    /// throttle sitting on the explicit path.
    public func sendPathRequestUnconditional(for destinationHash: Data) async {
        await requestPath(for: destinationHash)
    }

    /// Record a path entry in the path table.
    ///
    /// Convenience method for recording paths from validated announces.
    ///
    /// - Parameter entry: Path entry to record
    /// - Returns: true if path was recorded, false if ignored
    @discardableResult
    public func recordPath(entry: PathEntry) async -> Bool {
        let recorded = await pathTable.record(entry: entry)

        // If path was recorded, check for pending packets
        if recorded {
            await processPendingPackets(for: entry.destinationHash)
        }

        return recorded
    }

    // MARK: - Path Request Mechanism

    /// Request a path to a destination.
    ///
    /// This broadcasts a path request packet to all connected interfaces.
    /// The request is throttled to avoid flooding the network.
    ///
    /// When nodes receive the path request, they will respond with an announce
    /// if they have path information for the destination.
    ///
    /// Path requests are sent to the PLAIN destination "Transport.path.request"
    /// with payload: destination_hash (16 bytes) + request_tag (16 bytes)
    ///
    /// Reference: Python RNS Transport.request_path() lines 2541-2588
    ///
    /// - Parameter destinationHash: 16-byte destination hash to request path for
    /// A full round trip for an MTU on the slowest interface currently up.
    ///
    /// Python `Transport.medium_path_timeout` (Transport.py:3205-3208), which
    /// RNS's own clients combine with `PATH_REQUEST_TIMEOUT` as
    /// `max(timeout, medium_path_timeout())` before waiting on a path
    /// (rncp.py:405). The point of it is that a fixed wait is wrong in both
    /// directions: generous enough for LoRa is an age on Wi-Fi, and comfortable
    /// on Wi-Fi gives up on a radio before it has finished transmitting the
    /// answer.
    ///
    /// Zero when no interface reports a bitrate, which is the same "no opinion"
    /// Python returns and leaves the caller's floor to decide.
    public func mediumPathTimeout() -> TimeInterval {
        // Reticulum's MTU. Written as a literal for the same reason the link
        // proof timeout above does: this port has no `Reticulum.MTU` constant.
        let mtuBits = 500.0 * 8
        // Python's `MINIMUM_BITRATE`, guarding against a divide by something
        // absurd on a misconfigured interface.
        let minimumBitrate = 5.0
        // Python's `DEFAULT_PER_HOP_TIMEOUT`.
        let perHopTimeout = 6.0

        guard let lowest = lowestInterfaceBitrate() else { return 0 }
        return 2 * (mtuBits / max(lowest, minimumBitrate)) + perHopTimeout
    }

    /// The bitrate of the slowest interface currently up, or nil when none
    /// reports one. Python `Transport.lowest_interface_bitrate`
    /// (Transport.py:568), read by LXMF 1.2.0 to decide whether a slow medium
    /// is online (LXMRouter.py:1769-1772).
    public func lowestInterfaceBitrate() -> Double? {
        interfaces.values
            .filter { $0.state == .connected }
            .map { Double($0.config.bitrate) }
            .filter { $0 > 0 }
            .min()
    }

    /// A round trip for an MTU over the first hop towards a destination.
    ///
    /// LXMF 1.2.0's `destination_round_trip` (LXMRouter.py:1762-1767), which is
    /// `2 * (first_hop_timeout - DEFAULT_PER_HOP_TIMEOUT) + DEFAULT_PER_HOP_TIMEOUT`
    /// over `Transport.first_hop_timeout` (Transport.py:3194-3197). With no
    /// path it falls back to `mediumPathTimeout()`; with a path whose
    /// interface reports no bitrate it is the bare per-hop timeout.
    /// The bitrate of the interface a destination's path leaves by: nil with no
    /// path, 0 when that interface does not report one.
    public func firstHopBitrate(for destinationHash: Data) async -> Double? {
        guard let entry = await pathTable.lookup(destinationHash: destinationHash) else { return nil }
        return Double(interfaces[entry.interfaceId]?.config.bitrate ?? 0)
    }

    public func destinationRoundTrip(for destinationHash: Data) async -> TimeInterval {
        guard let entry = await pathTable.lookup(destinationHash: destinationHash) else {
            return mediumPathTimeout()
        }
        let bitrate = Double(interfaces[entry.interfaceId]?.config.bitrate ?? 0)
        let mtuTime = bitrate > 0 ? (500.0 * 8) / bitrate : 0
        return 2 * mtuTime + 6.0
    }

    /// Ask the network where a destination is.
    ///
    /// - Parameter automated: whether this request came from the transport's
    ///   own machinery rather than from something the user did.
    ///
    /// **The throttle applies to automated requests only, and that is the
    /// reference's own distinction.** `PATH_REQUEST_MI` is documented in
    /// Transport.py:138 as "Minimum interval in seconds for *automated* path
    /// requests", and Python applies it inside the transport's job loops
    /// (:714-716, :890-894). Its public `request_path` — the one an
    /// application calls — has no throttle at all.
    ///
    /// This port throttled every request, so a user tapping to reach a peer
    /// within twenty seconds of any internal retry was silently dropped: no
    /// packet, no error, and a screen that goes on saying it is looking. The
    /// default is therefore explicit, which is what an external caller always
    /// is; the internal callers pass `automated: true`.
    private static let anonymousTransportId: Data = {
        var d = Data(count: 16)
        _ = d.withUnsafeMutableBytes { SecRandomCopyBytes(kSecRandomDefault, 16, $0.baseAddress!) }
        return d
    }()

    public func requestPath(for destinationHash: Data, automated: Bool = false) async {
        // Check throttling
        if automated,
           let lastRequest = pathRequestTimestamps[destinationHash],
           Date().timeIntervalSince(lastRequest) < pathRequestCooldown {
            logger.debug("Automated path request throttled for destination (recent request)")
            return
        }

        // Update timestamp
        pathRequestTimestamps[destinationHash] = Date()

        // Clean up old timestamps (older than 10x cooldown)
        let staleThreshold = Date().addingTimeInterval(-pathRequestCooldown * 10)
        pathRequestTimestamps = pathRequestTimestamps.filter { $0.value > staleThreshold }

        let destHex = destinationHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        logger.info("Requesting path to \(destHex)...")

        // Generate random request tag (16 bytes)
        var requestTag = Data(count: 16)
        _ = requestTag.withUnsafeMutableBytes { SecRandomCopyBytes(kSecRandomDefault, 16, $0.baseAddress!) }

        // Path request data: destination_hash (16) [+ transport_id (16)] + request_tag (16)
        // RNS 1.6.0 always sends the transport id (Transport.request_path), and its parser keeps the
        // id-less form only "after transition". A node that is not a transport has no identity to
        // name, so a per-run random id stands in; it only has to differ from a real next hop.
        var requestData = destinationHash
        requestData.append(transportIdentityHash ?? Self.anonymousTransportId)
        requestData.append(requestTag)

        let unstampedData = requestData
        var stampedExtension = Data()

        // Stamped path request: `| 0xC1 | 0x00 | stamp(14)` over material `destination_hash | tag`,
        // value 15.8 (Transport.stamp_path_request). On failure it goes out unstamped.
        if Stamps.stampPathRequests {
            let material = destinationHash + requestTag
            let deadline = Date().addingTimeInterval(Stamps.pathRequestStampTimeout)
            let found = await Task.detached(priority: .userInitiated) {
                Stamps.generate(workblock: material, cost: Stamps.pathRequestValue,
                                shouldStop: { Date() > deadline })
            }.value
            if let found {
                stampedExtension = Data([ParsedAnnounce.extPayloadMarker, 0x00]) + found.stamp
            }
        }

        // Compute destination hash for "Transport.path.request" (PLAIN destination)
        let pathRequestDestHash = Destination.plainHash(appName: "rnstransport", aspects: ["path", "request"])

        // Build path request packet (DATA packet, BROADCAST transport, HEADER_1)
        let header = PacketHeader(
            headerType: .header1,
            hasContext: false,
            hasIFAC: false,
            transportType: .broadcast,
            destinationType: .plain,
            packetType: .data,
            hopCount: 0
        )

        func pathRequestPacket(_ data: Data) -> Data {
            Packet(header: header, destination: pathRequestDestHash, transportAddress: nil,
                   context: 0x00, data: data).encode()
        }
        let encodedPlain = pathRequestPacket(unstampedData)
        let encodedStamped = stampedExtension.isEmpty ? encodedPlain : pathRequestPacket(unstampedData + stampedExtension)
        var sentCount = 0

        for (id, interface) in interfaces {
            guard interface.state == .connected else { continue }
            // Skip mesh parents: the local network's parent would re-send this
            // to the same children the loop is already visiting, so every peer
            // would be asked twice.
            guard interfaceTransmitsDirectly(id) else { continue }

            do {
                // Stamped everywhere: RNS 1.6.2 enforces PR stamps on every
                // interface (`pr_cost` 15.8 by default) and drops the rest.
                try await interface.send(applyIFAC(raw: encodedStamped, interfaceId: id))
                sentCount += 1
                logger.debug("Path request sent via interface: \(id, privacy: .public)")
            } catch {
                logger.warning("Failed to send path request via \(id, privacy: .public): \(error.localizedDescription, privacy: .public)")
            }
        }

        logger.info("Path request sent for \(destHex) to \(sentCount) interface(s)")
    }

    /// Queue a packet waiting for path discovery.
    ///
    /// Queued packets are automatically sent when a path is learned via announce.
    ///
    /// - Parameters:
    ///   - packet: Packet to queue
    ///   - destinationHash: Destination hash the packet is waiting on
    private func queuePendingPacket(_ packet: Packet, for destinationHash: Data) {
        var queue = pendingPackets[destinationHash] ?? []

        // Limit queue size per destination
        if queue.count >= maxPendingPacketsPerDestination {
            logger.warning("Pending packet queue full for destination, dropping oldest")
            queue.removeFirst()
        }

        queue.append(packet)
        pendingPackets[destinationHash] = queue

        let hexPrefix = destinationHash.prefix(4).map { String(format: "%02x", $0) }.joined()
        logger.debug("Packet queued for \(hexPrefix, privacy: .public)... (queue size: \(queue.count, privacy: .public))")
    }

    /// Process pending packets for a destination that now has a path.
    ///
    /// Called when a path is recorded (announce received).
    ///
    /// - Parameter destinationHash: Destination that now has a path
    private func processPendingPackets(for destinationHash: Data) async {
        guard let packets = pendingPackets.removeValue(forKey: destinationHash) else {
            return
        }

        let hexPrefix = destinationHash.prefix(4).map { String(format: "%02x", $0) }.joined()
        logger.info("Processing \(packets.count, privacy: .public) pending packet(s) for \(hexPrefix, privacy: .public)...")

        // Re-route through send(packet:) rather than sendViaPath directly so
        // HEADER_1 packets get the proper convertToHeader2 treatment when the
        // freshly-learned path has hopCount > 1. Calling sendViaPath on a
        // HEADER_1 packet would transmit the wrong header type to the next
        // transport node.
        for packet in packets {
            do {
                try await send(packet: packet)
                logger.debug("Pending packet sent successfully")
            } catch {
                logger.warning("Failed to send pending packet: \(error.localizedDescription, privacy: .public)")
            }
        }
    }

    /// Number of pending packets (for testing).
    public var pendingPacketCount: Int {
        pendingPackets.values.reduce(0) { $0 + $1.count }
    }

    /// Get pending packets for a destination (for testing).
    ///
    /// - Parameter destinationHash: Destination hash
    /// - Returns: Array of queued packets, or nil if none
    public func getPendingPackets(for destinationHash: Data) -> [Packet]? {
        return pendingPackets[destinationHash]
    }

    /// Test hook: synchronously process queued packets for a destination.
    /// Production code flushes the queue as a side effect of recording a new
    /// path (see `recordPath` call sites) — this entry point lets unit tests
    /// exercise the flush behavior without reconstructing the full announce
    /// pipeline.
    internal func testFlushPendingPackets(for destinationHash: Data) async {
        await processPendingPackets(for: destinationHash)
    }

    // MARK: - Path Request Handler

    /// Register the PLAIN destination for receiving path requests from other nodes.
    ///
    /// Must be called once during transport setup. After registration, incoming
    /// path request packets are automatically routed to `handlePathRequest()`.
    ///
    /// Reference: Python Transport.py:2646 (path_request_handler registration)
    public func registerPathRequestHandler() async {
        let pathReqDest = Destination(
            plainAppName: "rnstransport",
            aspects: ["path", "request"]
        )
        pathRequestDestination = pathReqDest
        registerDestination(pathReqDest)

        // Register callback for incoming path requests. Capture the
        // receiving interface id from the packet at callback time so the
        // async handler doesn't have to read a racy global — `packet`
        // arrives with `receivingInterface` set to the interface id by
        // `deliverToLocalDestination`, which is stable across concurrent
        // arrivals on different interfaces.
        await callbackManager.registerAsync(destinationHash: pathReqDest.hash) { [weak self] data, packet in
            guard let self = self else { return }
            let recvIface = packet.receivingInterface
            Task {
                await self.handlePathRequest(data: data, receivingInterfaceId: recvIface)
            }
        }

        let destHex = pathReqDest.hash.prefix(8).map { String(format: "%02x", $0) }.joined()
        logger.info("Path request handler registered (dest: \(destHex, privacy: .public))")
    }

    /// Handle incoming path request from another node.
    ///
    /// Format: dest_hash(16) [+ transport_id(16)] + tag(16)
    ///
    /// Decision tree (matching Python Transport.py:2698-2820):
    /// 1. Local destination → respond with announce (PATH_RESPONSE)
    /// 2. Known path in path_table → insert cached announce into announce table
    ///    with blockRebroadcasts=true and GRACE delay
    /// 3. Transport enabled → forward request on all other interfaces (discovery)
    ///
    /// Reference: Python Transport.py:2646-2820
    private func handlePathRequest(data: Data, receivingInterfaceId: String? = nil) async {
        guard data.count >= TRUNCATED_HASH_LENGTH else { return }

        let destinationHash = Data(data.prefix(TRUNCATED_HASH_LENGTH))

        // Extract requesting_transport_instance and tag based on data length
        let requestingTransportId: Data?
        let tagBytes: Data?
        if data.count > TRUNCATED_HASH_LENGTH * 2 {
            // Has transport_id: dest_hash(16) + transport_id(16) + tag(16)
            requestingTransportId = Data(data[TRUNCATED_HASH_LENGTH..<(TRUNCATED_HASH_LENGTH * 2)])
            let rawTag = Data(data[(TRUNCATED_HASH_LENGTH * 2)...])
            tagBytes = Data(rawTag.prefix(TRUNCATED_HASH_LENGTH))
        } else if data.count > TRUNCATED_HASH_LENGTH {
            // No transport_id: dest_hash(16) + tag(16)
            requestingTransportId = nil
            let rawTag = Data(data[TRUNCATED_HASH_LENGTH...])
            tagBytes = Data(rawTag.prefix(TRUNCATED_HASH_LENGTH))
        } else {
            requestingTransportId = nil
            tagBytes = nil
        }

        // The asker's stamp, which covers the address and the tag, so it holds
        // when the question is passed on. RNS 1.6.2 drops a question without one.
        let stamp = data.count == TRUNCATED_HASH_LENGTH * 4 ? Data(data.suffix(TRUNCATED_HASH_LENGTH)) : Data()

        // Dedup via unique_tag
        guard let tag = tagBytes else { return }
        let uniqueTag = destinationHash + tag
        if discoveryPrTags.contains(uniqueTag) { return }
        discoveryPrTags.append(uniqueTag)
        if discoveryPrTags.count > maxPrTags {
            discoveryPrTags.removeFirst(discoveryPrTags.count - maxPrTags)
        }

        let destHex = destinationHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        // Use the per-packet receivingInterfaceId captured by the caller
        // (the registerPathRequestHandler closure reads
        // `packet.receivingInterface` at callback time and passes it
        // through). The previous implementation read a `lastReceivedInterfaceId`
        // global, which races whenever any other packet arrives between
        // the path-request landing and the async handler running — and the
        // hub-routing-isolation test catches exactly that race by bouncing
        // keepalive traffic through a witness peer between asker→hub PR
        // delivery and hub→asker response dispatch.
        onDiagnostic?("[PATH_REQ] for \(destHex) from interface \(receivingInterfaceId ?? "unknown")")

        // E12: Track local path requests (no transport_id = local origin)
        if requestingTransportId == nil {
            pendingLocalPathRequests[destinationHash] = receivingInterfaceId ?? ""
        }

        // 0. Held here, answered for by another of the owner's devices. An
        // answer from here would move the route off the one that announces.
        if silentDestinations.contains(destinationHash) {
            onDiagnostic?("[PATH_REQ] \(destHex) is LOCAL but another device answers for it")
            return
        }

        // 1. Check local destinations
        if let localDest = destinations[destinationHash] {
            onDiagnostic?("[PATH_REQ] \(destHex) is LOCAL, responding with announce")
            logger.info("Answering path request for \(destHex, privacy: .public): destination is local")
            respondWithAnnounce(destination: localDest, pathResponse: true, attachedInterfaceId: receivingInterfaceId)
            return
        }
        onDiagnostic?("[PATH_REQ] \(destHex) NOT local (registered: \(destinations.keys.count) dests)")

        // 2. Check path table for known path
        if transportEnabled, let pathEntry = await pathTable.lookup(destinationHash: destinationHash) {
            // Don't answer if next hop is the requestor
            if let reqTxId = requestingTransportId, pathEntry.nextHop == reqTxId {
                logger.debug("Not answering path request for \(destHex, privacy: .public): next hop is requestor")
                return
            }

            logger.info("Answering path request for \(destHex, privacy: .public): path is known")
            respondWithCachedPath(
                destinationHash: destinationHash,
                pathEntry: pathEntry,
                attachedInterfaceId: receivingInterfaceId
            )
            return
        }

        // 3. Forward path request to other interfaces (discovery mode)
        if transportEnabled {
            // E7: Only forward discovery on eligible interface modes
            let receivingMode = receivingInterfaceId.flatMap { getInterfaceMode(for: $0) } ?? .full
            guard TransportConstants.DISCOVER_PATHS_FOR.contains(receivingMode) else {
                logger.debug("Not forwarding path request for \(destHex, privacy: .public): mode \(String(describing: receivingMode)) not eligible")
                return
            }

            if discoveryPathRequests[destinationHash] != nil {
                logger.debug("Already forwarding path request for \(destHex, privacy: .public)")
                return
            }

            logger.info("Forwarding path request for \(destHex, privacy: .public) to other interfaces")
            discoveryPathRequests[destinationHash] = (
                // RNS 1.5.0: `max(PATH_REQUEST_TIMEOUT, medium_path_timeout())`
                // (Transport.py:3557), so a discovery relayed onto a slow
                // radio is not abandoned before the answer can arrive.
                timeout: Date().addingTimeInterval(max(Self.PATH_REQUEST_TIMEOUT, mediumPathTimeout())),
                requestingInterfaceId: receivingInterfaceId
            )

            // Forward on all interfaces except the one we received from —
            // and except the mesh parents, whose children are in this same
            // list and would otherwise each be asked twice.
            //
            // In this app only a program using the shared connection on this
            // device gets here: that connection is `.gateway` and every other
            // is `.full`, which the guard above turns away. See
            // `port-deviations.md`.
            for (id, interface) in interfaces {
                guard id != receivingInterfaceId else { continue }
                guard interface.state == .connected else { continue }
                guard interfaceTransmitsDirectly(id) else { continue }
                await sendPathRequest(for: destinationHash, onInterface: id, tag: tag, stamp: stamp)
            }
        }
    }

    /// Respond to a path request with a fresh announce for a local destination.
    ///
    /// Builds an Announce with `pathResponse: true` (context=0x0B) and sends it
    /// on the specified interface (or all if nil).
    ///
    /// Reference: Python Transport.py:2751-2759
    private func respondWithAnnounce(
        destination: Destination,
        pathResponse: Bool,
        attachedInterfaceId: String?
    ) {
        let announce = Announce(destination: destination, pathResponse: pathResponse)
        guard let packet = try? announce.buildPacket() else {
            logger.warning("Failed to build path response announce")
            return
        }
        let encoded = packet.encode()

        Task { [weak self] in
            guard let self = self else { return }
            // Both of these add the interface's access code. Sending on the
            // interface itself left it off, and the asker dropped the answer.
            if let attachedId = attachedInterfaceId,
               await self.getInterface(id: attachedId) != nil {
                try? await self.sendToInterface(encoded, interfaceId: attachedId)
            } else {
                try? await self.sendRawBytes(encoded)
            }
        }
    }

    /// Respond to a path request with a cached path from the path table.
    ///
    /// Inserts the cached announce into the announce table with
    /// `blockRebroadcasts=true` and `PATH_REQUEST_GRACE` delay, so the
    /// retransmission loop sends it as a PATH_RESPONSE (context=0x0B).
    ///
    /// Reference: Python Transport.py:2786-2820
    private func respondWithCachedPath(
        destinationHash: Data,
        pathEntry: PathEntry,
        attachedInterfaceId: String?
    ) {
        // L3: Don't answer if next hop is on the same roaming-mode interface
        if let attachedId = attachedInterfaceId,
           getInterfaceMode(for: attachedId) == .roaming,
           pathEntry.interfaceId == attachedId {
            return
        }

        guard let cachedData = pathEntry.announceData, !cachedData.isEmpty else {
            let destHex = destinationHash.prefix(8).map { String(format: "%02x", $0) }.joined()
            logger.warning("Cannot respond to path request for \(destHex, privacy: .public): no cached announce data")
            return
        }

        let header = PacketHeader(
            headerType: .header1,
            // On an announcement this says that a ratchet key is inside. The
            // signature doesn't check out for an asker who isn't told.
            hasContext: pathEntry.ratchet != nil,
            hasIFAC: false,
            transportType: .broadcast,
            destinationType: .single,
            packetType: .announce,
            hopCount: pathEntry.hopCount
        )

        let cachedPacket = Packet(
            header: header,
            destination: destinationHash,
            transportAddress: nil,
            context: PacketContext.NONE,
            data: cachedData
        )

        // E6: Capture interface mode before Task (actor-isolated)
        let isRoaming = attachedInterfaceId.flatMap { getInterfaceMode(for: $0) } == .roaming
        let extraDelay = Self.PATH_REQUEST_GRACE + (isRoaming ? TransportConstants.PATH_REQUEST_RG : 0)

        Task { [weak self] in
            guard let self = self else { return }
            // E3: Hold existing announce while path response is sent
            if let heldPacket = await self.announceTable.removeAndReturn(destinationHash) {
                await self.setHeldAnnounce(destinationHash: destinationHash, packet: heldPacket)
            }
            await self.announceTable.insert(
                destinationHash: destinationHash,
                packet: cachedPacket,
                hops: pathEntry.hopCount,
                receivedFrom: destinationHash,
                blockRebroadcasts: true,
                attachedInterfaceId: attachedInterfaceId,
                extraDelay: extraDelay
            )
        }
    }

    /// E3: Store a held announce (called from Task context).
    private func setHeldAnnounce(destinationHash: Data, packet: Packet) {
        heldAnnounces[destinationHash] = packet
    }

    /// Send a path request on a specific interface (for forwarding).
    ///
    /// Reference: Python Transport.py:2541-2588
    private func sendPathRequest(for destinationHash: Data, onInterface interfaceId: String, tag: Data, stamp: Data = Data()) async {
        var requestData = destinationHash
        if transportEnabled, let txHash = transportIdentityHash {
            requestData.append(txHash)
        }
        requestData.append(tag)
        requestData.append(stamp)

        let pathRequestDestHash = Destination.plainHash(appName: "rnstransport", aspects: ["path", "request"])
        let header = PacketHeader(
            headerType: .header1,
            hasContext: false,
            hasIFAC: false,
            transportType: .broadcast,
            destinationType: .plain,
            packetType: .data,
            hopCount: 0
        )
        let packet = Packet(
            header: header,
            destination: pathRequestDestHash,
            transportAddress: nil,
            context: PacketContext.NONE,
            data: requestData
        )
        let encoded = packet.encode()

        guard let interface = interfaces[interfaceId] else { return }
        do {
            try await interface.send(applyIFAC(raw: encoded, interfaceId: interfaceId))
        } catch {
            logger.warning("Failed to forward path request via \(interfaceId, privacy: .public)")
        }
    }

    /// Request a path and wait until it's found or timeout.
    ///
    /// Matching Python Transport.await_path():
    /// 1. If path already known, return true
    /// 2. Send path request
    /// 3. Poll pathTable every 50ms until found or timeout
    ///
    /// - Parameters:
    ///   - destinationHash: 16-byte destination hash
    ///   - timeout: Max wait time (default 15s)
    /// - Returns: true if path was found
    public func awaitPath(for destinationHash: Data, timeout: TimeInterval = 15.0) async -> Bool {
        if await pathTable.hasPath(for: destinationHash) { return true }

        await requestPath(for: destinationHash)

        let deadline = Date().addingTimeInterval(timeout)
        while Date() < deadline {
            if await pathTable.hasPath(for: destinationHash) { return true }
            // A cancelled task makes `Task.sleep` throw at once, which turned
            // this into a 15 s spin: leave as soon as the caller is cancelled.
            if Task.isCancelled { return false }
            try? await Task.sleep(for: .milliseconds(50))
        }

        return await pathTable.hasPath(for: destinationHash)
    }
}

// MARK: - Internal Handlers

extension ReticulumTransport {
    /// Internal handler for state changes (actor-isolated).
    func handleInterfaceStateChange(id: String, state: InterfaceState) {
        logger.info("Interface \(id, privacy: .public) state: \(String(describing: state), privacy: .public)")
        onDiagnostic?("[IFACE] \(id) → \(state)")

        // When any interface transitions to connected, fire onInterfaceConnected
        // so the app layer can send announces over the newly-available link.
        // AutoInterface/BLE peers fire `onInterfacePeerSpawned` separately via
        // their onPeerAdded hooks; both fire here too once the peer's child
        // transport reaches .connected. App-side gating decides which trigger
        // is meaningful.
        if case .connected = state {
            // Started first, though both run as tasks and neither awaits the
            // other. A packet that slips out on an old link in between is
            // dropped at the hub, which is what would have happened anyway.
            // An I2P stream is the same case: the far end spawns one
            // interface per stream, so a new stream orphans the old links.
            if interfaces[id] is TCPInterface || interfaces[id] is I2PInterface {
                closeLinks(pinnedTo: id)
            }
            Task {
                await self.onInterfaceConnected?(id)
            }
        }
    }

    /// Close every link that rides a TCP interface which has just connected.
    ///
    /// A `.connected` from a `TCPInterface` is always a new socket —
    /// `transitionState` notifies only on change, and each reconnect builds a
    /// fresh connection — and nothing established over the old socket can
    /// survive it. The far end is a `TCPServerInterface`, which spawns one
    /// interface per client connection, and Python's transport forwards a link's
    /// packets only between the two exact interfaces it recorded when the link
    /// came up (`Transport.py:2143-2149`). A new connection is a new spawned
    /// interface, so every packet on an old link is dropped at the hub, in both
    /// directions, for good.
    ///
    /// Left alone, such a link still reads `.active` here until it goes stale —
    /// twice the keepalive, up to twelve minutes — and LXMF reuses any `.active`
    /// link it holds. Every message and photo in that window went into a link
    /// that could not carry it: a build 24 tester reported "links don't appear
    /// to stay up" and a medium photo that would not send over the Internet, and
    /// iOS reconnects this socket on every return from the background.
    ///
    /// A link still waiting for its proof goes too. The request went into the
    /// old socket, or its proof would come back to it, so no answer is coming.
    /// It has no attached interface yet, only the one its request left on.
    /// Skipping it left a mail check sitting out its whole 30 s timeout when
    /// iOS replaced the socket just after Hail was opened (22 Dec 2026).
    ///
    /// TCP only. An RNode is a modem: the LoRa peer's link is bound to its own
    /// radio interface, not to our Bluetooth or Wi-Fi hop to the radio, so a
    /// reconnect there leaves the link perfectly alive.
    private func closeLinks(pinnedTo interfaceId: String) {
        let candidates = Array(activeLinks.values) + Array(pendingLinks.values)
        guard !candidates.isEmpty else { return }
        Task {
            var closed = 0
            for link in candidates {
                var pinned = await link.attachedInterfaceId
                if pinned == nil { pinned = await link.requestInterfaceId }
                guard pinned == interfaceId else { continue }
                await link.close(reason: .transportError)
                closed += 1
            }
            if closed > 0 {
                onDiagnostic?("[LINK] closed \(closed) link(s) on \(interfaceId) — its connection was replaced")
            }
        }
    }

    /// Internal handler for received data (actor-isolated).
    public func handleReceivedData(data: Data, from interfaceId: String, signal: PacketRadioStats? = nil) {
        let hexDump = data.prefix(30).logHex
        logger.debug("Packet received: \(data.count) bytes from interface \(interfaceId), raw: \(hexDump)...")

        // E8: IFAC validation — must happen before packet parsing
        guard let validatedData = validateIFAC(raw: data, interfaceId: interfaceId) else {
            logger.warning("IFAC validation failed, dropping packet from \(interfaceId)")
            return
        }

        // Parse the data into a packet
        do {
            let packet = try Packet(from: validatedData)
            let destHex = packet.destination.prefix(8).logHex
            logger.debug("Parsed: type=\(String(describing: packet.header.packetType)), destType=\(String(describing: packet.header.destinationType)), dest=\(destHex), context=\(packet.context), dataLen=\(packet.data.count)")

            Task {
                await self.receive(packet: packet, from: interfaceId, signal: signal)
            }
        } catch {
            logger.error("Failed to parse packet from interface \(interfaceId): \(error.localizedDescription)")
        }
    }

    /// Internal handler for interface errors (actor-isolated).
    func handleInterfaceError(id: String, error: Error) {
        logger.warning("Interface \(id, privacy: .public) error: \(error.localizedDescription, privacy: .public)")
        // Interface handles reconnection internally
    }
}

// MARK: - Delegate Wrapper

/// Wrapper class that bridges InterfaceDelegate protocol to ReticulumTransport actor.
///
/// Since actors cannot directly conform to @MainActor protocols, this wrapper
/// receives delegate callbacks and forwards them to the actor asynchronously.
///
/// Packets go through one ordered stream with one consumer, not a Task each.
/// Unstructured Tasks started outside the actor reach it in no particular
/// order, so a burst could arrive shuffled. The radio figures are read here,
/// synchronously, while the interface is still on the frame it is delivering —
/// the equivalent of Python's `Transport.inbound` reading `r_stat_rssi` on the
/// interface's own thread. Read any later and they may be the next packet's.
public final class TransportDelegateWrapper: InterfaceDelegate, @unchecked Sendable {
    private weak var transport: ReticulumTransport?
    /// The interface this wrapper is the delegate of, for its radio figures.
    /// Nil for the mesh parents, which are not radios.
    private weak var source: (any NetworkInterface)?
    private let inbound: AsyncStream<(id: String, data: Data, signal: ReticulumTransport.PacketRadioStats?)>.Continuation

    public init(transport: ReticulumTransport, interface: (any NetworkInterface)? = nil) {
        self.transport = transport
        self.source = interface
        let (stream, continuation) = AsyncStream<(id: String, data: Data, signal: ReticulumTransport.PacketRadioStats?)>.makeStream()
        self.inbound = continuation
        // handleReceivedData does not suspend, so awaiting it serialises only
        // the hop onto the actor, never the packet's processing.
        Task { [weak transport] in
            for await packet in stream {
                await transport?.handleReceivedData(data: packet.data, from: packet.id, signal: packet.signal)
            }
        }
    }

    // An AsyncStream does not end when its continuation is released.
    deinit { inbound.finish() }

    public func interface(id: String, didChangeState state: InterfaceState) {
        guard let transport = transport else { return }
        Task {
            await transport.handleInterfaceStateChange(id: id, state: state)
        }
    }

    public func interface(id: String, didReceivePacket data: Data) {
        guard transport != nil else { return }
        var signal: ReticulumTransport.PacketRadioStats?
        if let source {
            let read = ReticulumTransport.PacketRadioStats(rssi: source.radioRssi, snr: source.radioSnr, quality: source.radioQuality)
            if !read.isEmpty { signal = read }
        }
        inbound.yield((id: id, data: data, signal: signal))
    }

    public func interface(id: String, didFailWithError error: Error) {
        guard let transport = transport else { return }
        Task {
            await transport.handleInterfaceError(id: id, error: error)
        }
    }
}
