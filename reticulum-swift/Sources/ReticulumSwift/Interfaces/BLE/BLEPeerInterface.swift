// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  BLEPeerInterface.swift
//  ReticulumSwift
//
//  Per-peer BLE mesh sub-interface registered with Transport.
//  Port of BLEPeerInterface.kt from reticulum-kt.
//
//  Each connected BLE mesh peer gets its own BLEPeerInterface actor
//  so Transport can route packets to specific peers via their interface ID.
//

import Foundation
import OSLog

// MARK: - BLE Peer Interface

/// A sub-interface representing a single connected BLE mesh peer.
///
/// BLEInterface spawns one of these for each peer that completes the
/// handshake. Each peer interface is registered with ReticulumTransport
/// independently, allowing the transport layer to route packets to
/// specific peers.
///
/// Handles fragmentation, reassembly, keepalive, and RSSI polling.
public actor BLEPeerInterface: @preconcurrency NetworkInterface {

    // MARK: - NetworkInterface Properties

    public let id: String
    public let config: InterfaceConfig
    public private(set) var state: InterfaceState = .connected

    // MARK: - Peer Properties

    /// Remote peer's identity hash (16 bytes hex string)
    public let peerIdentityHex: String

    /// Whether this is an outgoing (central) connection
    public private(set) var isOutgoing: Bool

    /// Latest RSSI reading
    /// Last measured signal strength, or nil when none has been measured.
    ///
    /// Optional rather than 0: the driver cannot read RSSI synchronously, so a
    /// peer that has never reported one has no reading — which is a different
    /// fact from a reading of zero, and the one the diagnostics should show.
    public private(set) var rssi: Int? = nil

    /// When `rssi` was measured. A failed poll leaves the old value standing,
    /// so its age is the only sign that it has stopped being current.
    public private(set) var rssiAt: Date? = nil

    /// Last time we received any data (fragment or keepalive)
    public private(set) var lastActivity: Date = Date()

    /// When this peer connection was established
    public private(set) var connectedAt: Date = Date()

    /// Total bytes sent to this peer
    public private(set) var bytesSent: Int = 0

    /// Total bytes received from this peer
    public private(set) var bytesReceived: Int = 0

    /// Total packets sent to this peer
    public private(set) var packetsSent: Int = 0

    /// Total packets received from this peer
    public private(set) var packetsReceived: Int = 0

    /// The parent interface's total, in whole Reticulum packets. Unlike the
    /// counters above it is not reset when this peer's connection is swapped.
    private let traffic: InterfaceByteCounter?

    /// Hardware MTU — matches Python RNodeInterface.HW_MTU for BLE radio
    public var hwMtu: Int { 508 }

    /// Current MTU for this connection
    public var mtu: Int {
        connection.mtu
    }

    // MARK: - Internal

    private var connection: any BLEPeerConnection
    private var fragmenter: BLEFragmenter
    private let reassembler: BLEReassembler

    private var receiveTask: Task<Void, Never>?

    /// A second, receive-only link from the same peer (see `attachReceiveLeg`).
    private var receiveLeg: (any BLEPeerConnection)?
    private var receiveLegTask: Task<Void, Never>?
    private let receiveLegReassembler: BLEReassembler

    /// Set while the receive-only leg claims to be this same peer and may take
    /// over as the link we send on (see `LinkContention`).
    private var contention: LinkContention?
    private let contentionTiming: LinkContention.Timing
    private var contentionTask: Task<Void, Never>?
    private var mirror: AsyncStream<Data>.Continuation?
    private var mirrorTask: Task<Void, Never>?
    private var lastSoleKeepalive: Date?
    /// Our own identity, to answer a peer that names itself again.
    private let localIdentity: Data?
    private var lastIdentityAnswer: Date?
    private var keepaliveTask: Task<Void, Never>?
    private var rssiTask: Task<Void, Never>?

    private var delegateRef: WeakBLEPeerDelegate?
    private var onDetach: ((String) -> Void)?
    private var onNamedAgain: (@Sendable () -> Void)?

    private let logger = Logger(subsystem: "net.reticulum", category: "BLEPeerInterface")

    // MARK: - Init

    /// Create a new BLE peer interface.
    ///
    /// - Parameters:
    ///   - parentId: Parent BLEInterface's ID
    ///   - peerIdentityHex: Remote peer's identity hash as hex string
    ///   - connection: Established BLE connection to this peer
    ///   - isOutgoing: True if we initiated the connection (central role)
    public init(
        parentId: String,
        peerIdentityHex: String,
        connection: any BLEPeerConnection,
        isOutgoing: Bool,
        traffic: InterfaceByteCounter? = nil
    ) {
        self.init(parentId: parentId, peerIdentityHex: peerIdentityHex, connection: connection,
                  isOutgoing: isOutgoing, traffic: traffic, contentionTiming: .init())
    }

    init(
        parentId: String,
        peerIdentityHex: String,
        connection: any BLEPeerConnection,
        isOutgoing: Bool,
        traffic: InterfaceByteCounter? = nil,
        contentionTiming: LinkContention.Timing,
        reassemblyTimeout: TimeInterval = BLEMeshConstants.reassemblyTimeout,
        localIdentity: Data? = nil
    ) {
        self.localIdentity = localIdentity
        self.contentionTiming = contentionTiming
        self.traffic = traffic
        self.id = "ble-\(parentId)-\(peerIdentityHex.prefix(8))"
        self.peerIdentityHex = peerIdentityHex
        self.connection = connection
        self.isOutgoing = isOutgoing
        self.fragmenter = BLEFragmenter(mtu: connection.mtu)
        self.reassembler = BLEReassembler(timeout: reassemblyTimeout)
        self.receiveLegReassembler = BLEReassembler(timeout: reassemblyTimeout)
        self.config = InterfaceConfig(
            id: "ble-\(parentId)-\(peerIdentityHex.prefix(8))",
            name: "BLEPeer[\(peerIdentityHex.prefix(8))]",
            type: .ble,
            enabled: true,
            mode: .full,
            host: peerIdentityHex,
            port: 0
        )
    }

    // MARK: - NetworkInterface Protocol

    public func connect() async throws {
        // Already connected at creation
    }

    public func disconnect() async {
        detach()
    }

    public func send(_ data: Data) async throws {
        guard state == .connected else {
            throw InterfaceError.notConnected
        }

        // Queued first, so a dead primary can't hold up the link replacing it.
        if let contention, contention.isMirroring(now: Date()) { mirror?.yield(data) }

        let fragments = fragmenter.fragment(data)
        for fragment in fragments {
            try await connection.sendFragment(fragment)
        }
        bytesSent += data.count
        packetsSent += 1
        traffic?.addSent(data.count)
    }

    public func setDelegate(_ delegate: InterfaceDelegate) async {
        self.delegateRef = WeakBLEPeerDelegate(delegate)
    }

    // MARK: - Lifecycle

    /// Set the detach callback (called when this peer should be removed).
    public func setOnDetach(_ callback: @escaping @Sendable (String) -> Void) {
        self.onDetach = callback
    }

    /// Called when the peer names itself on a link we already know.
    func setOnNamedAgain(_ callback: @escaping @Sendable () -> Void) {
        self.onNamedAgain = callback
    }

    /// Start background loops: receive, keepalive, RSSI polling.
    public func startReceiving() {
        if receiveTask == nil {
            receiveTask = makeReader(for: connection)
        }

        keepaliveTask = Task { [weak self] in
            var firstFailure = true
            while !Task.isCancelled {
                do {
                    try await Task.sleep(for: .seconds(BLEMeshConstants.keepaliveInterval))
                } catch { break }

                guard let self = self else { break }
                do {
                    try await self.sendKeepalive()
                    firstFailure = true // Reset grace on success
                } catch {
                    if firstFailure {
                        // Grace period: one failure is OK
                        firstFailure = false
                        await self.logDebug("Keepalive failed (grace period)")
                    } else {
                        await self.logDebug("Keepalive failed twice — detaching")
                        await self.primaryFailed()
                        break
                    }
                }
            }
        }

        // Only poll RSSI on outgoing connections
        if isOutgoing {
            rssiTask = Task { [weak self] in
                while !Task.isCancelled {
                    do {
                        try await Task.sleep(for: .seconds(BLEMeshConstants.rssiPollInterval))
                    } catch { break }

                    guard let self = self else { break }
                    await self.pollRssi()
                }
            }
        }
    }

    /// Whether this peer's connection appears stale (no activity for staleConnectionThreshold).
    /// Used by BLEInterface to allow MAC-rotated peers to replace stale connections
    /// without waiting for the disconnect event.
    public var isStale: Bool {
        Date().timeIntervalSince(lastActivity) > BLEMeshConstants.staleConnectionThreshold
    }

    /// Update the underlying connection (e.g., after MAC rotation hot-swap).
    /// Resets stats and restarts background loops on the new connection.
    public func updateConnection(_ newConnection: any BLEPeerConnection, isOutgoing newIsOutgoing: Bool) {
        replaceConnection(newConnection, isOutgoing: newIsOutgoing, keepOldAsReceiveLeg: false)
    }

    /// Dual-dedup switch: send on `newConnection` from now on, and keep the old
    /// primary (the remote's central link, which we can't drop) as a
    /// receive-only leg. Returns the old link's address.
    @discardableResult
    public func detachConnectionForReceiveLeg(replacingWith newConnection: any BLEPeerConnection, isOutgoing newIsOutgoing: Bool) -> String {
        let oldAddress = connection.address
        replaceConnection(newConnection, isOutgoing: newIsOutgoing, keepOldAsReceiveLeg: true)
        return oldAddress
    }

    /// Write our identity again on our outgoing link.
    ///
    /// When the remote app restarts, our central link to it survives in
    /// CoreBluetooth but its new process has no record of it, so everything we
    /// send there is fed to a handshake that waits for an identity and never
    /// gets one. Re-sending the identity lets the remote register the link.
    /// The remote's receive path ignores 16-byte fragments, so this is harmless
    /// on a link it already knows.
    public func reassertIdentity(_ identity: Data) async {
        guard isOutgoing, state == .connected else { return }
        do {
            try await connection.writeIdentity(identity)
        } catch {
            logger.debug("Identity re-assert to \(self.peerIdentityHex.prefix(8), privacy: .public) failed: \(error.localizedDescription, privacy: .public)")
        }
    }

    /// The peer named itself again on a link we already know, which it does when
    /// its app restarted and connected over the same Bluetooth link. The new
    /// process has no record of our outgoing link and ignores what we send there,
    /// so name ourselves on it again. At most once per `identityAnswerInterval`,
    /// because the peer may answer the same way.
    private func answerRepeatedIdentity(_ identity: Data) {
        guard identity.map({ String(format: "%02x", $0) }).joined() == peerIdentityHex.lowercased() else { return }
        onNamedAgain?()
        guard isOutgoing, let localIdentity else { return }
        let now = Date()
        if let last = lastIdentityAnswer, now.timeIntervalSince(last) < BLEMeshConstants.identityAnswerInterval { return }
        lastIdentityAnswer = now
        BLEMeshDiagnostics.emit("\(peerIdentityHex.prefix(8)) named itself again; re-asserting identity on our outgoing link")
        Task { await reassertIdentity(localIdentity) }
    }

    /// Address of the link this peer sends on.
    public var primaryAddress: String { connection.address }

    /// The receive-only leg's link was lost; forget it without touching the peer.
    public func receiveLegLost(address: String) {
        guard let leg = receiveLeg, leg.address == address else { return }
        endContention()
        receiveLegTask?.cancel()
        receiveLegTask = nil
        receiveLeg = nil
        receiveLegReassembler.reset()
    }

    // MARK: - Contested identity

    /// Listen on `link`, which claims to be this peer, and send on both links
    /// until it is clear which one the peer uses (#291).
    func beginContention(with link: any BLEPeerConnection, isOutgoing linkIsOutgoing: Bool) {
        attachReceiveLeg(link)
        let now = Date()
        let oppositeDirections = linkIsOutgoing != isOutgoing
        let soleKeepalive = oppositeDirections && lastSoleKeepalive.map {
            now.timeIntervalSince($0) > contentionTiming.soleKeepaliveCooldown
        } ?? true
        if soleKeepalive { lastSoleKeepalive = now }
        contention = LinkContention(
            timing: contentionTiming,
            evidence: oppositeDirections ? .keepaliveOnly : .anyTraffic,
            contenderIsOutgoing: linkIsOutgoing,
            keepOldAsReceiveLeg: oppositeDirections && !isOutgoing,
            prefersContenderKeepalive: soleKeepalive,
            now: now
        )

        // Bounded, and on its own task, so a contender that stops reading can't
        // slow the working link or grow memory.
        let (packets, continuation) = AsyncStream.makeStream(of: Data.self, bufferingPolicy: .bufferingNewest(32))
        mirror = continuation
        let linkFragmenter = BLEFragmenter(mtu: link.mtu)
        mirrorTask = Task {
            for await packet in packets {
                for fragment in linkFragmenter.fragment(packet) {
                    if Task.isCancelled { return }
                    do { try await link.sendFragment(fragment) } catch { break }
                }
            }
        }
        let interval = contentionTiming.checkInterval
        contentionTask = Task { [weak self] in
            while !Task.isCancelled {
                do { try await Task.sleep(for: .seconds(interval)) } catch { break }
                guard let self else { break }
                await self.checkContention()
            }
        }
    }

    /// Whether another link is claiming this peer's identity right now.
    var isContested: Bool { contention != nil }

    /// The link at `address` is gone. If it was the one we send on and another
    /// link claims this peer, move to that one and return true.
    func takeOverIfPrimaryLost(address: String) -> Bool {
        guard connection.address == address else { return false }
        return promoteContender(primaryLost: true)
    }

    private func checkContention() {
        guard let contention, contention.contenderShouldTakeOver(now: Date()) else { return }
        promoteContender(primaryLost: false)
    }

    @discardableResult
    private func promoteContender(primaryLost: Bool) -> Bool {
        guard state == .connected, let contention, let leg = receiveLeg else { return false }
        BLEMeshDiagnostics.emit("\(peerIdentityHex.prefix(8)): \(connection.address.prefix(8)) \(primaryLost ? "dropped" : "went quiet"), now sending on \(leg.address.prefix(8))")
        endContention()
        replaceConnection(leg, isOutgoing: contention.contenderIsOutgoing,
                          keepOldAsReceiveLeg: contention.keepOldAsReceiveLeg && !primaryLost)
        return true
    }

    private func endContention() {
        contention = nil
        contentionTask?.cancel()
        contentionTask = nil
        mirror?.finish()
        mirror = nil
        mirrorTask?.cancel()
        mirrorTask = nil
    }

    private func primaryFailed() {
        if !promoteContender(primaryLost: true) { detach() }
    }

    /// Drop half-received packets whose remaining fragments never came (#292).
    /// Returns how many were dropped.
    @discardableResult
    func dropStaleFragments() -> Int {
        reassembler.cleanupStale() + receiveLegReassembler.cleanupStale()
    }

    private func replaceConnection(_ newConnection: any BLEPeerConnection, isOutgoing newIsOutgoing: Bool, keepOldAsReceiveLeg: Bool) {
        // Cancel existing loops. The old link's reader survives only if the
        // link stays on as a receive-only leg.
        keepaliveTask?.cancel()
        rssiTask?.cancel()
        let oldConnection = connection
        let oldReader = receiveTask
        receiveTask = nil
        if !keepOldAsReceiveLeg {
            oldReader?.cancel()
            connection.close()
        }
        if let leg = receiveLeg, leg === newConnection {
            // The duplicate link we were only listening on is becoming the
            // primary; its reader carries on and now routes to the primary.
            receiveTask = receiveLegTask
            receiveLegTask = nil
            receiveLeg = nil
        }
        connection = newConnection
        self.isOutgoing = newIsOutgoing
        fragmenter = BLEFragmenter(mtu: newConnection.mtu)
        reassembler.reset()
        lastActivity = Date()
        connectedAt = Date()
        bytesSent = 0
        bytesReceived = 0
        packetsSent = 0
        packetsReceived = 0
        state = .connected

        // Restart loops
        startReceiving()

        if keepOldAsReceiveLeg {
            attachReceiveLeg(oldConnection, existingReader: oldReader)
        }
    }

    /// Keep listening on a duplicate link from this peer without sending on it.
    ///
    /// When both devices connect as central at the same time, each side has two
    /// links to the other. Dual-dedup picks one to send on. If the remote picked
    /// the other one (an older build, or a different app's rule), everything it
    /// sends arrives on the link we didn't keep. A peripheral-side `close()` on
    /// iOS can't drop the remote's central connection, so that link stays up on
    /// the remote either way; draining it keeps the peer audible instead of deaf.
    /// The leg has its own reassembler so its fragments never interleave with the
    /// primary link's. It ends quietly when its stream ends and never detaches
    /// the peer.
    public func attachReceiveLeg(_ leg: any BLEPeerConnection) {
        attachReceiveLeg(leg, existingReader: nil)
    }

    private func attachReceiveLeg(_ leg: any BLEPeerConnection, existingReader: Task<Void, Never>?) {
        dropReceiveLeg()
        receiveLeg = leg
        receiveLegReassembler.reset()
        receiveLegTask = existingReader ?? makeReader(for: leg)
        logger.info("BLEPeerInterface[\(self.peerIdentityHex.prefix(8), privacy: .public)] listening on duplicate link \(leg.address.prefix(8), privacy: .public)")
    }

    /// Whether a duplicate receive-only link is attached (for tests and diagnostics).
    public var hasReceiveLeg: Bool { receiveLeg != nil }

    /// One reader per link, for the link's whole life. Cancelling a task that is
    /// iterating an AsyncStream finishes the stream, so a link that moves between
    /// primary and receive-only keeps its reader; each fragment is routed by
    /// which role its link holds right now.
    private func makeReader(for link: any BLEPeerConnection) -> Task<Void, Never> {
        let stream = link.receivedFragments
        return Task { [weak self] in
            for await fragment in stream {
                guard !Task.isCancelled else { break }
                guard let self = self else { break }
                await self.route(fragment, from: link)
            }
            if !Task.isCancelled {
                await self?.linkEnded(link)
            }
        }
    }

    private func route(_ fragment: Data, from link: any BLEPeerConnection) {
        if link === connection {
            handleFragment(fragment)
        } else if let leg = receiveLeg, leg === link {
            handleFragment(fragment, fromReceiveLeg: true)
        }
    }

    private func linkEnded(_ link: any BLEPeerConnection) {
        if link === connection {
            primaryFailed()  // primary link lost
        } else {
            receiveLegEnded(link)
        }
    }

    private func receiveLegEnded(_ leg: any BLEPeerConnection) {
        guard let current = receiveLeg, current === leg else { return }
        endContention()
        receiveLegTask = nil
        receiveLeg = nil
        receiveLegReassembler.reset()
    }

    private func dropReceiveLeg() {
        endContention()
        receiveLegTask?.cancel()
        receiveLegTask = nil
        receiveLeg?.close()
        receiveLeg = nil
    }

    /// Tear down this peer interface.
    public func detach() {
        guard state == .connected else { return }
        state = .disconnected
        dropReceiveLeg()

        receiveTask?.cancel()
        keepaliveTask?.cancel()
        rssiTask?.cancel()
        receiveTask = nil
        keepaliveTask = nil
        rssiTask = nil

        connection.close()

        delegateRef?.delegate?.interface(id: id, didChangeState: .disconnected)
        onDetach?(peerIdentityHex)

        logger.info("BLEPeerInterface[\(self.peerIdentityHex.prefix(8), privacy: .public)] detached")
    }

    // MARK: - Fragment Handling

    private func handleFragment(_ fragment: Data, fromReceiveLeg: Bool = false) {
        lastActivity = Date()
        bytesReceived += fragment.count

        let isKeepalive = fragment.count == 1 && fragment[fragment.startIndex] == BLEMeshConstants.keepaliveByte
        if fromReceiveLeg {
            contention?.heardContender(now: lastActivity)
        } else {
            contention?.heardPrimary(isKeepalive: isKeepalive, now: lastActivity)
        }

        // Filter keepalives (single 0x00 byte)
        if isKeepalive { return }

        // Filter handshake data (exactly 16 bytes = identity)
        if fragment.count == 16, !BLEFragmenter.isLastPiece(fragment) {
            answerRepeatedIdentity(fragment)
            return
        }

        do {
            let assembler = fromReceiveLeg ? receiveLegReassembler : reassembler
            if let packet = try assembler.receiveFragment(fragment, senderId: peerIdentityHex) {
                packetsReceived += 1
                traffic?.addReceived(packet.count)
                delegateRef?.delegate?.interface(id: id, didReceivePacket: packet)
            }
        } catch {
            logger.warning("Reassembly error from \(self.peerIdentityHex.prefix(8), privacy: .public): \(error.localizedDescription, privacy: .public)")
        }
    }

    private func sendKeepalive() async throws {
        let data = Data([BLEMeshConstants.keepaliveByte])
        if let contention, let leg = receiveLeg {
            try? await leg.sendFragment(data)
            if contention.keepaliveSkipsPrimary(now: Date()) { return }
        }
        try await connection.sendFragment(data)
    }

    private func pollRssi() {
        Task {
            do {
                // Only overwrite with something measured. A nil answer means
                // the driver had no reading, which must leave the last real one
                // (or no reading at all) rather than replacing it with a zero.
                if let newRssi = try await connection.readRemoteRssi() {
                    self.rssi = newRssi
                    self.rssiAt = Date()
                }
            } catch {
                // RSSI poll failure is not critical
            }
        }
    }

    private func logDebug(_ message: String) {
        logger.debug("\(message, privacy: .public)")
    }

    // MARK: - Testing

    /// Set lastActivity to an arbitrary date (for staleness testing).
    internal func setLastActivityForTesting(_ date: Date) {
        lastActivity = date
    }
}

// MARK: - Weak Delegate

private final class WeakBLEPeerDelegate: @unchecked Sendable {
    weak var delegate: InterfaceDelegate?

    init(_ delegate: InterfaceDelegate) {
        self.delegate = delegate
    }
}

// MARK: - CustomStringConvertible

extension BLEPeerInterface: CustomStringConvertible {
    nonisolated public var description: String {
        "BLEPeerInterface<\(id)>"
    }
}
