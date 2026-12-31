// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  BLEInterface.swift
//  ReticulumSwift
//
//  Parent/server-style BLE mesh interface.
//  Port of BLEInterface.kt from reticulum-kt.
//
//  Follows the AutoInterface pattern: parent orchestrates discovery
//  and spawns child per-peer actors that register independently
//  with Transport.
//

import Foundation
import OSLog

// BLE diagnostic log — uses os_log Logger for unredacted syslog output
private let bleDiagLogger = Logger(subsystem: "net.reticulum", category: "BLEDiag")
private func bleDiag(_ message: String) {
    bleDiagLogger.notice("[BLE_IF] \(message, privacy: .public)")
}

/// Where link-decision events go besides os_log. The host points this at its
/// on-device diagnostic log, so a field run can show which link each side kept
/// without a Mac on a cable. Kept to rare events (dual-dedup, receive legs,
/// identity re-asserts, failed handshakes); per-fragment chatter stays in os_log.
public enum BLEMeshDiagnostics {
    private static let lock = NSLock()
    nonisolated(unsafe) private static var _sink: (@Sendable (String) -> Void)?

    public static func setSink(_ sink: (@Sendable (String) -> Void)?) {
        lock.lock(); _sink = sink; lock.unlock()
    }

    static func emit(_ message: String) {
        lock.lock(); let sink = _sink; lock.unlock()
        sink?("[BLE_MESH] \(message)")
    }
}

/// A link decision: os_log plus the host's diagnostic log.
private func bleEvent(_ message: String) {
    bleDiag(message)
    BLEMeshDiagnostics.emit(message)
}

// MARK: - BLE Interface

/// BLE mesh parent interface that orchestrates peer discovery and lifecycle.
///
/// BLEInterface does not directly send or receive data packets. Instead,
/// it advertises, scans, performs handshakes, and spawns `BLEPeerInterface`
/// sub-interfaces for each connected peer. These sub-interfaces are registered
/// with Transport for packet routing.
///
/// Usage:
/// ```swift
/// let driver = CoreBluetoothBLEDriver(identityHash: myIdentity)
/// let config = InterfaceConfig(
///     id: "ble0", name: "BLE Mesh", type: .ble,
///     enabled: true, mode: .full, host: "", port: 0
/// )
/// let ble = BLEInterface(config: config, driver: driver, transportIdentity: myIdentity)
/// await transport.addBLEInterface(ble)
/// ```
public actor BLEInterface: @preconcurrency NetworkInterface {

    // MARK: - NetworkInterface Protocol

    public let id: String
    public let config: InterfaceConfig
    public private(set) var state: InterfaceState = .disconnected

    /// Whole Reticulum packets carried since the interface came up, across
    /// every peer, including ones that have since left. Shared with each
    /// `BLEPeerInterface`; fragments, keepalives and the handshake are not
    /// counted.
    public nonisolated let traffic = InterfaceByteCounter()

    /// Whether `connect()` has brought the driver up and `disconnect()` has not
    /// taken it down again. Distinct from `state`, which additionally reflects
    /// whether any peer is currently reachable.
    private var running: Bool = false

    // MARK: - Configuration

    private let driver: any BLEDriver
    private let transportIdentity: Data  // 16-byte identity hash

    // MARK: - Peer State

    /// Connected peers keyed by identity hex string
    private var peers: [String: BLEPeerInterface] = [:]

    /// Address → identity hex mapping for reverse lookups
    private var addressToIdentity: [String: String] = [:]

    /// Blacklisted addresses with expiry time
    private var blacklist: [String: Date] = [:]

    /// Backoff multipliers for addresses
    private var backoffMultipliers: [String: Int] = [:]

    private let handshakeTimeout: TimeInterval
    private let contentionTiming: LinkContention.Timing

    // MARK: - Background Tasks

    private var discoveryTask: Task<Void, Never>?
    private var incomingTask: Task<Void, Never>?
    private var disconnectionTask: Task<Void, Never>?
    private var cleanupTask: Task<Void, Never>?
    private var zombieTask: Task<Void, Never>?

    // MARK: - Callbacks

    /// Called when a new peer interface is ready for Transport registration.
    private var onPeerAdded: ((BLEPeerInterface) -> Void)?

    /// Called with peer identity hex when a peer is removed.
    private var onPeerRemoved: ((String) -> Void)?

    /// Called with a peer interface's ID when a peer we already hold names
    /// itself again, as it does when its app restarted.
    private var onPeerReturned: (@Sendable (String) -> Void)?

    // MARK: - Delegate

    private var delegateRef: WeakBLEDelegate?

    private let logger = Logger(subsystem: "net.reticulum", category: "BLEInterface")

    // MARK: - Init

    /// Create a new BLE mesh interface.
    ///
    /// - Parameters:
    ///   - config: Interface configuration (type should be .ble)
    ///   - driver: BLE driver for CoreBluetooth operations
    ///   - transportIdentity: Our 16-byte transport identity hash
    public init(
        config: InterfaceConfig,
        driver: any BLEDriver,
        transportIdentity: Data
    ) {
        self.init(config: config, driver: driver, transportIdentity: transportIdentity,
                  handshakeTimeout: BLEMeshConstants.handshakeTimeout, contentionTiming: .init())
    }

    init(
        config: InterfaceConfig,
        driver: any BLEDriver,
        transportIdentity: Data,
        handshakeTimeout: TimeInterval,
        contentionTiming: LinkContention.Timing
    ) {
        self.handshakeTimeout = handshakeTimeout
        self.contentionTiming = contentionTiming
        precondition(transportIdentity.count == 16, "Transport identity must be 16 bytes")
        self.id = config.id
        self.config = config
        self.driver = driver
        self.transportIdentity = transportIdentity
    }

    // MARK: - Delegate Setup

    public func setDelegate(_ delegate: InterfaceDelegate) async {
        self.delegateRef = WeakBLEDelegate(delegate)
    }

    /// Set peer lifecycle callbacks for Transport integration.
    public func setPeerCallbacks(
        onPeerAdded: @escaping @Sendable (BLEPeerInterface) -> Void,
        onPeerRemoved: @escaping @Sendable (String) -> Void,
        onPeerReturned: (@Sendable (String) -> Void)? = nil
    ) {
        self.onPeerAdded = onPeerAdded
        self.onPeerRemoved = onPeerRemoved
        self.onPeerReturned = onPeerReturned
    }

    // MARK: - Connect

    public func connect() async throws {
        guard state != .connected else { return }

        bleDiag("connect() starting for id=\(id)")
        if state == .disconnected { traffic.reset() }
        state = .connecting
        delegateRef?.delegate?.interface(id: id, didChangeState: .connecting)

        // IMPORTANT: Eagerly initialize the AsyncStream lazy vars to set continuations
        // BEFORE starting advertising/scanning. Otherwise discoveries arrive before
        // the continuation exists and are silently dropped.
        _ = driver.discoveredPeers
        _ = driver.incomingConnections
        _ = driver.connectionLost
        bleDiag("Eagerly initialized driver streams")

        // Start background consumer tasks BEFORE advertising/scanning
        startDiscoveryCollection()
        startIncomingCollection()
        startDisconnectionCollection()
        startPeriodicCleanup()
        startZombieDetection()
        bleDiag("Background tasks started")

        // Small yield to let the consumer Tasks run and enter their for-await loops
        try await Task.sleep(for: .milliseconds(50))

        do {
            try await driver.startAdvertising()
            bleDiag("Advertising started OK")
        } catch {
            bleDiag("startAdvertising FAILED: \(error)")
            throw error
        }

        // Brief delay before scanning (matches Kotlin 100ms)
        try await Task.sleep(for: .milliseconds(100))

        do {
            try await driver.startScanning()
            bleDiag("Scanning started OK")
        } catch {
            bleDiag("startScanning FAILED: \(error)")
            throw error
        }

        // Advertising and scanning are running, but that is not the same as
        // being reachable. Until a peer completes its handshake this interface
        // can carry nothing, so it reports `.connecting` — up and looking.
        running = true
        recomputeState()
        bleDiag("Advertising + scanning active, state=\(state)")
    }

    /// Publish the interface's real reachability.
    ///
    /// A mesh interface is only usable when it has at least one live peer, so
    /// that — not "the radio was switched on" — is what `.connected` means
    /// here. This used to be set once at the end of `connect()` and cleared
    /// only by an explicit `disconnect()`, so the interface reported Connected
    /// forever: peers timing out as zombies, every peer dropping, even the
    /// radio going away left the state untouched. Nothing downstream could see
    /// through that, because a caller polling `state` was reading a value that
    /// by construction never changed.
    ///
    /// `.connecting` rather than `.disconnected` for the peerless case: the
    /// interface has not been torn down and is still advertising and scanning,
    /// so it is genuinely mid-acquisition rather than shut.
    private func recomputeState() {
        let newState: InterfaceState
        if !running {
            newState = .disconnected
        } else if peers.isEmpty {
            newState = .connecting
        } else {
            newState = .connected
        }

        guard newState != state else { return }
        state = newState
        delegateRef?.delegate?.interface(id: id, didChangeState: newState)
        bleDiag("state -> \(newState) (peers=\(peers.count))")
    }

    // MARK: - Disconnect

    public func disconnect() async {
        logger.info("BLEInterface[\(self.id, privacy: .public)] disconnecting")

        // Cancel all background tasks
        discoveryTask?.cancel()
        incomingTask?.cancel()
        disconnectionTask?.cancel()
        cleanupTask?.cancel()
        zombieTask?.cancel()

        // Detach all peers
        for (identityHex, peer) in peers {
            await peer.detach()
            onPeerRemoved?(peer.id)
            logger.info("Removed peer \(identityHex.prefix(8), privacy: .public)")
        }
        peers.removeAll()
        addressToIdentity.removeAll()

        // Shut down driver
        driver.shutdown()

        running = false
        recomputeState()
    }

    // MARK: - Send (no-op on parent)

    /// No-op — all data sends go through BLEPeerInterface.send().
    public func send(_ data: Data) async throws {
        // Parent doesn't send. Transport routes via peer sub-interfaces.
    }

    // MARK: - Task 1: Discovered Peers Collection

    private func startDiscoveryCollection() {
        bleDiag("startDiscoveryCollection() called")
        // Access the stream eagerly on the actor, before creating the Task
        let stream = driver.discoveredPeers
        bleDiag("got discoveredPeers stream")
        discoveryTask = Task { [weak self] in
            bleDiag("discoveryTask: body entered (self=\(self == nil ? "nil" : "alive"))")
            guard let self = self else {
                bleDiag("discoveryTask: self is nil, exiting")
                return
            }
            bleDiag("discoveryTask: entering for-await loop")
            var count = 0
            for await discovered in stream {
                guard !Task.isCancelled else {
                    bleDiag("discoveryTask: cancelled, breaking")
                    break
                }
                count += 1
                if count <= 5 || count % 50 == 0 {
                    bleDiag("discoveryTask: discovery #\(count) \(discovered.address.prefix(8))")
                }
                await self.handleDiscoveredPeer(discovered)
            }
            bleDiag("discoveryTask: stream ended after \(count) discoveries")
        }
        bleDiag("startDiscoveryCollection() task created")
    }

    private func handleDiscoveredPeer(_ discovered: DiscoveredPeer) async {
        let address = discovered.address

        // Skip if blacklisted
        if let expiry = blacklist[address], Date() < expiry {
            bleDiag("Skip \(address.prefix(8)): blacklisted until \(expiry)")
            return
        }

        // Skip if RSSI too weak (silent — fires constantly)
        guard discovered.rssi >= BLEMeshConstants.minRSSI else {
            return
        }

        // Skip if already connected at this address (silent — this fires constantly with allowDuplicates)
        if addressToIdentity[address] != nil {
            return
        }

        // Check capacity. The weakest peer gives up its place only once the new
        // one has finished its handshake, so a device that never does can't cost
        // us a working peer.
        var evictionCandidate: String?
        if peers.count >= BLEMeshConstants.maxConnections {
            // Try eviction: find weakest peer, evict if new peer is significantly better
            // No ranked peer means nothing here can be justified as the
            // weakest, so nobody is evicted. That was already the outcome, but
            // by accident: `peer.rssi` was a fabricated 0 for every connected
            // peer, `(0 + 100) / 60` clamps to 1.0 — the maximum score — and
            // the guard below therefore compared a real advertisement against a
            // perfect one and never passed. Once this table filled, no stronger
            // peer could displace a weaker one for the life of the process.
            guard let (weakestKey, _, weakScore) = await findWeakestPeer() else { return }
            let weakRssiNorm = min(1.0, max(0.0, (Double(weakScore) + 100.0) / 60.0))
            let newRssiNorm = min(1.0, max(0.0, (Double(discovered.rssi) + 100.0) / 60.0))

            guard newRssiNorm > weakRssiNorm + BLEMeshConstants.evictionMargin else { return }
            evictionCandidate = weakestKey
        }

        // Connect
        do {
            bleDiag("Connecting to discovered peer \(address.prefix(8)) rssi=\(discovered.rssi)")
            let connection = try await driver.connect(address: address)
            bleDiag("Connected to \(address.prefix(8)), performing handshake...")
            let identityHex = try await performCentralHandshake(connection: connection)
            bleDiag("Handshake complete, identity=\(identityHex.prefix(8))")
            if peers[identityHex] == nil, peers.count >= BLEMeshConstants.maxConnections {
                guard let evictionCandidate, peers[evictionCandidate] != nil else {
                    connection.close()
                    await driver.disconnect(address: address)
                    return
                }
                logger.info("Evicting peer \(evictionCandidate.prefix(8), privacy: .public) for stronger peer at \(address, privacy: .public)")
                await removePeer(identityHex: evictionCandidate)
            }
            await addPeer(identityHex: identityHex, connection: connection, isOutgoing: true)
        } catch {
            bleDiag("Connection to \(address.prefix(8)) failed: \(error)")
            applyBackoff(address: address)
            // Drop the link too, or a device that connects and then says
            // nothing keeps one of the phone's few connections.
            await driver.disconnect(address: address)
        }
    }

    // MARK: - Task 2: Incoming Connections Collection

    private func startIncomingCollection() {
        bleDiag("startIncomingCollection() called")
        let stream = driver.incomingConnections
        bleDiag("got incomingConnections stream")
        incomingTask = Task { [weak self] in
            bleDiag("incomingTask: body entered")
            guard let self = self else { return }
            for await connection in stream {
                guard !Task.isCancelled else { break }
                bleDiag("incomingTask: got incoming connection from \(connection.address.prefix(8))")
                await self.handleIncomingConnection(connection)
            }
            bleDiag("incomingTask: stream ended")
        }
    }

    private func handleIncomingConnection(_ connection: any BLEPeerConnection) async {
        let address = connection.address
        bleDiag("handleIncomingConnection from \(address.prefix(8))")

        // No address-only early return here. The incoming link's address is the
        // remote *central's* identifier, which is unrelated to the identifier we
        // hold for the remote as a peripheral, and an address match says nothing
        // about which link the remote will send on. Every incoming link goes
        // through the handshake so identity dedup in `addPeer` decides (#117).

        // Peripheral handshake: wait for central to write its identity
        do {
            let identityHex = try await performPeripheralHandshake(connection: connection)
            bleDiag("Incoming handshake success, identity=\(identityHex.prefix(8))")

            // Capacity applies to new peers only; a second link from a known peer
            // is a duplicate for dedup, not a new connection.
            guard peers[identityHex] != nil || peers.count < BLEMeshConstants.maxConnections else {
                bleDiag("At max connections (\(BLEMeshConstants.maxConnections)), closing incoming")
                connection.close()
                return
            }

            await addPeer(identityHex: identityHex, connection: connection, isOutgoing: false)
        } catch {
            bleEvent("Incoming handshake failed from \(address.prefix(8)): \(error)")
            connection.close()
        }
    }

    // MARK: - Task 3: Disconnection Collection

    private func startDisconnectionCollection() {
        let stream = driver.connectionLost
        disconnectionTask = Task { [weak self] in
            guard let self = self else { return }
            for await address in stream {
                guard !Task.isCancelled else { break }
                bleDiag("disconnectionTask: lost connection to \(address.prefix(8))")
                await self.handleDisconnection(address: address)
            }
        }
    }

    private func handleDisconnection(address: String) async {
        guard let identityHex = addressToIdentity[address] else { return }
        if let peer = peers[identityHex], await peer.takeOverIfPrimaryLost(address: address) {
            addressToIdentity.removeValue(forKey: address)
            bleEvent("Lost \(address.prefix(8)); another link still reaches \(identityHex.prefix(8))")
            return
        }
        if let peer = peers[identityHex], await peer.primaryAddress != address {
            // Only a duplicate receive-only link went away; the peer stays up.
            addressToIdentity.removeValue(forKey: address)
            await peer.receiveLegLost(address: address)
            return
        }
        logger.info("Connection lost to \(identityHex.prefix(8), privacy: .public) at \(address, privacy: .public)")
        await removePeer(identityHex: identityHex)
        applyBackoff(address: address)
    }

    // MARK: - Task 4: Periodic Cleanup

    private func startPeriodicCleanup() {
        cleanupTask = Task { [weak self] in
            while !Task.isCancelled {
                do {
                    try await Task.sleep(for: .seconds(30))
                } catch { break }

                guard let self = self else { break }
                await self.cleanupExpired()
            }
        }
    }

    func cleanupExpired() async {
        let now = Date()

        for (identityHex, peer) in peers {
            let dropped = await peer.dropStaleFragments()
            if dropped > 0 { bleDiag("Dropped \(dropped) unfinished packet(s) from \(identityHex.prefix(8))") }
        }

        // Periodic status dump
        bleDiag("STATUS: state=\(state), peers=\(peers.count)/\(BLEMeshConstants.maxConnections), addressMap=\(addressToIdentity.count), blacklist=\(blacklist.count)")
        for (identityHex, _) in peers {
            bleDiag("  peer: \(identityHex.prefix(16))")
        }
        for (addr, expiry) in blacklist {
            bleDiag("  blacklisted: \(addr.prefix(8)) until \(expiry)")
        }

        // Expire blacklist entries
        var expired = false
        for (address, expiry) in blacklist where now >= expiry {
            blacklist.removeValue(forKey: address)
            backoffMultipliers.removeValue(forKey: address)
            expired = true
        }
        // A scan reports each device once, so a peer we backed off from is only
        // offered again by a new scan.
        if expired, running { try? await driver.startScanning() }
    }

    // MARK: - Task 5: Zombie Detection

    private func startZombieDetection() {
        zombieTask = Task { [weak self] in
            while !Task.isCancelled {
                do {
                    try await Task.sleep(for: .seconds(BLEMeshConstants.zombieCheckInterval))
                } catch { break }

                guard let self = self else { break }
                await self.checkZombies()
            }
        }
    }

    private func checkZombies() async {
        let now = Date()
        var zombies: [String] = []

        for (identityHex, peer) in peers {
            let lastActivity = await peer.lastActivity
            if now.timeIntervalSince(lastActivity) > BLEMeshConstants.zombieTimeout {
                zombies.append(identityHex)
            }
        }

        for identityHex in zombies {
            logger.info("Zombie detected: \(identityHex.prefix(8), privacy: .public) — no activity for \(BLEMeshConstants.zombieTimeout)s")
            await removePeer(identityHex: identityHex)
        }
    }

    // MARK: - Handshake

    /// Central-side handshake: read remote identity, write ours.
    private func performCentralHandshake(connection: any BLEPeerConnection) async throws -> String {
        // Read remote identity
        let remoteIdentity = try await withTimeout(seconds: handshakeTimeout) {
            try await connection.readIdentity()
        }

        guard remoteIdentity.count == 16 else {
            throw InterfaceError.connectionFailed(underlying: "Invalid identity length: \(remoteIdentity.count)")
        }

        let identityHex = remoteIdentity.map { String(format: "%02x", $0) }.joined()

        // Don't connect to ourselves
        guard remoteIdentity != transportIdentity else {
            throw InterfaceError.connectionFailed(underlying: "Connected to self")
        }

        // Write our identity
        try await connection.writeIdentity(transportIdentity)

        return identityHex
    }

    /// Peripheral-side handshake: wait for central to write its identity.
    private func performPeripheralHandshake(connection: any BLEPeerConnection) async throws -> String {
        bleDiag("performPeripheralHandshake: waiting for identity from \(connection.address.prefix(8))")
        // Wait for the central to write its 16-byte identity to our RX characteristic
        let remoteIdentity = try await withTimeout(seconds: handshakeTimeout) {
            for await fragment in connection.receivedFragments {
                bleDiag("peripheralHandshake: received fragment \(fragment.count) bytes from \(connection.address.prefix(8)): \(fragment.prefix(32).map { String(format: "%02x", $0) }.joined())")
                if fragment.count == 16, !BLEFragmenter.isLastPiece(fragment) {
                    return fragment
                }
                bleDiag("peripheralHandshake: fragment not 16 bytes, skipping")
            }
            throw InterfaceError.connectionFailed(underlying: "Handshake stream ended without identity")
        }

        guard remoteIdentity.count == 16 else {
            throw InterfaceError.connectionFailed(underlying: "Invalid identity length: \(remoteIdentity.count)")
        }

        let identityHex = remoteIdentity.map { String(format: "%02x", $0) }.joined()

        // Don't connect to ourselves
        guard remoteIdentity != transportIdentity else {
            throw InterfaceError.connectionFailed(underlying: "Connected to self")
        }

        return identityHex
    }

    // MARK: - Peer Management

    /// Dual-dedup tie-break both devices agree on without talking: the device
    /// with the lower 16-byte transport identity keeps its outgoing (central)
    /// link, and the other keeps its incoming link, so both send on the same
    /// physical connection. iOS hides Bluetooth addresses, so Columba's
    /// MAC-sort rule isn't available here; identity is the stable shared value.
    /// Lowercase hex of equal length sorts like the bytes.
    static func keepsOutgoingLink(localIdentity: Data, remoteIdentityHex: String) -> Bool {
        let localHex = localIdentity.map { String(format: "%02x", $0) }.joined()
        return localHex < remoteIdentityHex.lowercased()
    }

    private func addPeer(
        identityHex: String,
        connection: any BLEPeerConnection,
        isOutgoing: Bool
    ) async {
        if let existingPeer = peers[identityHex] {
            let existingState = await existingPeer.state
            let isStale = await existingPeer.isStale

            if existingState == .connected && !isStale {
                // Healthy existing connection — check for dual-connection dedup
                let existingIsOutgoing = await existingPeer.isOutgoing
                if existingIsOutgoing != isOutgoing {
                    // Dual connection: both devices connected as central at once, so
                    // each holds two links to the other. Both sides must send on the
                    // SAME physical link. "Always keep outgoing" broke that: each side
                    // kept its own central link and sent on the one the other side had
                    // dropped, leaving the peer row Connected with nothing received
                    // (#117). Tie-break on identity instead, which both sides know: the
                    // device with the lower transport identity is the central.
                    let keepOutgoing = Self.keepsOutgoingLink(
                        localIdentity: transportIdentity,
                        remoteIdentityHex: identityHex
                    )
                    let newIsWinner = (isOutgoing == keepOutgoing)
                    if !newIsWinner {
                        bleEvent("Dual-dedup: keeping existing \(existingIsOutgoing ? "outgoing" : "incoming") for \(identityHex.prefix(8)) (new \(isOutgoing ? "outgoing" : "incoming") at \(connection.address.prefix(8)) loses)")
                        if isOutgoing {
                            // Our own central link: cancelling it really drops it.
                            connection.close()
                        } else {
                            // The remote's central link: we can't drop it from here,
                            // so keep listening in case the remote sends on it.
                            addressToIdentity[connection.address] = identityHex
                            await existingPeer.attachReceiveLeg(connection)
                            // A fresh incoming link from a peer we already reach
                            // as central usually means its app restarted and has
                            // no record of our link, which is the one we're
                            // keeping. Tell it who we are on that link.
                            bleEvent("Re-asserting identity to \(identityHex.prefix(8)) on kept outgoing link")
                            await existingPeer.reassertIdentity(transportIdentity)
                            onPeerReturned?(existingPeer.id)
                        }
                        return
                    }
                    // The tie-break names the link to end up on, but the identity
                    // on the new one is only a claim. Serve both, and switch when
                    // the old one falls quiet, as it does when a real peer applies
                    // the same tie-break (#291).
                    bleEvent("Dual-dedup: \(isOutgoing ? "outgoing" : "incoming") at \(connection.address.prefix(8)) contends for \(identityHex.prefix(8))")
                    addressToIdentity[connection.address] = identityHex
                    await existingPeer.beginContention(with: connection, isOutgoing: isOutgoing)
                    // If the peer's app restarted, it has no record of our old
                    // link; naming ourselves lets it hear what we send there.
                    await existingPeer.reassertIdentity(transportIdentity)
                    if !isOutgoing { onPeerReturned?(existingPeer.id) }
                    return
                } else {
                    let existingAddress = await existingPeer.primaryAddress
                    if !isOutgoing && existingAddress != connection.address {
                        // A second incoming link from the same peer on a new
                        // central: the remote restarted and opened a fresh link.
                        // Its old central is gone or abandoned, and iOS can take
                        // tens of seconds to tell us, so sending on it leaves the
                        // remote deaf (#117, Day-relaunch case). But anyone can
                        // claim the identity, so send on both, and move to the
                        // newer link once the old one proves silent (#291).
                        bleEvent("Newer incoming link from \(identityHex.prefix(8)) at \(connection.address.prefix(8)) contends with \(existingAddress.prefix(8))")
                        addressToIdentity[connection.address] = identityHex
                        await existingPeer.beginContention(with: connection, isOutgoing: isOutgoing)
                        onPeerReturned?(existingPeer.id)
                        return
                    } else {
                        // Same direction, healthy — reject duplicate
                        logger.debug("Rejecting duplicate \(isOutgoing ? "outgoing" : "incoming", privacy: .public) for \(identityHex.prefix(8), privacy: .public)")
                        connection.close()
                        return
                    }
                }
            }

            // Hot-swap: stale or dead
            defer { onPeerReturned?(existingPeer.id) }
            if existingState == .connected && isStale {
                logger.info("MAC rotation: hot-swapping stale connection for \(identityHex.prefix(8), privacy: .public)")
            } else if existingState != .connected {
                logger.info("Replacing dead connection for \(identityHex.prefix(8), privacy: .public)")
            }

            // Update address mapping (drops any receive-leg address too; the
            // hot-swap below drops the leg itself when it isn't the new primary)
            for (addr, ident) in addressToIdentity where ident == identityHex {
                addressToIdentity.removeValue(forKey: addr)
            }
            addressToIdentity[connection.address] = identityHex

            // Hot-swap preserves the peer's registration with Transport
            await existingPeer.updateConnection(connection, isOutgoing: isOutgoing)
            logger.info("Hot-swapped connection for \(identityHex.prefix(8), privacy: .public) at \(connection.address.prefix(8), privacy: .public)")
            return
        }

        // New peer — normal add flow
        let peer = BLEPeerInterface(
            parentId: id,
            peerIdentityHex: identityHex,
            connection: connection,
            isOutgoing: isOutgoing,
            traffic: traffic,
            contentionTiming: contentionTiming,
            localIdentity: transportIdentity
        )

        await peer.setOnDetach { [weak self] identityHex in
            guard let self = self else { return }
            Task {
                await self.removePeer(identityHex: identityHex)
            }
        }

        let peerId = peer.id
        await peer.setOnNamedAgain { [onPeerReturned] in onPeerReturned?(peerId) }

        peers[identityHex] = peer
        recomputeState()
        addressToIdentity[connection.address] = identityHex

        await peer.startReceiving()

        let direction = isOutgoing ? "outgoing" : "incoming"
        logger.info("Added BLE peer \(identityHex.prefix(8), privacy: .public) (\(direction, privacy: .public)) — \(self.peers.count)/\(BLEMeshConstants.maxConnections) connections")

        onPeerAdded?(peer)
    }

    private func removePeer(identityHex: String) async {
        guard let peer = peers.removeValue(forKey: identityHex) else { return }

        // Remove address mappings (primary link and any receive-only leg)
        for (address, ident) in addressToIdentity where ident == identityHex {
            addressToIdentity.removeValue(forKey: address)
        }

        await peer.detach()
        onPeerRemoved?(peer.id)

        logger.info("Removed BLE peer \(identityHex.prefix(8), privacy: .public) — \(self.peers.count)/\(BLEMeshConstants.maxConnections) connections")

        // Losing the last peer means this interface can no longer carry
        // anything, and that has to be visible.
        recomputeState()
    }

    // MARK: - Backoff / Blacklist

    private func applyBackoff(address: String) {
        let multiplier = backoffMultipliers[address] ?? 1
        let duration = BLEMeshConstants.blacklistBaseInterval * Double(multiplier)
        blacklist[address] = Date().addingTimeInterval(duration)
        backoffMultipliers[address] = min(multiplier * 2, BLEMeshConstants.blacklistMaxMultiplier)
    }

    // MARK: - Eviction

    /// The connected peer with the weakest *measured* signal, and its reading.
    ///
    /// Peers with no reading are skipped rather than ranked. They are not weak
    /// — they are unmeasured, and the two were the same thing while the driver
    /// handed back 0 for everybody: this returned whichever peer the dictionary
    /// happened to yield first and called it the weakest.
    ///
    /// Returning the score as well, so the caller compares against the reading
    /// this actually ranked on instead of asking the peer a second time.
    private func findWeakestPeer() async -> (String, BLEPeerInterface, Int)? {
        var weakest: (String, BLEPeerInterface, Int)?

        for (identityHex, peer) in peers {
            guard let peerRssi = await peer.rssi else { continue }
            if weakest == nil || peerRssi < weakest!.2 {
                weakest = (identityHex, peer, peerRssi)
            }
        }

        return weakest
    }

    // MARK: - Status

    /// Number of connected peers.
    public var peerCount: Int {
        peers.count
    }

    /// List of connected peer identity hex strings.
    public var connectedPeerIdentities: [String] {
        Array(peers.keys)
    }

    /// Get snapshot of all peer connection info for UI display.
    public func getConnectionInfos() async -> [BLEConnectionInfo] {
        var infos: [BLEConnectionInfo] = []
        for (identityHex, peer) in peers {
            let rssi = await peer.rssi
            let rssiAt = await peer.rssiAt
            let lastActivity = await peer.lastActivity
            let connectedAt = await peer.connectedAt
            let bytesSent = await peer.bytesSent
            let bytesReceived = await peer.bytesReceived
            let packetsSent = await peer.packetsSent
            let packetsReceived = await peer.packetsReceived
            let mtu = await peer.mtu
            let isOutgoing = await peer.isOutgoing

            infos.append(BLEConnectionInfo(
                identityHash: identityHex,
                isOutgoing: isOutgoing,
                rssi: rssi,
                rssiAt: rssiAt,
                mtu: mtu,
                connectedAt: connectedAt,
                lastActivity: lastActivity,
                bytesSent: bytesSent,
                bytesReceived: bytesReceived,
                packetsSent: packetsSent,
                packetsReceived: packetsReceived
            ))
        }
        return infos
    }

    /// Disconnect a specific peer by identity hash.
    public func disconnectPeer(identityHex: String) async {
        await removePeer(identityHex: identityHex)
    }

    // MARK: - Timeout Helper

    private func withTimeout<T: Sendable>(
        seconds: TimeInterval,
        operation: @escaping @Sendable () async throws -> T
    ) async throws -> T {
        try await withThrowingTaskGroup(of: T.self) { group in
            group.addTask {
                try await operation()
            }
            group.addTask {
                try await Task.sleep(for: .seconds(seconds))
                throw InterfaceError.connectionFailed(underlying: "Handshake timed out after \(Int(seconds))s")
            }
            let result = try await group.next()!
            group.cancelAll()
            return result
        }
    }
}

// MARK: - Weak Delegate

private final class WeakBLEDelegate: @unchecked Sendable {
    weak var delegate: InterfaceDelegate?

    init(_ delegate: InterfaceDelegate) {
        self.delegate = delegate
    }
}

// MARK: - CustomStringConvertible

extension BLEInterface: CustomStringConvertible {
    nonisolated public var description: String {
        "BLEInterface<\(id)>"
    }
}
