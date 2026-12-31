// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  MPCInterface.swift
//  ReticulumSwift
//
//  Parent orchestrator for Apple Multipeer Connectivity transport.
//  Handles advertising, browsing, session management, and peer lifecycle.
//  Spawns MPCPeerInterface children for each connected peer.
//
//  MPC provides peer-to-peer WiFi between nearby Apple devices without
//  requiring shared WiFi infrastructure — filling the gap between
//  AutoInterface (shared LAN) and BLEInterface (Bluetooth only).
//

#if canImport(MultipeerConnectivity)
import Foundation
import MultipeerConnectivity
import OSLog

// MARK: - MPCInterface

/// Parent interface orchestrating Multipeer Connectivity discovery and sessions.
///
/// Architecture follows the same parent/child pattern as AutoInterface and BLEInterface:
/// - Parent handles discovery (advertise + browse), session management, peer lifecycle
/// - Children (MPCPeerInterface) handle send/receive for individual peers
///
/// Key limitations:
/// - No background operation — MPC disconnects when app is backgrounded
/// - 8-peer session limit (7 remote) — fine for typical Reticulum mesh
/// - No transport selection control — MPC picks BLE vs WiFi automatically
public actor MPCInterface: @preconcurrency NetworkInterface {

    // MARK: - Constants

    /// Default service type for Reticulum MPC discovery.
    /// Must be <=15 chars, lowercase alphanumeric + hyphens, no leading/trailing hyphens.
    public static let defaultServiceType = "reticulum"

    // MARK: - Properties

    public let id: String
    public let config: InterfaceConfig
    public private(set) var state: InterfaceState = .disconnected

    /// Bytes carried since the interface came up: received from known peers,
    /// sent once `MCSession.send` accepted it (a broadcast counts once per peer).
    public nonisolated let traffic = InterfaceByteCounter()

    /// See `MPCPeerInterface.hwMTU`.
    public var hwMtu: Int { MPCPeerInterface.hwMTU }

    /// MPC service type for advertising/browsing
    private let serviceType: String

    /// Our local peer identity
    private let localPeerID: MCPeerID

    /// Active session. Every call into the framework goes through its queue:
    /// one made here could stop this actor for as long as a peer is connecting.
    private var session: NearbySession?

    /// Service advertiser
    private var advertiser: MCNearbyServiceAdvertiser?

    /// Service browser
    private var browser: MCNearbyServiceBrowser?

    /// Session delegate (bridging NSObject delegate to actor)
    private var sessionHandler: SessionHandler?

    /// Connected peer interfaces keyed by MCPeerID.displayName
    private var peers: [String: MPCPeerInterface] = [:]

    /// The session links behind each entry in `peers`.
    private var links = NearbyPeerLinks<MCPeerID>()

    /// Peers the browser can currently see, keyed by display name, so a peer
    /// that drops while still in range is invited again. The browser reports a
    /// peer once per sighting; without this, a session that failed or dropped
    /// stays down until one side restarts.
    private var discovered: [String: MCPeerID] = [:]

    private var invitations = NearbyInvitations<MCPeerID>()

    /// Peer lifecycle callbacks
    private var onPeerAdded: (@Sendable (MPCPeerInterface) -> Void)?
    private var onPeerRemoved: (@Sendable (MPCPeerInterface) -> Void)?

    /// Delegate
    private var delegateRef: WeakMPCDelegate?

    private let logger = MPCLog(category: "MPCInterface")

    // MARK: - Initialization

    /// Create a new MPCInterface.
    ///
    /// - Parameters:
    ///   - config: Interface configuration. `host` field can override service type.
    ///   - displayName: Local peer display name. Defaults to first 8 hex chars of transport identity.
    public init(config: InterfaceConfig, displayName: String? = nil) {
        self.id = config.id
        self.config = config

        // Use host field as service type if non-empty, otherwise default
        let svcType = config.host.isEmpty ? Self.defaultServiceType : config.host
        self.serviceType = svcType

        // Display name for MCPeerID
        let name = displayName ?? config.id
        self.localPeerID = MCPeerID(displayName: name)
    }

    // MARK: - NetworkInterface Protocol

    public func setDelegate(_ delegate: InterfaceDelegate) async {
        self.delegateRef = WeakMPCDelegate(delegate)
    }

    /// Set peer lifecycle callbacks for transport integration.
    ///
    /// - Parameters:
    ///   - onPeerAdded: Called when a new peer connects and its MPCPeerInterface is ready
    ///   - onPeerRemoved: Called with the peer interface when a peer disconnects
    public func setPeerCallbacks(
        onPeerAdded: @escaping @Sendable (MPCPeerInterface) -> Void,
        onPeerRemoved: @escaping @Sendable (MPCPeerInterface) -> Void
    ) {
        self.onPeerAdded = onPeerAdded
        self.onPeerRemoved = onPeerRemoved
    }

    /// Start advertising and browsing for nearby peers.
    ///
    /// Does nothing once `disconnect()` has been called: a new connection is a
    /// new `MPCInterface`. Otherwise a start that lost a race with a removal
    /// would bring back a session nobody holds (#239).
    public func connect() async throws {
        guard state == .disconnected, !stopped else { return }
        traffic.reset()

        logger.info("Starting MPC interface \(self.id) with service type '\(self.serviceType)'")

        let handler = SessionHandler(interface: self)
        self.sessionHandler = handler
        openSession(handler)

        startDiscovery(handler)

        // `.connecting`, not `.connected`, and the difference is not cosmetic.
        //
        // BLEInterface and AutoInterface both settle on `.connecting` while
        // they are up and alone, and only reach `.connected` when a peer has
        // actually joined — so across the app "connected" means "there is
        // somebody to reach", which is what the relay checks before claiming it
        // can bridge and what the Lock Screen counts as a way onto the mesh.
        // Reporting `.connected` the instant the advertiser starts would make
        // a phone alone in a field claim a working local network.
        recomputeState()
        logger.info("MPC interface \(self.id) up — advertising and browsing")
    }

    private func openSession(_ handler: SessionHandler) {
        // Encrypted whenever the other side can: between two builds with this
        // setting the link is encrypted, and one that asks for `.none` (Hail
        // before Build 57, other Reticulum apps) still connects without it.
        // `.required` would shut those out. Without certificates this stops
        // eavesdropping but doesn't prove who the peer is; Reticulum does that
        // for each message (#290).
        let made = makeSession(localPeerID)
        MPCSessionCount.track(made)
        let session = NearbySession(made, stuckAfter: stuckAfter) { [weak self] session in
            Task { await self?.sessionIsStuck(session) }
        }
        handler.session = session
        made.delegate = handler
        self.session = session
    }

    private var makeSession: (MCPeerID) -> MCSession = {
        MCSession(peer: $0, securityIdentity: nil, encryptionPreference: .optional)
    }

    /// For tests, before `connect()`.
    func setMakeSession(_ make: @escaping @Sendable (MCPeerID) -> MCSession) { makeSession = make }

    /// Stop advertising, browsing, and disconnect all peers, for good.
    public func disconnect() async {
        stopped = true
        await teardown()
    }

    /// Set by `disconnect()`, so neither a pending restart nor a late
    /// `connect()` brings back an interface its owner turned off.
    private var stopped = false

    private func startDiscovery(_ handler: SessionHandler) {
        discoveryStartedAt = Date()

        // Start advertising
        let adv = MCNearbyServiceAdvertiser(
            peer: localPeerID,
            discoveryInfo: nil,
            serviceType: serviceType
        )
        adv.delegate = handler
        adv.startAdvertisingPeer()
        self.advertiser = adv

        // Start browsing
        let brw = MCNearbyServiceBrowser(
            peer: localPeerID,
            serviceType: serviceType
        )
        brw.delegate = handler
        brw.startBrowsingForPeers()
        self.browser = brw
    }

    private func stopDiscovery() {
        advertiser?.stopAdvertisingPeer()
        advertiser?.delegate = nil
        advertiser = nil

        browser?.stopBrowsingForPeers()
        browser?.delegate = nil
        browser = nil

        discovered.removeAll()
    }

    /// Everything is taken down before the first `await`, so nothing that runs
    /// during one can join a session on its way out.
    private func teardown() async {
        logger.info("Disconnecting MPC interface \(self.id)")

        stopDiscovery()
        invitations.removeAll()
        settingUp.removeAll()
        suspects.removeAll()
        lostAt.removeAll()
        takingOver.removeAll()
        invitedUsAt.removeAll()

        session?.close(keeping: sessionHandler)
        session = nil
        sessionHandler = nil

        let leaving = peers
        peers.removeAll()
        links.removeAll()
        lastHeard.removeAll()
        heldOff.removeAll()
        leftBehind.removeAll()

        state = .disconnected
        delegateRef?.delegate?.interface(id: id, didChangeState: .disconnected)

        for (name, peer) in leaving {
            await peer.disconnect()
            onPeerRemoved?(peer)
            logger.info("Removed MPC peer \(name)")
        }
    }

    /// Parent send is a broadcast to all connected peers.
    public func send(_ data: Data) async throws {
        // Checks the session rather than the state. Now that `.connecting`
        // means "up, nobody here", a state test would refuse a send on a
        // perfectly live interface — and the empty-peer case a line below is
        // the honest place to handle "nobody to send to".
        guard let session = session, state != .disconnected else {
            throw InterfaceError.notConnected
        }
        let connectedPeers = session.connectedPeers
        guard !connectedPeers.isEmpty else { return }

        let result: Result<Void, Error>? = await withCheckedContinuation { done in
            session.perform("send", { session in
                Result { try session.send(data, toPeers: connectedPeers, with: .reliable) }
            }, reply: { done.resume(returning: $0) })
        }
        switch result {
        case .success:
            traffic.addSent(data.count * connectedPeers.count)
        case .failure(let error):
            logger.error("MPC broadcast send failed: \(error.localizedDescription)")
            throw InterfaceError.sendFailed(underlying: error.localizedDescription)
        case nil:
            throw InterfaceError.sendFailed(underlying: "the Nearby session closed or doesn't respond")
        }
    }

    // MARK: - Peer Management

    /// Called by SessionHandler when a peer connects.
    ///
    /// `source` is the session it happened on, here and below. An event from a
    /// session that has since been replaced is ignored.
    func handlePeerConnected(_ peerID: MCPeerID, on source: MCSession? = nil) {
        guard isCurrent(source) else { return }
        invitations.connected(peerID)
        heldOff[peerID] = nil
        register(peerID)
    }

    /// Add the link, and hand over what came while it was being set up.
    private func register(_ peerID: MCPeerID) {
        guard session != nil else { return }
        let early = settingUp.removeValue(forKey: peerID)?.early ?? []
        lastHeard[peerID] = Date()
        stuckChecks[peerID] = nil
        lostAt[peerID] = nil
        takingOver.remove(peerID)
        addLink(peerID)
        for data in early { deliver(data, from: peerID) }
    }

    private func addLink(_ peerID: MCPeerID) {
        let name = peerID.displayName
        guard let session else { return }
        switch links.add(peerID, name: name) {
        case .alreadyKnown:
            return
        case .anotherLink:
            // A relaunched peer comes back under the same name with a new
            // MCPeerID, and its connect can arrive before the old one's
            // disconnect. The name is only a claim, so serve both until one
            // drops instead of cutting off the link that works.
            guard let peer = peers[name] else { return }
            peer.links = links.ids(for: name)
            logger.info("MPC peer \(name) has another link")
            // Reported again so the new link gets our announce.
            onPeerAdded?(peer)
            return
        case .newPeer:
            break
        }

        let peer = MPCPeerInterface(
            parentId: id,
            peerID: peerID,
            nearby: session,
            traffic: traffic,
            onSendFailed: { [weak self] link in
                Task { await self?.handleSendFailed(on: link) }
            }
        )
        peers[name] = peer
        failedStarts = 0
        recomputeState()

        logger.info("MPC peer connected: \(name)")
        onPeerAdded?(peer)
    }

    /// Called by SessionHandler when a peer disconnects.
    func handlePeerDisconnected(_ peerID: MCPeerID, on source: MCSession? = nil) {
        guard isCurrent(source) else { return }
        let name = peerID.displayName
        lastHeard[peerID] = nil
        settingUp[peerID] = nil
        stuckChecks[peerID] = nil
        switch links.remove(peerID, name: name) {
        case .unknown:
            break
        case .peerStillUp:
            peers[name]?.links = links.ids(for: name)
            logger.info("MPC peer \(name) dropped one link")
        case .peerGone:
            guard let peer = peers.removeValue(forKey: name) else { break }
            recomputeState()
            logger.info("MPC peer disconnected: \(name)")
            // In this order: `addMPCInterface` relies on a removed peer
            // already being disconnected.
            let removed = onPeerRemoved
            Task {
                await peer.disconnect()
                removed?(peer)
            }
        }
        // Still in range: try again. An invitation that failed (the common
        // case when both sides invited at once) also lands here.
        // The peer in range may be a newer one with this name (it relaunched),
        // which was held back while the old link was up.
        if discovered[name] == peerID { invitations.ended(peerID, now: Date()) }
        invite(name)
    }

    /// A send to this peer failed on one of its links.
    ///
    /// A peer registered from data alone may never have connected, and then no
    /// disconnect comes either. It used to stay registered and marked
    /// connected, and every retry went to it.
    func handleSendFailed(on peerID: MCPeerID) async {
        let name = peerID.displayName
        guard links.contains(peerID, name: name) else { return }
        // Asked now rather than when the send failed: the link may be back.
        let answered = await refreshConnected()
        guard let session, links.contains(peerID, name: name) else { return }
        guard answered else {
            freeIfStillStuck(peerID)
            return
        }
        guard !session.isConnected(peerID) else {
            logger.info("MPC send to \(peerID.logName) failed, but it is connected")
            return
        }
        drop(peerID)
    }

    /// The session is setting this peer up. On a link we already have, that
    /// means it isn't connected any more: the peer lost it and invited us
    /// again. Usually it connects a moment later. Night stayed at .connecting
    /// for 17 minutes, with no disconnect, until Hail was restarted.
    func handlePeerConnecting(_ peerID: MCPeerID, on source: MCSession? = nil) {
        guard isCurrent(source) else { return }
        guard links.contains(peerID, name: peerID.displayName) else {
            settingUp[peerID, default: SettingUp()].since = Date()
            return
        }
        logger.info("MPC link to \(peerID.logName) is reconnecting")
        freeIfStillStuck(peerID)
    }

    /// A link being set up, and the packets that came before it connected.
    private struct SettingUp {
        var since = Date()
        var early: [Data] = []
    }
    private var settingUp: [MCPeerID: SettingUp] = [:]

    /// Keep a packet from a peer that is still connecting. Registering the peer
    /// now would send to it too soon; the send fails, and dropping the link
    /// then would cancel a connection about to succeed (iPad Pro, 22 Dec 2026:
    /// data came 0.2 s after .connecting). False if it isn't connecting, or has
    /// been for `stuckAfter`.
    private func holdIfSettingUp(_ data: Data, from peerID: MCPeerID) -> Bool {
        guard let session, var setup = settingUp[peerID],
              !session.isConnected(peerID) else { return false }
        let left = stuckAfter - Date().timeIntervalSince(setup.since)
        guard left > 0 else { return false }
        if setup.early.isEmpty { registerIfStillSettingUp(peerID, after: left) }
        if setup.early.count < MPCPeerInterface.maxEarly { setup.early.append(data) }
        settingUp[peerID] = setup
        return true
    }

    /// MCSession can leave a peer at .connecting forever while its data flows
    /// (iPad Pro from Night, 12 Dec), so after `stuckAfter` the data counts.
    private func registerIfStillSettingUp(_ peerID: MCPeerID, after seconds: TimeInterval) {
        Task { [weak self] in
            try? await Task.sleep(nanoseconds: UInt64(seconds * 1_000_000_000))
            await self?.registerFromEarlyData(peerID)
        }
    }

    private func registerFromEarlyData(_ peerID: MCPeerID) {
        guard let setup = settingUp[peerID], !setup.early.isEmpty else { return }
        // It may have started connecting again in the meantime.
        let left = stuckAfter - Date().timeIntervalSince(setup.since)
        guard left <= 0 else { return registerIfStillSettingUp(peerID, after: left) }
        guard links.canJoinFromData(peerID) else {
            settingUp[peerID] = nil
            return
        }
        logger.info("MPC data from \(peerID.logName) but no connect, using the link")
        register(peerID)
    }

    /// A peer in range that we hold only a dead link to isn't invited, because
    /// its name is taken. Seeing it again is the cue to check that link.
    private func checkLinks(for name: String) async {
        guard !links.ids(for: name).isEmpty else { return }
        let answered = await refreshConnected()
        guard let session else { return }
        // Without an answer, look again later.
        for link in links.ids(for: name) where !answered || !session.isConnected(link) {
            freeIfStillStuck(link)
        }
    }

    /// Bring `isConnected` up to date. False if the framework didn't answer in
    /// time. Never call this while handling an event from `NearbyEventQueue`:
    /// the events of all peers would wait with it.
    func refreshConnected() async -> Bool {
        guard let asked = session else { return false }
        let answered = await asked.refresh(within: 0.5)
        return answered && asked === session
    }

    /// Take a dead link down and cancel whatever the session is still trying
    /// on it. Now, not later: the next invitation is about two seconds away,
    /// and a later cancel would end that one instead.
    private func drop(_ peerID: MCPeerID) {
        logger.info("MPC link to \(peerID.logName) isn't connected, dropping it")
        handlePeerDisconnected(peerID)
        links.markDead(peerID)
        session?.run("cancelConnectPeer") { $0.cancelConnectPeer(peerID) }
    }

    /// How long a link may be neither connected nor disconnected.
    private var stuckAfter: TimeInterval = 20
    /// The running check for each link. A link that connects or drops in the
    /// meantime takes its check with it.
    private var stuckChecks: [MCPeerID: Int] = [:]
    private var stuckCheckCount = 0

    /// For tests.
    func setStuckAfter(_ seconds: TimeInterval) {
        stuckAfter = seconds
        session?.stuckAfter = seconds
    }

    /// Look again after `stuckAfter`, and drop the link if it still isn't
    /// connected, so that a new invitation starts afresh.
    private func freeIfStillStuck(_ peerID: MCPeerID) {
        guard stuckChecks[peerID] == nil else { return }
        stuckCheckCount += 1
        let check = stuckCheckCount
        stuckChecks[peerID] = check
        let delay = UInt64(stuckAfter * 1_000_000_000)
        Task { [weak self] in
            try? await Task.sleep(nanoseconds: delay)
            await self?.free(peerID, check: check)
        }
    }

    private func free(_ peerID: MCPeerID, check: Int) async {
        guard stuckChecks[peerID] == check else { return }
        let answered = await refreshConnected()
        guard stuckChecks[peerID] == check else { return }
        stuckChecks[peerID] = nil
        guard let session, links.contains(peerID, name: peerID.displayName) else { return }
        guard answered else {
            freeIfStillStuck(peerID)
            return
        }
        guard !session.isConnected(peerID) else { return }
        drop(peerID)
    }

    /// Hail came back to the front after `away` seconds. iOS may have suspended
    /// it, and then the session can hold links that are gone and discovery can
    /// have stopped without a word.
    ///
    /// A link the session still lists as connected is no proof: the iPad Pro
    /// and Night each listed the other for minutes after the link had died, so
    /// neither invited (22 Dec 2026). After a longer absence every link is
    /// suspect.
    ///
    /// Leaves discovery alone if it has only just started and no link is in
    /// doubt, so that switching apps quickly doesn't cut off a peer that is
    /// connecting.
    public func returnedToForeground(after away: TimeInterval) async {
        guard !stopped else { return }
        _ = await refreshConnected()
        guard !stopped, let session else { return }
        let gone = links.all.filter { !session.isConnected($0) }
        let doubtful = away >= stuckAfter
            ? links.all.filter { session.isConnected($0) } : []
        let justStarted = browser != nil
            && Date().timeIntervalSince(discoveryStartedAt) < Self.settleTime
        logger.info("Back in front after \(Int(away)) s: \(gone.count) dead link(s), \(doubtful.count) in doubt, \(discovered.count) in range")
        guard !gone.isEmpty || !doubtful.isEmpty || !justStarted else {
            logger.info("Not looking for peers again: discovery has only just started")
            return
        }

        // Stopped first, so that dropping a link doesn't invite it again here.
        stopDiscovery()
        for peerID in gone { drop(peerID) }
        for peerID in invitations.inFlight(now: Date()) where !session.isConnected(peerID) {
            session.run("cancelConnectPeer") { $0.cancelConnectPeer(peerID) }
            settingUp[peerID] = nil
        }
        invitations.removeAll()
        // Links that went quiet while this device was away.
        for peerID in doubtful { suspect(peerID, because: "Hail was away") }
        restartDiscovery()
    }

    static let settleTime: TimeInterval = 10
    private var discoveryStartedAt = Date.distantPast

    // MARK: - Discovery

    /// Whether this side sends the invitation to `peer`.
    ///
    /// Exactly one side of a pair invites. When both do, MultipeerConnectivity
    /// regularly fails both invitations and the pair never connects, which is
    /// what left two phones that could each reach a third unable to reach each
    /// other (device baseline, 4-5 Dec 2026). The lower display name invites.
    static func shouldInvite(local: String, peer: String) -> Bool { local < peer }

    func handleFoundPeer(_ peerID: MCPeerID) {
        discovered[peerID.displayName] = peerID
        invitations.found(peerID)
        let lostAt = lostAt.removeValue(forKey: peerID)
        let away = lostAt.map { Date().timeIntervalSince($0) } ?? 0
        invite(peerID.displayName)
        Task {
            await checkLinks(for: peerID.displayName)
            // Gone from view for a while, which is what a suspended Hail looks
            // like from here. Its end of the link may not have survived.
            if let lostAt, away >= stuckAfter,
               (lastHeard[peerID] ?? .distantPast) < lostAt, isHeld(peerID) {
                suspect(peerID, because: "it was out of view")
            }
        }
    }

    func handleLostPeer(_ peerID: MCPeerID) {
        if discovered[peerID.displayName] == peerID { discovered[peerID.displayName] = nil }
        lostAt[peerID] = isHeld(peerID) ? Date() : nil
        takingOver.remove(peerID)
        invitations.lost(peerID, now: Date())
    }

    /// When a peer we still hold a link to went out of view.
    private var lostAt: [MCPeerID: Date] = [:]

    /// Peers whose turn it is to invite but that didn't, so this side does.
    private var takingOver: Set<MCPeerID> = []
    private var turnChecks: Set<MCPeerID> = []
    private var invitedUsAt: [MCPeerID: Date] = [:]
    /// How long the other side gets to invite first.
    private var turnTimeout: TimeInterval = 45

    /// For tests.
    func setTurnTimeout(_ seconds: TimeInterval) { turnTimeout = seconds }

    /// The other side may never invite: it can hold a link it doesn't know is
    /// dead, or not see this device. Then invite from here. Both sides inviting
    /// at once is what fails, so not before it has had time, and not if it has
    /// invited lately.
    private func inviteIfTheyDont(_ peerID: MCPeerID) {
        guard turnChecks.insert(peerID).inserted else { return }
        let wait = turnTimeout
        Task { [weak self] in
            try? await Task.sleep(nanoseconds: UInt64(wait * 1_000_000_000))
            await self?.takeOverInviting(peerID)
        }
    }

    private func takeOverInviting(_ peerID: MCPeerID) {
        turnChecks.remove(peerID)
        let name = peerID.displayName
        guard !stopped, discovered[name] == peerID, peers[name] == nil else { return }
        if let invitedAt = invitedUsAt[peerID], Date().timeIntervalSince(invitedAt) < turnTimeout {
            inviteIfTheyDont(peerID)
            return
        }
        logger.info("\(peerID.logName) hasn't invited us, inviting it")
        takingOver.insert(peerID)
        invite(name)
    }

    /// Every way out says why, because a peer that is never invited otherwise
    /// leaves nothing in the log.
    private func invite(_ name: String) {
        guard name != localPeerID.displayName else { return }
        guard let peerID = discovered[name] else {
            logger.info("Not inviting \(name): not in range")
            return
        }
        guard let session, let browser else {
            logger.info("Not inviting \(peerID.logName): discovery is off")
            return
        }
        guard peers[name] == nil else {
            let held = links.ids(for: name).map { link in
                let quiet = lastHeard[link].map { "\(Int(Date().timeIntervalSince($0))) s" } ?? "always"
                let listed = session.isConnected(link)
                return "\(link.logName) \(listed ? "connected" : "not connected"), quiet \(quiet)"
            }
            logger.info("Not inviting \(peerID.logName): already linked (\(held.joined(separator: "; ")))")
            return
        }
        guard takingOver.contains(peerID)
                || Self.shouldInvite(local: localPeerID.displayName, peer: name) else {
            logger.info("Not inviting \(peerID.logName): its turn to invite us")
            inviteIfTheyDont(peerID)
            return
        }
        guard !isHeldOff(peerID) else {
            logger.info("Not inviting \(peerID.logName) yet: the session got stuck connecting to it")
            return
        }
        switch invitations.next(peerID, now: Date()) {
        case .invite:
            guard !session.isConnected(peerID) else {
                listedWithoutLink(peerID)
                return
            }
            logger.info("Inviting \(peerID.logName)")
            session.invite(peerID, from: browser, timeout: NearbyInvitations<MCPeerID>.timeout) {
                [weak self] in Task { await self?.listedWithoutLink(peerID) }
            }
            // A second more than `inFlight`, so that it has passed by then.
            let wait = NearbyInvitations<MCPeerID>.inFlight + 1
            Task { [weak self] in
                try? await Task.sleep(nanoseconds: UInt64(wait * 1_000_000_000))
                await self?.checkInvitation(to: peerID)
            }
        case .wait(let seconds):
            logger.info("Not inviting \(peerID.logName) yet: next try in \(Int(seconds.rounded(.up))) s")
            Task { [weak self] in
                try? await Task.sleep(nanoseconds: UInt64(seconds * 1_000_000_000))
                await self?.invite(name)
            }
        case .alreadyWaiting:
            logger.info("Not inviting \(peerID.logName) yet: a try is already scheduled")
        }
    }

    /// Not invited, because the session lists the peer as connected. Its connect
    /// may be on the way. If not, this is a dead entry.
    private func listedWithoutLink(_ peerID: MCPeerID) {
        logger.info("Not inviting \(peerID.logName): the session lists it as connected")
        invitations.connected(peerID)
        guard !links.contains(peerID, name: peerID.displayName) else { return }
        suspect(peerID, because: "it has no link here", now: false)
    }

    /// An invitation whose outcome never came counts as failed. Without this
    /// nothing would invite the peer again until it was next found.
    private func checkInvitation(to peerID: MCPeerID) async {
        guard invitations.isOverdue(peerID, now: Date()) else { return }
        _ = await refreshConnected()
        guard let session, invitations.isOverdue(peerID, now: Date()) else { return }
        // A link can work without ever being reported as connected.
        guard !session.isConnected(peerID),
              !links.contains(peerID, name: peerID.displayName) else {
            invitations.connected(peerID)
            return
        }
        logger.info("No answer from \(peerID.logName), trying again")
        session.run("cancelConnectPeer") { $0.cancelConnectPeer(peerID) }
        settingUp[peerID] = nil
        guard discovered[peerID.displayName] == peerID else {
            invitations.connected(peerID)  // out of range: forget it
            return
        }
        invitations.ended(peerID, now: Date())
        invite(peerID.displayName)
    }

    /// Called by SessionHandler when data arrives from a peer.
    func handleDataReceived(_ data: Data, from peerID: MCPeerID, on source: MCSession? = nil) {
        guard isCurrent(source) else { return }
        let name = peerID.displayName
        // Data registers a peer that never connects. It only proves the link
        // one way: if a send then fails, `handleSendFailed` drops the peer.
        if !links.contains(peerID, name: name) {
            if holdIfSettingUp(data, from: peerID) { return }
            guard links.canJoinFromData(peerID) else { return }
            logger.info("MPC data from \(name) before any connect")
            register(peerID)
        }
        lastHeard[peerID] = Date()
        deliver(data, from: peerID)
    }

    private func deliver(_ data: Data, from peerID: MCPeerID) {
        guard let peer = peers[peerID.displayName] else {
            logger.warning("Received data from unknown MPC peer: \(peerID.displayName)")
            return
        }
        traffic.addReceived(data.count)
        peer.processIncoming(data)
    }

    // MARK: - Status

    /// Settle the parent's state on what is actually reachable.
    ///
    /// Mirrors `BLEInterface.recomputeState()` and
    /// `AutoInterface.recomputeState()`: running and alone is `.connecting`,
    /// running with at least one peer is `.connected`. Called on every peer
    /// arrival and departure, so the state is escapable in both directions —
    /// the property the old absorbing-`.connecting` bug lacked.
    private func recomputeState() {
        let settled: InterfaceState = peers.isEmpty ? .connecting : .connected
        guard settled != state else { return }
        state = settled
        delegateRef?.delegate?.interface(id: id, didChangeState: settled)
    }

    /// Number of currently connected peers.
    public var peerCount: Int { peers.count }

    /// Display names of connected peers.
    public var connectedPeerNames: [String] { Array(peers.keys) }

    // MARK: - Internal Accessors (for SessionHandler)

    /// The session to join `peerID` to, or nil to turn its invitation down.
    ///
    /// Can take a few seconds. The inviter waits up to 30, and an answer then
    /// beats turning it down and having it ask again.
    func sessionForInvitation(from peerID: MCPeerID) async -> NearbySession? {
        invitedUsAt[peerID] = Date()
        takingOver.remove(peerID)
        guard !isHeldOff(peerID) else {
            logger.info("Declined MPC invitation from \(peerID.logName): the session got stuck connecting to it")
            return nil
        }
        _ = await refreshConnected()
        if let session, session.isConnected(peerID) {
            suspect(peerID, because: "it lost its end and invites us")
            if session === self.session {
                try? await Task.sleep(nanoseconds: UInt64((firstLook * 1.2) * 1_000_000_000))
            }
            // A new session, or the dead link has dropped by itself meanwhile.
            _ = await refreshConnected()
            guard self.session?.isConnected(peerID) != true else {
                logger.info("Declined MPC invitation from \(peerID.logName): still connected here, new session has to wait")
                return nil
            }
        }
        guard let session, links.shouldAccept(
            from: peerID.displayName,
            localName: localPeerID.displayName,
            connected: session.connectedPeers.count
        ) else {
            logger.info("Declined MPC invitation from \(peerID.logName)")
            return nil
        }
        logger.info("Accepting MPC invitation from \(peerID.logName)")
        return session
    }

    // MARK: - Links in doubt

    /// Links the session lists as connected but that may be dead, and since
    /// when. Data from one clears it.
    ///
    /// The framework can go on listing a dead link for minutes, and can't drop
    /// a single connected peer, so the whole session has to go (#239 is why
    /// that is rare). It interrupts every peer for a few seconds. Someone who
    /// copies a peer's ID could reset idle links this way; they relink.
    private var suspects: [MCPeerID: Date] = [:]
    /// The next check, if one is waiting. An earlier one replaces it.
    private var suspectCheck: (number: Int, due: Date)?
    private var suspectCheckCount = 0
    private var sessionReplacedAt = Date.distantPast

    /// Whether to replace the session now. Never during a transfer, and at most
    /// once a minute.
    ///
    /// - Parameters:
    ///   - quietFor: How long since any link carried data to us.
    ///   - bytesPerSecond: What all links carried lately, if it was measured.
    ///     Announces and the like don't count as a transfer: with five peers
    ///     they came to 6.6 kB a second after a return (22 Dec 2026).
    static func shouldReplaceSession(
        quietFor: TimeInterval, stuckAfter: TimeInterval, bytesPerSecond: Double?, sinceLast: TimeInterval
    ) -> Bool {
        guard sinceLast >= 60 else { return false }
        if let bytesPerSecond { return bytesPerSecond < 16 * 1024 }
        return quietFor >= stuckAfter
    }

    private func isHeld(_ peerID: MCPeerID) -> Bool {
        links.contains(peerID, name: peerID.displayName)
            || session?.isConnected(peerID) == true
    }

    /// How long a first look at the traffic takes, and the time between later
    /// ones. The first is short: someone is waiting for the link.
    private var firstLook: TimeInterval { min(3, stuckAfter) }
    private var laterLooks: TimeInterval { min(10, stuckAfter) }

    /// `now: false` gives the link time to show it is alive.
    private func suspect(_ peerID: MCPeerID, because reason: String, now: Bool = true) {
        logger.info("Link to \(peerID.logName) is in doubt: \(reason)")
        if suspects[peerID] == nil { suspects[peerID] = Date() }
        if now { checkSuspects(bytesPerSecond: nil) }
        scheduleSuspectCheck(after: now ? firstLook : stuckAfter)
    }

    private func checkSuspects(bytesPerSecond: Double?) {
        for (peerID, since) in suspects {
            let listed = session?.isConnected(peerID) == true
            if listed, (lastHeard[peerID] ?? .distantPast) <= since { continue }
            suspects[peerID] = nil
            // Gone by itself, and nothing else would invite it again.
            let name = peerID.displayName
            if !listed, peers[name] == nil, discovered[name] == peerID { invite(name) }
        }
        guard !stopped, !suspects.isEmpty else { return }
        let now = Date()
        let quiet = now.timeIntervalSince(lastHeard.values.max() ?? .distantPast)
        if bytesPerSecond == nil, session?.paused(since: now.addingTimeInterval(-stuckAfter)) == true {
            logger.info("Keeping the session for now: it was held up, so quiet links say little")
            return
        }
        let sinceLast = now.timeIntervalSince(sessionReplacedAt)
        guard Self.shouldReplaceSession(quietFor: quiet, stuckAfter: stuckAfter,
                                        bytesPerSecond: bytesPerSecond, sinceLast: sinceLast) else {
            let traffic = bytesPerSecond.map { "links carry \(Int($0)) bytes a second" }
                ?? "checking whether a transfer is running"
            logger.info("Keeping the session for now: \(sinceLast < 60 ? "replaced under a minute ago" : traffic)")
            return
        }
        logger.info("Starting a new session: \(suspects.keys.map(\.logName).joined(separator: ", ")) may be dead")
        sessionReplacedAt = now
        replaceSession()
    }

    private func scheduleSuspectCheck(after wait: TimeInterval) {
        guard !stopped, !suspects.isEmpty else { return }
        let due = Date().addingTimeInterval(wait)
        if let waiting = suspectCheck, waiting.due <= due { return }
        suspectCheckCount += 1
        let number = suspectCheckCount
        suspectCheck = (number, due)
        let before = traffic.sent &+ traffic.received
        let start = Date()
        Task { [weak self] in
            try? await Task.sleep(nanoseconds: UInt64(wait * 1_000_000_000))
            await self?.finishSuspectCheck(number, bytesBefore: before, from: start, over: wait)
        }
    }

    private func finishSuspectCheck(_ number: Int, bytesBefore: UInt64, from start: Date, over wait: TimeInterval) async {
        guard suspectCheck?.number == number else { return }
        suspectCheck = nil
        let bytes = (traffic.sent &+ traffic.received) &- bytesBefore
        guard await refreshConnected(), session?.paused(since: start) != true else {
            // Sends stood still, so a transfer looks idle. Measure again.
            scheduleSuspectCheck(after: firstLook)
            return
        }
        checkSuspects(bytesPerSecond: Double(bytes) / wait)
        scheduleSuspectCheck(after: laterLooks)
    }

    /// When each link last connected or carried data to us.
    private var lastHeard: [MCPeerID: Date] = [:]

    private func isCurrent(_ source: MCSession?) -> Bool {
        source == nil || source === session?.session
    }

    /// Close the session and open another. Discovery keeps running, and every
    /// peer in range is invited again.
    private func replaceSession() {
        guard let sessionHandler else { return }
        let old = session
        old?.close(keeping: sessionHandler)
        openSession(sessionHandler)
        if let old { session?.wait(for: old) }
        invitations.removeAll()
        settingUp.removeAll()
        suspects.removeAll()
        lostAt.removeAll()
        for link in links.all { handlePeerDisconnected(link) }
        // Those we had invited but that hadn't joined yet.
        for name in discovered.keys { invite(name) }
    }

    /// A call into the session hasn't returned, so nothing sent or asked
    /// through it does either. Leave it behind and open another.
    ///
    /// Each one left behind stays in memory until its call returns (#239). The
    /// more there are, the longer until the next, up to about half an hour, and
    /// none beyond `maxLeftBehind`.
    private func sessionIsStuck(_ stuck: NearbySession) async {
        guard !stopped, stuck === session, stuck.isStuck else { return }
        leftBehind.removeAll { $0.session?.hasDisconnected != false }
        let due = lastStuckAt.addingTimeInterval(Self.waitAfterStuck(leftBehind: leftBehind.count))
        let wait = leftBehind.count >= Self.maxLeftBehind ? 60 : due.timeIntervalSinceNow
        if wait > 0 {
            if !toldAboutWait {
                logger.info("The session is stuck, and \(leftBehind.count) before it still are. Waiting before opening another")
            }
            toldAboutWait = true
            // Looks again at least once a minute: one may have come back.
            try? await Task.sleep(nanoseconds: UInt64(min(wait, 60) * 1_000_000_000))
            return await sessionIsStuck(stuck)
        }
        toldAboutWait = false
        logger.info("Starting a new session: this one is stuck")
        for peerID in settingUp.keys { holdOff(peerID) }
        leftBehind.append(LeftBehind(session: stuck))
        lastStuckAt = Date()
        sessionReplacedAt = Date()
        replaceSession()
    }

    /// Stuck sessions that haven't come back yet. The stuck call itself keeps
    /// one alive; this must not, or it would never be freed.
    private var leftBehind: [LeftBehind] = []
    private struct LeftBehind { weak var session: NearbySession? }
    private var lastStuckAt = Date.distantPast
    private var toldAboutWait = false
    static let maxLeftBehind = 8
    /// 1 minute after the first, then 2, 4 and so on.
    static func waitAfterStuck(leftBehind: Int) -> TimeInterval {
        TimeInterval(60 << min(max(leftBehind - 1, 0), 5))
    }

    /// Peers that were being set up when a session got stuck. They most likely
    /// caused it, so they get no invitation from here and none accepted for 2
    /// minutes, then 4 and so on, until they connect.
    private var heldOff: [MCPeerID: (until: Date, times: Int)] = [:]

    private func isHeldOff(_ peerID: MCPeerID) -> Bool {
        heldOff[peerID].map { $0.until > Date() } ?? false
    }

    private func holdOff(_ peerID: MCPeerID) {
        let times = (heldOff[peerID]?.times ?? 0) + 1
        let wait = TimeInterval(120 << min(times - 1, 4))
        heldOff[peerID] = (Date().addingTimeInterval(wait), times)
        logger.info("Leaving \(peerID.logName) alone for \(Int(wait)) s: the session got stuck connecting to it")
        Task { [weak self] in
            try? await Task.sleep(nanoseconds: UInt64((wait + 1) * 1_000_000_000))
            await self?.invite(peerID.displayName)
        }
    }

    /// Report an error through the delegate.
    func reportError(_ error: Error) {
        delegateRef?.delegate?.interface(id: id, didFailWithError: error)
    }

    /// Handle advertiser failure — transition to disconnected if not already browsing successfully.
    func handleAdvertiserFailed(_ error: Error) {
        logger.error("MPC advertiser failed, restarting: \(error.localizedDescription)")
        delegateRef?.delegate?.interface(id: id, didFailWithError: error)
        restartAfterFailure()
    }

    /// Handle browser failure — transition to disconnected if not already advertising successfully.
    func handleBrowserFailed(_ error: Error) {
        logger.error("MPC browser failed, restarting: \(error.localizedDescription)")
        delegateRef?.delegate?.interface(id: id, didFailWithError: error)
        restartAfterFailure()
    }

    /// Consecutive failed starts, for the restart backoff. Reset when a peer joins.
    private var failedStarts = 0
    private var restartPending = false

    /// Start discovery again after a backoff. Bonjour fails transiently
    /// (NSNetServicesErrorDomain -72000 seen on the iPad Pro, 12 Dec 2026),
    /// and a plain disconnect left the device deaf to every nearby peer until
    /// the app was relaunched. Advertiser and browser usually fail together;
    /// the flag makes that one restart, not two.
    ///
    /// The session stays. It isn't what failed, connected peers keep working
    /// on it, and replacing it here made a new one as often as every minute for
    /// as long as Bonjour kept failing (#239).
    private func restartAfterFailure() {
        guard !stopped else { return }
        stopDiscovery()
        guard !restartPending else { return }
        restartPending = true
        let delay = min(60, 5 << min(failedStarts, 4))
        failedStarts += 1
        Task { [weak self] in
            try? await Task.sleep(nanoseconds: UInt64(delay) * 1_000_000_000)
            await self?.finishRestart()
        }
    }

    private func finishRestart() {
        restartPending = false
        // Coming back to the front may have started it already.
        if browser == nil { restartDiscovery() }
    }

    /// Internal so a test can restart many times without the backoff.
    func restartDiscovery() {
        guard !stopped, let sessionHandler else { return }
        stopDiscovery()
        startDiscovery(sessionHandler)
    }

    /// For tests: which session is in use.
    var currentSession: MCSession? { session?.session }
}

// MARK: - SessionHandler

/// Bridges MCSession/MCNearbyServiceAdvertiser/MCNearbyServiceBrowser delegates
/// to the MPCInterface actor.
///
/// MCSession delegates must be NSObject subclasses and are called on arbitrary
/// dispatch queues. This handler passes events to the actor in order.
private final class SessionHandler: NSObject,
    MCSessionDelegate,
    MCNearbyServiceAdvertiserDelegate,
    MCNearbyServiceBrowserDelegate,
    @unchecked Sendable
{
    private weak var interface: MPCInterface?
    /// The session in use, told who is connected as soon as the framework says so.
    var session: NearbySession? {
        get { lock.withLock { _session } }
        set { lock.withLock { _session = newValue } }
    }
    private weak var _session: NearbySession?
    private let lock = NSLock()
    private let logger = MPCLog(category: "MPCSessionHandler")

    private enum Event {
        case connected(MCPeerID, MCSession), connecting(MCPeerID, MCSession)
        case notConnected(MCPeerID, MCSession), data(Data, MCPeerID, MCSession)
        case found(MCPeerID), lost(MCPeerID)
    }
    private let events: NearbyEventQueue<Event>

    init(interface: MPCInterface) {
        self.interface = interface
        events = NearbyEventQueue { [weak interface] event in
            guard let interface else { return }
            switch event {
            case .connected(let peerID, let session):
                await interface.handlePeerConnected(peerID, on: session)
            case .connecting(let peerID, let session):
                await interface.handlePeerConnecting(peerID, on: session)
            case .notConnected(let peerID, let session):
                await interface.handlePeerDisconnected(peerID, on: session)
            case .data(let data, let peerID, let session):
                await interface.handleDataReceived(data, from: peerID, on: session)
            case .found(let peerID): await interface.handleFoundPeer(peerID)
            case .lost(let peerID): await interface.handleLostPeer(peerID)
            }
        }
    }

    // MARK: - MCSessionDelegate

    func session(
        _ session: MCSession,
        peer peerID: MCPeerID,
        didChange state: MCSessionState
    ) {
        if let current = self.session, current.session === session {
            current.peerChanged(peerID, connected: state == .connected)
        }
        switch state {
        case .connected:
            logger.info("MCSession peer connected: \(peerID.logName)")
            events.add(.connected(peerID, session))

        case .notConnected:
            logger.info("MCSession peer disconnected: \(peerID.logName)")
            events.add(.notConnected(peerID, session))

        case .connecting:
            logger.debug("MCSession peer connecting: \(peerID.logName)")
            events.add(.connecting(peerID, session))

        @unknown default:
            logger.warning("MCSession unknown state for \(peerID.displayName)")
        }
    }

    func session(
        _ session: MCSession,
        didReceive data: Data,
        fromPeer peerID: MCPeerID
    ) {
        events.add(.data(data, peerID, session))
    }

    func session(
        _ session: MCSession,
        didReceive stream: InputStream,
        withName streamName: String,
        fromPeer peerID: MCPeerID
    ) {
        // Not used — Reticulum uses message-based transport
        stream.close()
    }

    func session(
        _ session: MCSession,
        didStartReceivingResourceWithName resourceName: String,
        fromPeer peerID: MCPeerID,
        with progress: Progress
    ) {
        // Not used
    }

    func session(
        _ session: MCSession,
        didFinishReceivingResourceWithName resourceName: String,
        fromPeer peerID: MCPeerID,
        at localURL: URL?,
        withError error: Error?
    ) {
        // Not used
    }

    // MARK: - MCNearbyServiceAdvertiserDelegate

    func advertiser(
        _ advertiser: MCNearbyServiceAdvertiser,
        didReceiveInvitationFromPeer peerID: MCPeerID,
        withContext context: Data?,
        invitationHandler: @escaping (Bool, MCSession?) -> Void
    ) {
        // Strangers are welcome: this is a mesh, and Reticulum checks each
        // message. What is refused is a full session or a name already in use.
        guard let interface = interface else {
            invitationHandler(false, nil)
            return
        }

        Task {
            let session = await interface.sessionForInvitation(from: peerID)
            guard let session else {
                invitationHandler(false, nil)
                return
            }
            session.accept(peerID, invitationHandler)
        }
    }

    func advertiser(
        _ advertiser: MCNearbyServiceAdvertiser,
        didNotStartAdvertisingPeer error: Error
    ) {
        logger.error("MPC advertiser failed: \(error.localizedDescription)")
        guard let interface = interface else { return }
        Task {
            await interface.handleAdvertiserFailed(error)
        }
    }

    // MARK: - MCNearbyServiceBrowserDelegate

    func browser(
        _ browser: MCNearbyServiceBrowser,
        foundPeer peerID: MCPeerID,
        withDiscoveryInfo info: [String: String]?
    ) {
        logger.info("MPC browser found peer: \(peerID.displayName)")
        events.add(.found(peerID))
    }

    func browser(
        _ browser: MCNearbyServiceBrowser,
        lostPeer peerID: MCPeerID
    ) {
        logger.info("MPC browser lost peer: \(peerID.displayName)")
        // MCSession state change handles actual disconnect
        events.add(.lost(peerID))
    }

    func browser(
        _ browser: MCNearbyServiceBrowser,
        didNotStartBrowsingForPeers error: Error
    ) {
        logger.error("MPC browser failed: \(error.localizedDescription)")
        guard let interface = interface else { return }
        Task {
            await interface.handleBrowserFailed(error)
        }
    }
}

private extension MCPeerID {
    /// The name, and a tag that tells apart two peer IDs using it.
    var logName: String {
        displayName + "#" + String(UInt16(truncatingIfNeeded: hash), radix: 16)
    }
}

// MARK: - MPCLog

/// os_log plus an optional hook, so the app can keep Multipeer events in a
/// file it can read back off a device without a console attached.
public struct MPCLog: Sendable {
    /// Every line, prefixed "[MPC]". Set once at start-up.
    nonisolated(unsafe) public static var hook: (@Sendable (String) -> Void)?
    private let logger: Logger
    private let category: String
    init(category: String) {
        self.category = category
        logger = Logger(subsystem: "net.reticulum", category: category)
    }
    private func out(_ type: OSLogType, _ message: String) {
        logger.log(level: type, "\(message, privacy: .public)")
        Self.hook?("[MPC] \(message)")
    }
    func info(_ m: String) { out(.info, m) }
    func debug(_ m: String) { out(.debug, m) }
    func warning(_ m: String) { out(.default, m) }
    func error(_ m: String) { out(.error, m) }
}

// MARK: - WeakMPCDelegate

private final class WeakMPCDelegate: @unchecked Sendable {
    weak var delegate: InterfaceDelegate?

    init(_ delegate: InterfaceDelegate) {
        self.delegate = delegate
    }
}

// MARK: - CustomStringConvertible

extension MPCInterface: CustomStringConvertible {
    nonisolated public var description: String {
        "MPCInterface<\(id)>"
    }
}

#endif
