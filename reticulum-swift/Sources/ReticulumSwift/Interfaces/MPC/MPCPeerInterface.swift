// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  MPCPeerInterface.swift
//  ReticulumSwift
//
//  Per-peer sub-interface for Multipeer Connectivity sessions.
//  Each connected MPC peer gets its own MPCPeerInterface instance
//  registered with Transport for individual packet routing.
//

#if canImport(MultipeerConnectivity)
import Foundation
import MultipeerConnectivity
import OSLog

// MARK: - MPCPeerInterface

/// A sub-interface representing a single connected Multipeer Connectivity peer.
///
/// MPCInterface spawns one of these for each peer that joins the MCSession.
/// Each peer interface is registered with ReticulumTransport independently,
/// allowing the transport layer to route packets to specific peers.
///
/// MPC preserves message boundaries — no framing is needed.
public actor MPCPeerInterface: @preconcurrency NetworkInterface {

    // MARK: - Properties

    /// Unique identifier: "mpc-<parentId>-<peerDisplayName>"
    public let id: String

    /// Interface configuration
    public let config: InterfaceConfig

    /// Multipeer Connectivity takes messages of any practical size and splits
    /// them itself. As large as over TCP to the Hail Network: a large file's
    /// speed is set by parts per round trip. Links agree on the smaller of the
    /// two ends, so an older Hail still gets 1196.
    public static let hwMTU = 16384
    public var hwMtu: Int { Self.hwMTU }

    /// Current state
    public private(set) var state: InterfaceState = .connected

    /// The peer's links, newest first. Normally one. Two while a relaunched
    /// peer's old link hasn't dropped yet, or while someone else uses its name;
    /// both are sent to (see `NearbyPeerLinks`).
    nonisolated var links: [MCPeerID] {
        get { linksLock.withLock { _links } }
        set { linksLock.withLock { _links = newValue } }
    }
    private let linksLock = NSLock()
    nonisolated(unsafe) private var _links: [MCPeerID]

    /// The parent's MCSession for sending data. Let go on disconnect, so a
    /// child somebody still holds can't keep an old session alive (#239).
    private var session: NearbySession?

    /// The parent's byte counter, added to on a successful send.
    private let traffic: InterfaceByteCounter?

    /// Told which link a send failed on, so the parent can drop a dead one.
    private let onSendFailed: (@Sendable (MCPeerID) -> Void)?

    /// Delegate for receiving events
    nonisolated(unsafe) private var delegateRef: WeakMPCPeerDelegate?

    private let logger = Logger(subsystem: "net.reticulum", category: "MPCPeerInterface")

    // MARK: - Initialization

    /// Create a new MPC peer sub-interface.
    ///
    /// - Parameters:
    ///   - parentId: Parent MPCInterface's ID
    ///   - peerID: The MCPeerID of the connected peer
    ///   - session: The parent's MCSession used for sending
    ///   - onSendFailed: Called with each link a send failed on
    public init(
        parentId: String,
        peerID: MCPeerID,
        session: MCSession,
        traffic: InterfaceByteCounter? = nil,
        onSendFailed: (@Sendable (MCPeerID) -> Void)? = nil
    ) {
        self.init(parentId: parentId, peerID: peerID, nearby: NearbySession(session),
                  traffic: traffic, onSendFailed: onSendFailed)
    }

    init(
        parentId: String,
        peerID: MCPeerID,
        nearby session: NearbySession,
        traffic: InterfaceByteCounter?,
        onSendFailed: (@Sendable (MCPeerID) -> Void)?
    ) {
        self.onSendFailed = onSendFailed
        self.traffic = traffic
        self._links = [peerID]
        self.session = session
        let peerName = peerID.displayName
        self.id = "mpc-\(parentId)-\(peerName)"
        self.config = InterfaceConfig(
            id: "mpc-\(parentId)-\(peerName)",
            name: "MPCPeer[\(peerName)]",
            type: .multipeerConnectivity,
            enabled: true,
            mode: .full,
            host: peerName,
            port: 0
        )
    }

    // MARK: - NetworkInterface Protocol

    /// No-op — peers are already connected when spawned.
    public func connect() async throws {
        // Peers are connected upon creation
    }

    /// Mark peer as disconnected.
    public func disconnect() async {
        state = .disconnected
        session = nil
        delegateRef?.delegate?.interface(id: id, didChangeState: .disconnected)
    }

    /// Send raw packet data to this peer via MPC.
    ///
    /// MPC preserves message boundaries — no framing needed.
    ///
    /// - Parameter data: Raw Reticulum packet
    /// - Throws: InterfaceError if send fails
    public func send(_ data: Data) async throws {
        guard state == .connected, let session else {
            throw InterfaceError.notConnected
        }

        // One send per link: a single call naming a link that has just dropped
        // fails for all of them.
        let links = links
        let failures: [(link: MCPeerID, reason: String)]? = await withCheckedContinuation { done in
            // Queued before this gives way, so packets keep their order.
            session.perform("send", { session in
                links.compactMap { link in
                    do {
                        try session.send(data, toPeers: [link], with: .reliable)
                        return nil
                    } catch {
                        return (link, error.localizedDescription)
                    }
                }
            }, reply: { done.resume(returning: $0) })
        }
        // Not the fault of one link, so none is reported as failed.
        guard let failures else {
            throw InterfaceError.sendFailed(underlying: "the Nearby session closed or doesn't respond")
        }
        for failed in failures { onSendFailed?(failed.link) }
        let delivered = failures.count < links.count
        let failure = failures.last?.reason ?? "no link to this peer"
        guard delivered else {
            logger.error("Send to \(self.config.host, privacy: .public) failed: \(failure, privacy: .public)")
            throw InterfaceError.sendFailed(underlying: failure)
        }
        traffic?.addSent(data.count)
    }

    /// Set the delegate for receiving interface events.
    public func setDelegate(_ delegate: InterfaceDelegate) async {
        incomingLock.withLock {
            delegateRef = WeakMPCPeerDelegate(delegate)
            for data in early { delegate.interface(id: id, didReceivePacket: data) }
            early = []
        }
    }

    /// Packets that came before the delegate was set: registering with the
    /// transport takes a moment, and the peer can already be sending.
    nonisolated(unsafe) private var early: [Data] = []
    private let incomingLock = NSLock()
    /// How many early packets to keep.
    static var maxEarly: Int { 32 }

    // MARK: - Incoming Data

    /// Process an incoming packet routed from the parent MPCInterface.
    ///
    /// Called by the parent when data arrives from this peer.
    /// This is `nonisolated` so the parent can call it without await.
    ///
    /// - Parameter data: Raw received packet data
    nonisolated public func processIncoming(_ data: Data) {
        incomingLock.withLock {
            if let delegateRef {
                delegateRef.delegate?.interface(id: id, didReceivePacket: data)
            } else if early.count < Self.maxEarly {
                early.append(data)
            }
        }
    }
}

// MARK: - WeakMPCPeerDelegate

private final class WeakMPCPeerDelegate: @unchecked Sendable {
    weak var delegate: InterfaceDelegate?

    init(_ delegate: InterfaceDelegate) {
        self.delegate = delegate
    }
}

// MARK: - CustomStringConvertible

extension MPCPeerInterface: CustomStringConvertible {
    nonisolated public var description: String {
        "MPCPeerInterface<\(id)>"
    }
}

#endif
