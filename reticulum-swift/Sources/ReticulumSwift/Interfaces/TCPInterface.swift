// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  TCPInterface.swift
//  ReticulumSwift
//
//  Actor-based TCP interface with automatic reconnection.
//  Wraps FramedTransport with connection lifecycle management.
//

import Foundation
import os.log

private let logger = Logger(subsystem: "net.reticulum", category: "TCPInterface")

// MARK: - TCPInterface

/// Actor-based TCP interface with automatic reconnection.
///
/// TCPInterface wraps FramedTransport with connection lifecycle management,
/// exponential backoff reconnection, and delegate notifications. This is the
/// primary interface type for TCP relay connections.
///
/// Features:
/// - Automatic reconnection on disconnect with exponential backoff
/// - Never gives up reconnection attempts (unlimited retries)
/// - State notifications via delegate pattern
/// - Packet reception with HDLC framing handled automatically
/// - Thread-safe statistics tracking (bytes sent/received)
///
/// Example usage:
/// ```swift
/// let config = InterfaceConfig(
///     id: "relay1",
///     name: "Primary Relay",
///     type: .tcp,
///     enabled: true,
///     mode: .full,
///     host: "relay.example.com",
///     port: 4242
/// )
/// let interface = TCPInterface(config: config)
/// interface.delegate = myHandler
/// await interface.connect()
/// try await interface.send(packetData)
/// ```
public actor TCPInterface: @preconcurrency NetworkInterface {

    // MARK: - Properties

    /// Unique identifier for this interface
    public let id: String

    /// Configuration used to create this interface
    public let config: InterfaceConfig

    /// Interface mode controlling announce propagation
    public let mode: InterfaceMode

    /// Current connection state
    public private(set) var state: InterfaceState = .disconnected

    /// Hardware MTU — TCP has no practical limit, matches Python TCPInterface.HW_MTU
    public var hwMtu: Int { 262144 }

    /// Underlying framed transport
    private var transport: FramedTransport?

    /// Exponential backoff calculator for reconnection
    private let backoff: ExponentialBackoff

    /// Current reconnection task
    private var reconnectTask: Task<Void, Never>?

    /// Whether automatic reconnection is enabled
    private var autoReconnect: Bool = true

    /// Current reconnection attempt (0 when not reconnecting)
    private var reconnectAttempt: Int = 0

    /// Confirms a connection before crediting it as a recovery.
    ///
    /// See the comment on `handleTransportStateChange`'s `.connected` case
    /// for the failure this exists to close: a host that completes a TCP
    /// handshake and then immediately drops the socket used to reset
    /// `reconnectAttempt` to zero on the handshake alone, so every following
    /// `calculateDelay` was fed attempt zero forever and the backoff never
    /// grew. Cancelled by any subsequent disconnect, so a connection that
    /// does not survive this window never gets to reset the counter.
    private var stabilityTask: Task<Void, Never>?

    /// How long a connection has to hold before it is trusted enough to
    /// zero the backoff. A handful of seconds is long enough that a
    /// handshake-then-immediate-reset (the field case this fixes — a host
    /// on the other end of a stale TCP config) never qualifies, and short
    /// enough that a link which is actually fine resumes fast reconnects
    /// promptly on its next real drop.
    private static let stabilityWindow: Duration = .seconds(3)

    /// Optional outbound hook installed via `beginTunnelMode(send:)`.
    ///
    /// When non-nil, `send(_:)` skips the local `FramedTransport` and
    /// instead HDLC-frames the payload itself, then hands the framed
    /// bytes to this hook. Used by clients that own a separate
    /// transport channel (e.g. iOS Network Extension VPN tunnel) and
    /// need outbound traffic to flow through that channel rather than
    /// a duplicate `NWConnection` from this interface.
    private var outboundHook: (@Sendable (Data) async -> Void)?

    /// Total bytes sent through this interface
    public private(set) var bytesSent: UInt64 = 0

    /// Total bytes received through this interface
    public private(set) var bytesReceived: UInt64 = 0

    /// How many connections this interface has made. A server forgets a client
    /// when its connection dies, so a new number means it has to be told again.
    public private(set) var connectionCount = 0

    /// Whether the server turned a connection away between the last connection
    /// and this one. It was down then, so it may have forgotten its clients.
    public private(set) var serverWasDown = false
    private var refusedSinceConnection = false

    /// Bytes to put on every new connection ahead of anything else.
    private var connectionPreamble: (@Sendable () async -> Data?)?

    /// Description of the last connection error (for UI display).
    public private(set) var lastErrorDescription: String?

    // MARK: - Delegate

    /// Weak reference wrapper for delegate to work within actor
    private var delegateRef: WeakDelegate?

    /// Delegate for interface events.
    ///
    /// Set this before calling connect() to receive state change
    /// and packet notifications.
    public var delegate: InterfaceDelegate? {
        get { delegateRef?.delegate }
        set { delegateRef = newValue.map { WeakDelegate($0) } }
    }

    /// Set the delegate for receiving interface events.
    ///
    /// This method satisfies the NetworkInterface protocol requirement
    /// and is equivalent to setting the delegate property directly.
    ///
    /// - Parameter delegate: Delegate to receive events
    public func setDelegate(_ delegate: InterfaceDelegate) async {
        self.delegate = delegate
    }

    // MARK: - Initialization

    /// Create a new TCP interface.
    ///
    /// - Parameter config: Interface configuration (must be type .tcp)
    /// - Throws: InterfaceError.invalidConfig if config.type is not .tcp
    public init(config: InterfaceConfig) throws {
        guard config.type == .tcp else {
            throw InterfaceError.invalidConfig(reason: "TCPInterface requires config type .tcp, got \(config.type)")
        }

        self.id = config.id
        self.config = config
        self.mode = config.mode
        // Doubling all the way left a phone waiting over two minutes for a
        // server that had been down for two.
        self.backoff = ExponentialBackoff(doublingLimit: 16)
    }

    // MARK: - Connection Methods

    /// Connect to the remote endpoint.
    ///
    /// Starts the connection process. State transitions from disconnected
    /// to connecting, then to connected on success. If connection fails,
    /// automatic reconnection begins.
    public func connect() async throws {
        guard state == .disconnected else { return }

        autoReconnect = true
        await transitionState(to: .connecting)
        await setupTransport()
    }

    /// Disconnect from the remote endpoint.
    ///
    /// Stops any ongoing reconnection attempts and disconnects the transport.
    /// State transitions to disconnected.
    public func disconnect() async {
        autoReconnect = false

        // Cancel any ongoing reconnection
        reconnectTask?.cancel()
        reconnectTask = nil
        reconnectAttempt = 0
        stabilityTask?.cancel()
        stabilityTask = nil

        // Disconnect transport
        transport?.disconnect()
        transport = nil

        state = .disconnected
        notifyStateChange()
    }

    /// Send data through the interface.
    ///
    /// - Parameter data: Raw packet data to send (will be HDLC framed)
    /// - Throws: InterfaceError.notConnected if not in connected state
    /// - Throws: InterfaceError.sendFailed if transmission fails
    public func send(_ data: Data) async throws {
        // Tunnel-mode short-circuit: if a host (e.g. iOS Network
        // Extension manager) has installed an outbound hook, HDLC-frame
        // the payload here and hand it off — the local NWConnection is
        // bypassed entirely. State is forced to `.connected` while in
        // tunnel mode so this branch can run even though the local
        // FramedTransport is torn down.
        if let hook = outboundHook {
            let framed = HDLC.frame(data)
            await hook(framed)
            updateBytesSent(data.count)
            return
        }

        guard state == .connected, let transport = transport else {
            throw InterfaceError.notConnected
        }

        try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
            transport.send(data) { [weak self] error in
                if let error = error {
                    continuation.resume(throwing: InterfaceError.sendFailed(underlying: error.localizedDescription))
                } else {
                    Task { [weak self] in
                        await self?.updateBytesSent(data.count)
                    }
                    continuation.resume()
                }
            }
        }
    }

    /// Send something first on every connection, before the interface reports
    /// `.connected` and anyone else can send on it.
    ///
    /// Tunnel synthesis needs this: a node files an announce under a tunnel
    /// only if the tunnel was named before the announce arrived.
    public func setConnectionPreamble(_ make: (@Sendable () async -> Data?)?) {
        connectionPreamble = make
    }

    // MARK: - Tunnel Mode

    /// Route outbound traffic through an external channel (e.g. an iOS
    /// Network Extension packet tunnel) instead of this interface's own
    /// `NWConnection`.
    ///
    /// Tears down any existing local transport, cancels reconnection,
    /// installs `hook` as the outbound sink, and forces `state` to
    /// `.connected` so the upstream Reticulum router treats the
    /// interface as available for routing. Frames passed to `hook` are
    /// already HDLC-framed.
    ///
    /// Reverse with `endTunnelMode()`.
    ///
    /// - Parameter hook: Closure that receives HDLC-framed bytes ready
    ///   for the wire (e.g. forwards to a VPN extension via
    ///   `sendProviderMessage`).
    public func beginTunnelMode(send hook: @escaping @Sendable (Data) async -> Void) async {
        autoReconnect = false
        reconnectTask?.cancel()
        reconnectTask = nil
        reconnectAttempt = 0
        stabilityTask?.cancel()
        stabilityTask = nil

        transport?.disconnect()
        transport = nil

        outboundHook = hook
        let wasConnected = state == .connected
        state = .connected
        if !wasConnected {
            notifyStateChange()
        }
    }

    /// Exit tunnel mode and resume normal local-connection management.
    ///
    /// Removes the outbound hook, marks the interface disconnected, and
    /// re-runs `setupTransport()` so the local `FramedTransport`
    /// reconnects to the configured host. Call when the tunnel is
    /// turned off so this interface owns its own socket again.
    ///
    /// Idempotent: a no-op when `beginTunnelMode(send:)` was never
    /// called. Without this guard, a caller that fires `endTunnelMode`
    /// unconditionally on a startup notification (e.g. iOS's initial
    /// `.invalid` VPN status emitted on every cold start regardless
    /// of user preference) would tear down a working local transport
    /// it never put into tunnel mode — see the matching Columba-iOS
    /// guard `isTunnelModeActive` in `AppServices.applyTunnelModeToInterfaces`
    /// which exists because this method wasn't idempotent. Pinning the
    /// idempotency contract here removes the need for that
    /// downstream-caller workaround.
    public func endTunnelMode() async {
        guard outboundHook != nil else {
            return
        }
        outboundHook = nil
        autoReconnect = true
        // Match the lifecycle a normal cold `connect()` produces:
        // `.disconnected` → `.connecting` → (eventually `.connected`
        // via the transport's state callback). Without the
        // `.connecting` notification, a delegate that key off
        // intermediate state would see the interface flip straight
        // from disconnected to connected and miss any "connection in
        // progress" UI / routing prep.
        await transitionState(to: .disconnected)
        await transitionState(to: .connecting)
        await setupTransport()
    }

    // MARK: - Private Methods

    /// Set up the framed transport and wire callbacks.
    private func setupTransport() async {
        let newTransport = FramedTransport(host: config.host, port: config.port)

        // Wire state change callback
        newTransport.onStateChange = { [weak self] transportState in
            Task { [weak self] in
                await self?.handleTransportStateChange(transportState)
            }
        }

        // Wire data received callback
        newTransport.onDataReceived = { [weak self] data in
            Task { [weak self] in
                await self?.handleDataReceived(data)
            }
        }

        self.transport = newTransport

        // Start connection
        newTransport.connect()
    }

    /// Handle transport state changes.
    private func handleTransportStateChange(_ transportState: TransportState) async {
        switch transportState {
        case .disconnected:
            // Record the drop BEFORE asking for a reconnect.
            //
            // `startReconnectLoop` returns early when a loop from an earlier
            // drop is still sleeping out its backoff, and it is the only thing
            // that moved the state — so a socket that came up and died again
            // inside one backoff window left this interface reading `.connected`
            // over a dead transport. That is a green row and a green Live
            // Activity above a link that can carry nothing, which is the exact
            // class of lie this app keeps having to fix.
            //
            // Transitioning here makes the state honest whether or not a loop
            // is already running, and `transitionState` is a no-op when the
            // state has not actually changed.
            // A pending stability check is for the connection that just
            // ended — crediting it now would be crediting a drop.
            stabilityTask?.cancel()
            stabilityTask = nil

            if state == .connected || state == .connecting {
                await transitionState(to: .reconnecting(attempt: max(1, reconnectAttempt)))
                await startReconnectLoop()
            }

        case .connecting:
            // Already in connecting state from our side
            break

        case .connected:
            // The handshake succeeded, but that alone is not proof of a
            // usable link — see `stabilityTask`. `reconnectAttempt` is left
            // exactly where it is until `markConnectionStable()` confirms
            // this one actually held.
            let connected = transport
            if let preamble = await connectionPreamble?() {
                // The connection can drop or be replaced while the preamble is
                // made. Whoever replaced it reports its own `.connected`.
                guard let connected, transport === connected,
                      connected.state == .connected else { return }
                connected.send(preamble) { _ in }
            }
            lastErrorDescription = nil
            connectionCount += 1
            serverWasDown = refusedSinceConnection
            refusedSinceConnection = false
            await transitionState(to: .connected)
            stabilityTask?.cancel()
            stabilityTask = Task { [weak self] in
                try? await Task.sleep(for: Self.stabilityWindow)
                guard !Task.isCancelled else { return }
                await self?.markConnectionStable()
            }

        case .failed(let error):
            // Capture error description for UI display
            lastErrorDescription = error.localizedDescription
            if case TransportError.connectionRefused = error { refusedSinceConnection = true }
            // Connection failed - notify delegate and start reconnection
            notifyError(error)
            await startReconnectLoop()
        }
    }

    /// Handle received data from transport.
    private func handleDataReceived(_ data: Data) {
        // The hex is made inside the log call, which skips it when the line isn't kept.
        logger.debug("handleDataReceived: \(data.count, privacy: .public) bytes: \(data.prefix(20).map { String(format: "%02x", $0) }.joined(), privacy: .public)")

        bytesReceived += UInt64(data.count)
        notifyPacketReceived(data)
    }

    /// Update bytes sent counter.
    private func updateBytesSent(_ count: Int) {
        bytesSent += UInt64(count)
    }

    /// Transition to a new state and notify delegate.
    private func transitionState(to newState: InterfaceState) async {
        guard state != newState else { return }
        state = newState
        notifyStateChange()
    }

    // MARK: - Reconnection Logic

    /// Start the reconnection loop.
    ///
    /// This runs until reconnection succeeds or disconnect() is called.
    /// Never gives up - unlimited retries per CONTEXT.md requirement.
    private func startReconnectLoop() async {
        guard autoReconnect else { return }
        guard reconnectTask == nil else { return } // Already reconnecting

        // Only seed 1 for a genuinely fresh sequence. The loop exits (and
        // clears `reconnectTask`, satisfying the guard above) the instant it
        // sees `.connected`, which — per `stabilityTask` — is not yet proof
        // of a real recovery; a caller reaching here with `reconnectAttempt`
        // already above zero is the backoff continuing after a connection
        // that did not hold, and resetting to 1 here would be the same bug
        // moved one function over.
        if reconnectAttempt == 0 { reconnectAttempt = 1 }
        await transitionState(to: .reconnecting(attempt: reconnectAttempt))

        reconnectTask = Task { [weak self] in
            guard let self = self else { return }

            while !Task.isCancelled {
                let attempt = await self.getReconnectAttempt()
                let delay = await self.calculateDelay(forAttempt: attempt)

                // Wait before attempting
                do {
                    try await Task.sleep(nanoseconds: UInt64(delay * 1_000_000_000))
                } catch {
                    // Task cancelled
                    return
                }

                // Check if cancelled during sleep
                if Task.isCancelled { return }

                // Recovered on its own while we were waiting out the backoff.
                //
                // BOTH the interface's state and the transport's own, because
                // the interface's is a cached copy updated by a callback and
                // the whole failure mode this loop exists for is a callback
                // that did not arrive. Trusting the cache alone would trade the
                // old bug — tearing down a working socket — for a worse one:
                // exiting the loop over a dead socket the interface merely
                // believes is alive, with nothing left to retry it.
                if await self.isGenuinelyConnected() {
                    await self.clearReconnectTask()
                    return
                }

                // Attempt reconnection
                await self.attemptReconnect()

                // Check if we connected successfully
                let currentState = await self.state
                if currentState == .connected {
                    await self.clearReconnectTask()
                    return // Success!
                }

                // Increment attempt and continue
                await self.incrementReconnectAttempt()
            }
        }
    }

    /// Get current reconnection attempt number.
    private func getReconnectAttempt() -> Int {
        return reconnectAttempt
    }

    /// Calculate delay for a given attempt.
    private func calculateDelay(forAttempt attempt: Int) -> TimeInterval {
        return backoff.nextDelay(attempt: attempt - 1) // Backoff uses 0-based attempts
    }

    /// Attempt a single reconnection — unless one is no longer wanted.
    ///
    /// THE OLD VERSION TORE THE SOCKET DOWN BEFORE ASKING WHETHER IT NEEDED TO.
    /// `startReconnectLoop` sleeps out a backoff delay before calling this, and
    /// a TCP link that dropped momentarily can come back on its own inside that
    /// window — at which point `handleTransportStateChange(.connected)` has
    /// already put the interface back to `.connected`. Arriving here regardless
    /// and calling `transport?.disconnect()` unconditionally then destroyed a
    /// working socket to build a replacement, which is what produced the
    /// once-a-minute `reconnecting(attempt: 1)` / `reconnecting(attempt: 2)` /
    /// `connected` cycle in the field logs.
    ///
    /// That cycle is not free. Every recovery raises a connected edge, and the
    /// node announces on one — so a link doing this hourly put a fresh announce
    /// on EVERY interface roughly once a minute, including any LoRa radio
    /// attached at the same time, where it is airtime other people share. One
    /// of those announces failed outright with "Transport is not connected",
    /// because it was scheduled against the socket this function had just
    /// destroyed.
    private func attemptReconnect() async {
        // Already back. Nothing to reconnect, and tearing down here would be
        // the whole bug.
        guard !isGenuinelyConnected() else { return }

        transport?.disconnect()
        transport = nil
        await setupTransport()
    }

    /// Whether this interface is up *and* has a live socket under it.
    ///
    /// `state` alone is not enough. It is set from `handleTransportStateChange`,
    /// so it is a cache of what the transport last said — and a transport that
    /// dies without reporting is precisely the case the reconnect loop is here
    /// to recover from. Asking the transport as well means a stale `.connected`
    /// cannot strand the loop.
    private func isGenuinelyConnected() -> Bool {
        state == .connected && transport?.state == .connected
    }

    /// Increment reconnection attempt counter.
    private func incrementReconnectAttempt() {
        reconnectAttempt += 1
        state = .reconnecting(attempt: reconnectAttempt)
        notifyStateChange()
    }

    /// Clear the reconnection task reference.
    ///
    /// Does not touch `reconnectAttempt` — the loop calls this the moment it
    /// sees `.connected`, which is exactly the premature "recovered" signal
    /// `stabilityTask` exists to not trust. `markConnectionStable()` is the
    /// only place that zeroes the counter, once the connection has actually
    /// held.
    private func clearReconnectTask() {
        reconnectTask = nil
    }

    /// Called once a connection has survived `stabilityWindow` without
    /// dropping. Only now is the backoff allowed to forget the streak that
    /// got it here — a connection that drops again after this starts a
    /// fresh, slow backoff, which is the whole point.
    private func markConnectionStable() {
        guard isGenuinelyConnected() else { return }
        reconnectAttempt = 0
    }

    // MARK: - Delegate Notifications

    /// Notify delegate of state change.
    private func notifyStateChange() {
        let currentState = state
        let interfaceId = id
        guard let delegate = delegateRef?.delegate else { return }
        delegate.interface(id: interfaceId, didChangeState: currentState)
    }

    /// Notify delegate of received packet.
    private func notifyPacketReceived(_ data: Data) {
        let interfaceId = id
        guard let delegate = delegateRef?.delegate else { return }
        delegate.interface(id: interfaceId, didReceivePacket: data)
    }

    /// Notify delegate of error.
    private func notifyError(_ error: Error) {
        let interfaceId = id
        guard let delegate = delegateRef?.delegate else { return }
        delegate.interface(id: interfaceId, didFailWithError: error)
    }
}

// MARK: - WeakDelegate

/// Wrapper for weak delegate reference within actor.
///
/// Uses @unchecked Sendable because weak references are inherently thread-safe
/// (they become nil atomically when the referent is deallocated).
private final class WeakDelegate: @unchecked Sendable {
    weak var delegate: InterfaceDelegate?

    init(_ delegate: InterfaceDelegate) {
        self.delegate = delegate
    }
}

// MARK: - CustomStringConvertible

extension TCPInterface: CustomStringConvertible {
    nonisolated public var description: String {
        "TCPInterface<\(id)>"
    }
}
