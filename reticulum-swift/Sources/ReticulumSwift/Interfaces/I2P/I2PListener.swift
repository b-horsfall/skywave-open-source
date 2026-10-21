//
//  I2PListener.swift
//  ReticulumSwift
//
//  Being reachable over I2P: a destination of this device's own, a SAM session
//  created with it, and one interface per stream that arrives.
//
//  The counterpart of Python's `I2PInterface` with `connectable = yes`. Like
//  Python's, the listener carries no traffic itself (`process_outgoing: pass`);
//  each accepted stream is an `I2PInterface` registered with the transport.
//

import Foundation

public actor I2PListener: @preconcurrency NetworkInterface {

    /// Streams carried at once. Python has no limit; this has one because
    /// anyone holding the address can open streams, and each costs a socket, a
    /// watchdog and an interface in the transport.
    public static let maxPeers = 16

    nonisolated public let id: String
    nonisolated public let config: InterfaceConfig
    public let mode: InterfaceMode
    public private(set) var state: InterfaceState = .disconnected
    public var hwMtu: Int { 1064 }

    /// A parent: its children do the sending.
    nonisolated public var transmitsDirectly: Bool { false }

    /// Why the last attempt failed, as a sentence. Nil while listening.
    public private(set) var lastErrorDescription: String?

    /// This device's `.b32.i2p` address, once its key exists.
    public private(set) var address: String?

    /// Streams being carried now.
    public var peerCount: Int { peers.count }

    private let router: I2PRouter
    private let timing: I2PInterface.Timing
    private let loadKey: @Sendable () throws -> String?
    private let saveKey: @Sendable (String) throws -> Void
    private var session: SAMSession?
    private var runTask: Task<Void, Never>?
    private var peers: [String: I2PInterface] = [:]
    private var onPeerAdded: (@Sendable (I2PInterface) async -> Void)?
    private var onPeerRemoved: (@Sendable (String) async -> Void)?
    private weak var delegate: InterfaceDelegate?

    /// - Parameters:
    ///   - config: type `.i2p`. `host` and `port` are unused.
    ///   - loadKey: the stored private key, base64. Nil means there has never
    ///     been one. It throws when the store could not be read, which is not
    ///     the same thing: a new key is a new address, so a read that failed
    ///     must never be answered by generating one.
    ///   - saveKey: called once, with the key the router generated. It throws
    ///     if the key was not stored, and the listener then does not use it.
    public init(config: InterfaceConfig, router: I2PRouter,
                loadKey: @escaping @Sendable () throws -> String?,
                saveKey: @escaping @Sendable (String) throws -> Void,
                timing: I2PInterface.Timing = I2PInterface.Timing()) throws {
        guard config.type == .i2p else {
            throw InterfaceError.invalidConfig(reason: "I2PListener requires config type .i2p, got \(config.type)")
        }
        self.id = config.id
        self.config = config
        self.mode = config.mode
        self.router = router
        self.timing = timing
        self.loadKey = loadKey
        self.saveKey = saveKey
    }

    public func setDelegate(_ delegate: InterfaceDelegate) async {
        self.delegate = delegate
    }

    /// How accepted streams reach the transport. `onPeerAdded` must register
    /// the interface before it returns: the accept loop waits for it, so no
    /// packet arrives on an interface the transport has not heard of.
    /// `onPeerRemoved` must disconnect it, as `removeInterface` does.
    public func setPeerCallbacks(onPeerAdded: @escaping @Sendable (I2PInterface) async -> Void,
                                 onPeerRemoved: @escaping @Sendable (String) async -> Void) {
        self.onPeerAdded = onPeerAdded
        self.onPeerRemoved = onPeerRemoved
    }

    // MARK: - NetworkInterface

    /// Returns at once; the session is built in the background.
    public func connect() async throws {
        guard state == .disconnected, runTask == nil else { return }
        transition(to: .connecting)
        runTask = Task { [weak self] in await self?.listen() }
    }

    public func disconnect() async {
        runTask?.cancel()
        runTask = nil
        session?.cancel()
        session = nil
        transition(to: .disconnected)
        let open = Array(peers.keys)
        peers.removeAll()
        for id in open { await onPeerRemoved?(id) }
    }

    /// Nothing to send on: Python's listener does the same.
    public func send(_ data: Data) async throws {}

    // MARK: - Listening

    private func listen() async {
        var attempt = 0

        /// Say why, and wait Python's 15 s before the next try.
        func retry(after error: Error) async {
            lastErrorDescription = (error as? LocalizedError)?.errorDescription ?? "\(error)"
            delegate?.interface(id: id, didFailWithError: error)
            attempt += 1
            transition(to: .reconnecting(attempt: attempt))
            try? await Task.sleep(nanoseconds: UInt64(timing.reconnectWait * 1_000_000_000))
        }

        // The key is made once and kept. A new one would be a new address, and
        // everyone given the old one would lose this device.
        var key: String?
        while key == nil, !Task.isCancelled {
            do {
                if let stored = try loadKey() {
                    key = stored
                } else {
                    let generated = try await SAM.generateDestination(router, timeout: timing.sam.router)
                    if Task.isCancelled { return }
                    try saveKey(generated)
                    key = generated
                }
            } catch {
                if Task.isCancelled { return }
                await retry(after: error)
            }
        }
        guard let key, !Task.isCancelled else { return }
        address = I2PAddress.b32(fromBase64: key)

        // One session for as long as this is on. `beginAccept` creates it when
        // there is none, so a session the router dropped is rebuilt by the
        // next pass without disturbing anything here.
        let session = SAMSession(router: router, timeouts: timing.sam, privateKey: key)
        self.session = session

        // One accept at a time, as Python's server loop does.
        while !Task.isCancelled {
            do {
                let pending = try await session.beginAccept()
                if Task.isCancelled { pending.close(); return }
                lastErrorDescription = nil
                attempt = 0
                transition(to: .connected)

                // "An ASCII line containing the base64 public destination key
                // of the requesting peer", with ports after it on SAM 3.2. Or,
                // rarely, a STREAM STATUS saying the accept failed after all.
                let caller: String
                do {
                    caller = try await pending.readLine(timeout: nil)
                } catch {
                    // The router closes a waiting accept when its session
                    // dies, so the session is taken to be gone.
                    pending.close()
                    session.invalidate()
                    throw error
                }
                if Task.isCancelled { pending.close(); return }
                if caller.hasPrefix("STREAM STATUS"), let reply = SAMReply(caller) {
                    pending.close()
                    try SAM.check(reply)
                    continue
                }
                guard peers.count < Self.maxPeers else {
                    pending.close()
                    continue
                }
                await spawn(for: pending)
            } catch {
                if Task.isCancelled { return }
                // The session is kept unless it is the thing that failed
                // (`beginAccept` drops it on INVALID_ID, and a failed create
                // drops itself): the streams already being carried live on it.
                await retry(after: error)
            }
        }
    }

    private func spawn(for socket: SAMSocket) async {
        let suffix = String((0..<8).map { _ in "0123456789abcdef".randomElement()! })
        let peer = I2PInterface(
            accepted: socket, id: "\(id)-peer-\(suffix)", parent: config, timing: timing,
            onEnded: { [weak self] peerID in await self?.peerEnded(peerID) })
        peers[peer.id] = peer
        await onPeerAdded?(peer)
    }

    private func peerEnded(_ peerID: String) async {
        guard peers.removeValue(forKey: peerID) != nil else { return }
        await onPeerRemoved?(peerID)
    }

    private func transition(to newState: InterfaceState) {
        guard state != newState else { return }
        state = newState
        delegate?.interface(id: id, didChangeState: newState)
    }
}

extension I2PListener: CustomStringConvertible {
    nonisolated public var description: String { "I2PListener<\(id)>" }
}
