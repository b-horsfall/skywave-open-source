//
//  I2PInterface.swift
//  ReticulumSwift
//
//  A Reticulum link carried over an I2P stream, through a router's SAM bridge.
//
//  The counterpart of Python's `I2PInterfacePeer` (RNS/Interfaces/
//  I2PInterface.py). The bytes on the stream are the ones a TCP link carries —
//  HDLC frames — so the framing is `FramedTransport`, unchanged. What differs
//  is how the stream is opened, an empty frame sent as a keepalive, a read
//  timeout, a fixed reconnect wait, and a smaller MTU.
//

import Foundation
import Network

public actor I2PInterface: @preconcurrency NetworkInterface {

    /// Python: `I2PInterface.BITRATE_GUESS = 256*1000`.
    public static let bitrateGuess = 256_000

    /// The waits, from `I2PInterfacePeer`. Variable so tests need not take
    /// minutes; everything that ships uses the defaults.
    public struct Timing: Sendable {
        /// `RECONNECT_WAIT = 15`.
        public var reconnectWait: TimeInterval = 15
        /// `I2P_PROBE_AFTER = 10`: an empty frame goes out after this long
        /// with nothing sent.
        public var keepaliveAfter: TimeInterval = 10
        /// `I2P_READ_TIMEOUT = (9 * 5 + 10) * 2`: this long with nothing
        /// received and the stream is treated as dead.
        public var readTimeout: TimeInterval = 110
        public var sam = SAM.Timeouts()
        public init() {}
    }

    nonisolated public let id: String
    nonisolated public let config: InterfaceConfig
    public let mode: InterfaceMode
    public private(set) var state: InterfaceState = .disconnected

    /// Python: `self.HW_MTU = 1064`.
    public var hwMtu: Int { 1064 }

    public private(set) var bytesSent: UInt64 = 0
    public private(set) var bytesReceived: UInt64 = 0

    /// How many streams this interface has carried. See `TCPInterface`.
    public var connectionCount: Int { generation }

    /// Why the last attempt failed, as a sentence. Nil while connected.
    public private(set) var lastErrorDescription: String?

    private let router: I2PRouter
    private let timing: Timing
    private var session: SAMSession?
    private var streamSocket: SAMSocket?
    private var raw: NWInboundConnectionTransport?
    private var framed: FramedTransport?
    private var runTask: Task<Void, Never>?
    private var watchdog: Task<Void, Never>?
    private var dropWaiter: CheckedContinuation<Void, Never>?
    private var generation = 0
    private var lastRead = Date()
    private var lastWrite = Date()
    private weak var delegate: InterfaceDelegate?
    /// True for a stream that was accepted rather than dialled. Such a peer
    /// has nothing to dial: once its stream is gone it is finished.
    private let isAccepted: Bool
    private var accepted: SAMSocket?
    private var onEnded: (@Sendable (String) async -> Void)?

    /// - Parameters:
    ///   - config: type `.i2p`, with the peer's `.b32.i2p` or base64
    ///     destination in `host`. `port` is unused: an I2P stream has none.
    ///   - router: the SAM bridge to connect through.
    public init(config: InterfaceConfig, router: I2PRouter, timing: Timing = Timing()) throws {
        guard config.type == .i2p else {
            throw InterfaceError.invalidConfig(reason: "I2PInterface requires config type .i2p, got \(config.type)")
        }
        guard I2PAddress.normalized(config.host) != nil else {
            throw SAMError.invalidDestination
        }
        self.id = config.id
        self.config = config
        self.mode = config.mode
        self.router = router
        self.timing = timing
        self.isAccepted = false
    }

    /// An inbound stream, already open: Python's "Connected peer on …".
    ///
    /// It takes the listener's settings, as Python's spawned peer takes its
    /// parent's, and it never reconnects: when the stream ends it is finished,
    /// and `onEnded` is how the listener learns to drop it.
    init(accepted socket: SAMSocket, id: String, parent: InterfaceConfig, timing: Timing,
         onEnded: @escaping @Sendable (String) async -> Void) {
        self.id = id
        self.config = InterfaceConfig(
            id: id,
            name: "Connected peer on \(parent.name)",
            type: .i2p,
            enabled: true,
            mode: parent.mode,
            host: "",
            port: 0,
            ifac: parent.ifac,
            announceRateTarget: parent.announceRateTarget,
            announceRateGrace: parent.announceRateGrace,
            announceRatePenalty: parent.announceRatePenalty,
            bitrate: parent.bitrate,
            ifacSize: parent.ifacSize,
            ifacKey: parent.ifacKey)
        self.mode = parent.mode
        self.router = I2PRouter(host: "")
        self.timing = timing
        self.isAccepted = true
        self.accepted = socket
        self.onEnded = onEnded
    }

    public func setDelegate(_ delegate: InterfaceDelegate) async {
        self.delegate = delegate
    }

    // MARK: - NetworkInterface

    /// Returns at once. The tunnel is built in the background, which can take
    /// minutes, and the state says `.connecting` until it is.
    public func connect() async throws {
        guard state == .disconnected, runTask == nil else { return }
        if isAccepted {
            // Receiving starts here, inside `addInterface`, so the transport
            // already knows this interface when its first packet arrives. If
            // the stream was closed before that (the listener was turned off
            // meanwhile) there is nothing to do, and nothing to dial.
            guard let socket = accepted else { return }
            accepted = nil
            runTask = Task { [weak self] in await self?.serve(socket) }
            return
        }
        transition(to: .connecting)
        let session = SAMSession(router: router, timeouts: timing.sam)
        self.session = session
        let destination = I2PAddress.normalized(config.host) ?? config.host
        runTask = Task { [weak self] in
            await self?.dial(destination, through: session)
        }
    }

    public func disconnect() async {
        runTask?.cancel()
        runTask = nil
        session?.cancel()
        session = nil
        // An accepted stream that was never started still has to be closed.
        accepted?.close()
        accepted = nil
        endStream()
        transition(to: .disconnected)
    }

    public func send(_ data: Data) async throws {
        guard state == .connected, let framed else { throw InterfaceError.notConnected }
        try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
            framed.send(data) { error in
                if let error {
                    continuation.resume(throwing: InterfaceError.sendFailed(underlying: error.localizedDescription))
                } else {
                    continuation.resume()
                }
            }
        }
        lastWrite = Date()
        bytesSent += UInt64(data.count)
    }

    /// Carry an accepted stream until it ends, then say so and stop.
    private func serve(_ socket: SAMSocket) async {
        await carry(socket)
        guard !Task.isCancelled else { return }
        transition(to: .disconnected)
        await onEnded?(id)
    }

    // MARK: - Dialing

    /// Open a stream, carry it until it ends, wait, and do it again. Never
    /// gives up: Python's `RECONNECT_MAX_TRIES` is `None`.
    private func dial(_ destination: String, through session: SAMSession) async {
        var attempt = 0
        while !Task.isCancelled {
            do {
                let stream = try await session.connect(to: destination)
                if Task.isCancelled { stream.close(); return }
                lastErrorDescription = nil
                await carry(stream)
                if Task.isCancelled { return }
                lastErrorDescription = "The I2P connection dropped."
            } catch {
                if Task.isCancelled { return }
                lastErrorDescription = (error as? LocalizedError)?.errorDescription ?? "\(error)"
                delegate?.interface(id: id, didFailWithError: error)
            }
            attempt += 1
            transition(to: .reconnecting(attempt: attempt))
            try? await Task.sleep(nanoseconds: UInt64(timing.reconnectWait * 1_000_000_000))
        }
    }

    // MARK: - Carrying a stream

    /// Run Reticulum over an open stream. Returns when the stream ends.
    private func carry(_ socket: SAMSocket) async {
        generation += 1
        let generation = generation

        let raw = NWInboundConnectionTransport(connection: socket.connection, queue: socket.queue)
        let framed = FramedTransport(transport: raw, hardwareMTU: hwMtu)
        framed.onDataReceived = { [weak self] frame in
            Task { await self?.received(frame, generation: generation) }
        }
        // Any bytes at all count as hearing from the peer, including its
        // keepalives, which deframe to nothing.
        let deframe = raw.onDataReceived
        raw.onDataReceived = { [weak self] bytes in
            deframe?(bytes)
            Task { await self?.heard(generation: generation) }
        }
        framed.onStateChange = { [weak self] state in
            guard state != .connected, state != .connecting else { return }
            Task { await self?.streamEnded(generation: generation) }
        }

        self.streamSocket = socket
        self.raw = raw
        self.framed = framed
        lastRead = Date()
        lastWrite = Date()

        // Stream data can arrive in the same segment as the status line.
        let early = socket.takeBuffered()
        if !early.isEmpty { raw.onDataReceived?(early) }
        raw.start()
        transition(to: .connected)

        watchdog = Task { [weak self, timing] in
            let tick = UInt64(min(1, timing.keepaliveAfter / 2) * 1_000_000_000)
            while !Task.isCancelled {
                try? await Task.sleep(nanoseconds: tick)
                if Task.isCancelled { return }
                await self?.watch(generation: generation)
            }
        }

        await withCheckedContinuation { dropWaiter = $0 }
        endStream()
    }

    private func endStream() {
        watchdog?.cancel()
        watchdog = nil
        // Cancelled here and now. `raw.disconnect()` would do it in a block
        // that holds `raw` weakly, and `raw` is released two lines down, so a
        // stream that ended by itself or went quiet was never closed.
        streamSocket?.close()
        streamSocket = nil
        raw = nil
        framed = nil
        dropWaiter?.resume()
        dropWaiter = nil
    }

    private func streamEnded(generation: Int) {
        guard generation == self.generation else { return }
        dropWaiter?.resume()
        dropWaiter = nil
    }

    private func received(_ frame: Data, generation: Int) {
        guard generation == self.generation else { return }
        bytesReceived += UInt64(frame.count)
        delegate?.interface(id: id, didReceivePacket: frame)
    }

    private func heard(generation: Int) {
        guard generation == self.generation else { return }
        lastRead = Date()
    }

    /// Python's `read_watchdog`.
    private func watch(generation: Int) {
        guard generation == self.generation, let raw else { return }
        let now = Date()
        if now.timeIntervalSince(lastRead) > timing.readTimeout {
            streamEnded(generation: generation)
            return
        }
        if now.timeIntervalSince(lastWrite) > timing.keepaliveAfter {
            // An empty HDLC frame, written without FramedTransport so it is
            // exactly the two flag bytes Python sends.
            raw.send(Data([HDLC.FLAG, HDLC.FLAG]), completion: nil)
            lastWrite = now
        }
    }

    private func transition(to newState: InterfaceState) {
        guard state != newState else { return }
        state = newState
        delegate?.interface(id: id, didChangeState: newState)
    }
}

extension I2PInterface: CustomStringConvertible {
    nonisolated public var description: String { "I2PInterface<\(id)>" }
}
