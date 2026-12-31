// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  Link.swift
//  ReticulumSwift
//
//  Actor-based Reticulum link for encrypted peer-to-peer communication.
//  Manages the handshake state machine, ECDH key exchange, and Token encryption.
//
//  Matches Python RNS Link.py for interoperability.
//

import Foundation
import CryptoKit
import os.log

private let linkLogger = Logger(subsystem: "com.columba.app", category: "Link")

/// File-based debug logger for resource diagnostics
private func resourceDebugLog(_ message: @autoclosure () -> String) {
    #if DEBUG
    let timestamp = ISO8601DateFormatter().string(from: Date())
    let line = "[\(timestamp)] \(message())\n"
    let url = URL(fileURLWithPath: NSTemporaryDirectory()).appendingPathComponent("columba_resource_debug.log")
    if let handle = try? FileHandle(forWritingTo: url) {
        _ = try? handle.seekToEnd()
        try? handle.write(contentsOf: Data(line.utf8))
        try? handle.close()
    } else {
        try? Data(line.utf8).write(to: url)
    }
    #endif
}

// MARK: - Link

/// Actor-based Reticulum link for encrypted peer-to-peer communication.
///
/// Link implements the Reticulum link protocol:
/// - ECDH key exchange using X25519
/// - AES-256-CBC encryption via Token
/// - State machine: pending -> handshake -> active -> stale -> closed
/// - AsyncStream for state observation
///
/// Example usage:
/// ```swift
/// let link = Link(destination: remoteDest, identity: localIdentity)
/// let request = try await link.getLinkRequestPacket()
/// await transport.send(request)
/// await link.markRequestSent()
/// // ... receive PROOF packet ...
/// try await link.processProof(proofData)
/// // Link is now active, can encrypt/decrypt
/// let ciphertext = try await link.encrypt(plaintext)
/// ```
public actor Link {

    // MARK: - Identity and Keys

    /// Local identity for signing
    let localIdentity: Identity

    /// Link request containing ephemeral keypairs (for initiator only)
    private let request: LinkRequest?

    /// Target destination for this link (remote for initiator, local for responder)
    public let destination: Destination

    /// Hash of the target destination (for routing lookups)
    public var destinationHash: Data {
        return destination.hash
    }

    /// Whether this side initiated the link
    public let initiator: Bool

    // MARK: - Responder Properties

    /// Peer's ephemeral signing public key (from IncomingLinkRequest for responder)
    private var peerSigningPublicKey: Curve25519.Signing.PublicKey?

    /// Responder's ephemeral encryption private key (for ECDH)
    private var responderEphemeralEncryptionPrivateKey: Curve25519.KeyAgreement.PrivateKey?

    /// Stored link ID (for responder, computed from IncomingLinkRequest)
    private var storedLinkId: Data?

    /// Peer's encryption public key bytes (for responder)
    private var peerEncryptionPublicKeyBytes: Data?

    /// Link establishment callback for responders
    public private(set) var linkEstablishedCallback: ((Link) async -> Void)?

    // MARK: - Link Properties

    /// Unique link identifier (truncated hash of ephemeral public keys)
    public var linkId: Data {
        if let stored = storedLinkId {
            return stored
        }
        guard let req = request else {
            return Data()
        }
        return req.linkId
    }

    /// LINKREQUEST packet data (67 bytes: enc_pub + sig_pub + signaling)
    public var requestData: Data {
        guard let req = request else {
            return Data()
        }
        return req.requestData
    }

    // MARK: - MTU

    /// Negotiated link MTU (default 500, updated during handshake if MTU discovery succeeds)
    public private(set) var mtu: Int = 500

    /// Max usable plaintext payload for link-encrypted packets.
    /// Recalculated when MTU changes via updateMdu().
    public private(set) var mdu: Int = LinkConstants.LINK_MDU  // 431 at default MTU

    /// Per-part payload size for resource transfers.
    ///
    /// Deliberately NOT `mdu`. `mdu` is the largest *plaintext* that fits in a
    /// link-encrypted packet, so it subtracts the per-packet token overhead and
    /// rounds down to an AES block. Resource parts are not link-encrypted —
    /// the Resource encrypts the whole stream once and the parts go on the wire
    /// as-is (see `sendResourcePacket`, context 0x01) — so a part may fill the
    /// packet right up to the header.
    ///
    /// Python: `self.sdu = self.link.mtu - HEADER_MAXSIZE - IFAC_MIN_SIZE`
    /// (Resource.py:335), falling back to `link.mdu` only when no MTU has been
    /// negotiated.
    ///
    /// Using `mdu` here made the sender chop the stream into more, smaller
    /// parts than the receiver expected. The receiver sizes its part and
    /// hashmap arrays from `ceil(transfer_size / its own sdu)`, so once the two
    /// formulas disagreed by enough to change that count, the first hashmap
    /// update past the advertisement wrote off the end of the receiver's array.
    /// Python raises IndexError there, drops the resource, and answers nothing
    /// further — the transfer stalls with no error on either side. The counts
    /// happen to agree for small transfers, which is why this only appeared
    /// above roughly 800 KB on a large-MTU link.
    public var resourcePartSize: Int {
        max(mtu - TransportConstants.HEADER_MAXSIZE - TransportConstants.IFAC_MIN_SIZE, 1)
    }

    /// Recalculate MDU from current MTU.
    /// Python: floor((mtu - IFAC_MIN - HEADER_MIN - TOKEN_OVERHEAD) / AES_BLOCK) * AES_BLOCK - 1
    private func updateMdu() {
        let ifacMin = 1       // IFAC_MIN_SIZE
        let headerMin = 19    // HEADER_MINSIZE (2 header + 16 dest + 1 context)
        let tokenOverhead = 48 // Identity.TOKEN_OVERHEAD (16 IV + 32 HMAC)
        let aesBlock = 16     // AES128_BLOCKSIZE
        mdu = ((mtu - ifacMin - headerMin - tokenOverhead) / aesBlock) * aesBlock - 1
    }

    // MARK: - State

    /// Current link state
    public private(set) var state: LinkState = .pending

    /// State observation stream continuation
    private var stateContinuation: AsyncStream<LinkState>.Continuation?

    /// True from this side becoming active until its LRRTT has gone out.
    private var isSendingLRRTT = false

    // MARK: - Cryptography

    /// Peer's ephemeral encryption public key (after PROOF received)
    private var peerEncryptionPublicKey: Curve25519.KeyAgreement.PublicKey?

    /// Derived 64-byte key from ECDH + HKDF
    private var derivedKey: Data?

    /// Token for encrypt/decrypt (created after key derivation)
    private var token: Token?

    // MARK: - Timing

    /// Timestamp when LINKREQUEST was sent (for RTT measurement)
    private var requestSentAt: Date?

    /// Measured round-trip time
    public private(set) var rtt: TimeInterval = 0.0

    /// Calculated keep-alive interval based on RTT
    /// The keep-alive interval, before and after RTT is measured.
    ///
    /// Starts at `KEEPALIVE_MAX`, matching Python's
    /// `self.keepalive = Link.KEEPALIVE` where `KEEPALIVE = KEEPALIVE_MAX`
    /// (Link.py:94, :259). It started at `KEEPALIVE_MIN` here — five seconds,
    /// against Python's three hundred and sixty — which makes the pre-RTT stale
    /// window ten seconds rather than twelve minutes, because stale time is
    /// twice this. Ten seconds of quiet on a LoRa bearer is not a symptom of
    /// anything; it is a normal gap between packets.
    ///
    /// The value is replaced by the measured one as soon as the RTT packet
    /// arrives, so this default only governs the window during and just after
    /// establishment — which is exactly the window a slow link is most likely
    /// to be quiet in.
    public private(set) var keepaliveInterval: TimeInterval = LinkConstants.KEEPALIVE_MAX

    /// Last inbound traffic timestamp
    private var lastInbound: Date?

    /// When anything last arrived on this link. Read by LXMF to tell a link
    /// that has gone quiet on one message from one that is dead.
    public var lastInboundAt: Date? { lastInbound }

    #if DEBUG
    /// Test seam for `lastInboundAt`. Public because its caller is another
    /// package's tests, which cannot `@testable import` this one.
    public func _setLastInboundForTesting(_ date: Date?) { lastInbound = date }
    #endif

    /// Last outbound traffic timestamp
    private var lastOutbound: Date?

    /// Last proof received timestamp (for stale detection, L10)
    private var lastProof: Date?

    /// Interface ID this link is attached to (H2: validates DATA delivery source)
    public private(set) var attachedInterfaceId: String?

    /// The interface the link request went out on. Known before the proof is,
    /// which is what says `attachedInterfaceId`. Hail patch: see
    /// `ReticulumTransport.closeLinks(pinnedTo:)`.
    public private(set) var requestInterfaceId: String?

    // MARK: - Tasks

    /// Task for periodic keep-alive sending
    private var keepaliveTask: Task<Void, Never>?

    /// Task for monitoring link liveness
    private var watchdogTask: Task<Void, Never>?

    /// Closes the link if the handshake is never finished.
    private var establishmentTask: Task<Void, Never>?

    /// Set when a good proof is in and the link is about to become active, so a
    /// second copy isn't processed beside it.
    private var proofAccepted = false

    /// When a link still being set up will be closed. Nil once it is up.
    private(set) var establishmentDeadline: Date?

    /// Callback for sending packets (set by transport integration)
    var sendCallback: ((Data) async throws -> Void)?

    // MARK: - Request Management

    /// Pending requests awaiting response
    var pendingRequests: [RequestReceipt] = []

    // MARK: - Resource Management

    /// Resource acceptance strategy
    public private(set) var resourceStrategy: ResourceStrategy = .acceptNone

    /// Resource callbacks for transfer notifications
    /// Non-weak: handler lifetime is tied to link lifetime, no retain cycle
    /// since the handler doesn't reference the link.
    private var resourceCallbacks: (any ResourceCallbacks)?

    /// Outbound resources indexed by resource hash
    private var outboundResources: [Data: Resource] = [:]

    /// The transfer whose turn it is, named by its head. One at a time, as
    /// Python sends them (`Resource.__advertise_job` waits for
    /// `link.ready_for_new_resource()`): its receiver hands every part to every
    /// transfer on the link, and one that has just been proven falls back to
    /// "transferring" and is never delivered.
    private var currentTransfer: Resource?

    /// Transfers built and waiting for that one to end, first come first
    /// served. They are in `outboundResources` too, `.queued`, where no
    /// deadline runs.
    private var waitingTransfers: [Data] = []

    /// The last offer got no answer, so neither would those behind it.
    private var lastOfferUnanswered = false

    /// Inbound resources indexed by resource hash
    private var inboundResources: [Data: Resource] = [:]

    /// An outbound transfer that spans more than one resource segment.
    ///
    /// RNS sends a split transfer strictly serially: segment N+1 is only
    /// advertised once segment N's proof has validated (Resource.py:809-826).
    /// The payload is held here so later segments can be built from it, and
    /// `head` is the Resource handed back to the caller of `sendResource` —
    /// it stands for the whole transfer, so it is not concluded until the
    /// final segment is proven.
    private struct OutboundSegmentChain {
        let payload: ResourcePayload
        let requestId: Data?
        let isResponse: Bool
        let originalHash: Data
        let totalSegments: Int
        let segmentIndex: Int
        let head: Resource
        /// The metadata prefix of a transfer that carries one. Every segment
        /// is built with it, so each knows where its own bytes begin.
        var metadataPrefix = Data()
        /// RNS 1.6 `app_flag`, mirrored on every segment (Resource.py:796).
        var appFlag = false
    }

    /// In-flight split transfers, keyed by the hash of the segment currently
    /// awaiting proof. Re-keyed as the chain advances.
    private var outboundSegmentChains: [Data: OutboundSegmentChain] = [:]

    /// The segment after one that is still being sent, made ready ahead of time.
    ///
    /// Waiting for a segment's proof before even advertising the next leaves
    /// the line idle for two round trips per megabyte. So the next segment is
    /// built while this one is being sent. On a fast link it is advertised at
    /// once and sent alongside; on a slow one, after this one's last part. All
    /// but its own last part, which waits for this one's proof: a Python
    /// receiver appends each finished segment to a file, so segments must
    /// finish in order.
    private struct UpcomingSegment {
        let task: Task<Resource?, Never>
        var advertisedHash: Data?
    }

    /// Upcoming segments, keyed by the hash of the segment before them.
    private var upcomingSegments: [Data: UpcomingSegment] = [:]

    /// Segments advertised before the one ahead of them was proven, and
    /// whether their last part has been asked for. It goes out once that proof
    /// arrives.
    private var heldLastParts: [Data: Bool] = [:]

    /// Segments whose receiver has shown the link is fast, so that the segment
    /// after them needn't wait for their last part.
    private var segmentsOnFastLink: Set<Data> = []

    /// The inbound resource that the last part belonged to.
    private var lastPartResource: Data?

    /// What the last inbound transfer learned about this link, for the next.
    private var learnedWindow: ResourceWindow.Learned?

    /// Checks transfer deadlines while any transfer is running.
    private var resourceSweepTask: Task<Void, Never>?

    /// Partially reassembled inbound split transfer.
    ///
    /// Python spools each proven segment into an append-mode file named for the
    /// transfer's `original_hash` and only invokes the application callback on
    /// the final segment (Resource.py:199/712/729). This is the in-memory
    /// equivalent: segments accumulate here and are delivered as one payload.
    struct InboundSegmentAssembly {
        var data: Data
        var received: Int
        let totalSegments: Int
        /// The first segment's metadata, carried to the last.
        var metadata: Data? = nil
        /// `d` from the first segment's advertisement: the most this may hold.
        var advertisedSize: Int = .max
        /// When the last segment was added.
        var updatedAt = Date()

        enum Step: Equatable { case append, repeatOfHeld, outOfOrder }

        /// What to do with a completed segment: only the next one in order is
        /// appended. One already held is ignored and the chain kept; anything
        /// else ends the chain.
        func step(forSegment index: Int, of total: Int) -> Step {
            guard total == totalSegments else { return .outOfOrder }
            if index == received + 1 { return .append }
            return index >= 1 && index <= received ? .repeatOfHeld : .outOfOrder
        }
    }

    /// Resource proofs this link has sent, so the far end can ask for one again.
    ///
    /// A proof is a single packet and it is the one thing in a transfer with no
    /// retransmission of its own: every part can be re-requested, and the proof
    /// cannot. If it is lost, the sender waits out its retry budget and fails a
    /// transfer that in fact arrived complete.
    ///
    /// Python solves this with `Transport.cache(proof_packet, force_cache=True)`
    /// in `Resource.prove()` (Resource.py:773) and a CACHE_REQUEST context the
    /// far end can send back over the link (Transport.py:2576-2581). Held per
    /// link here rather than globally: a cache request arrives on a link, and
    /// the proof it wants was sent on that link, so the scope is exact and the
    /// lifetime is the link's.
    private let proofCache = PacketCache()

    /// Inbound split transfers under reassembly, keyed by `original_hash`.
    private var inboundSegmentAssemblies: [Data: InboundSegmentAssembly] = [:]

    /// How long a split transfer is kept with no next segment. A sender offers
    /// the next one as soon as the last is proven, so this is far past any gap
    /// between them, even over a slow radio.
    static let inboundAssemblyTimeout: TimeInterval = 600

    /// The limit on what this link may be sent, shared with other links. Nil
    /// for a link that has none.
    private var inboundBudget: InboundTransferBudget?

    /// This link's entry in the budget.
    private nonisolated let inboundBudgetID = UUID()

    /// Room taken by each inbound resource, by resource hash.
    private var inboundSegmentBytes: [Data: Int] = [:]

    /// Finished transfers the application is still being handed.
    private var deliveringBytes = 0

    // MARK: - Identity

    // MARK: - Close Callback

    /// Callback invoked when the link closes (remote hangup, timeout, or local close).
    /// Receives the TeardownReason explaining why the link was closed.
    private var closeCallback: (@Sendable (TeardownReason) async -> Void)?

    /// Set a callback to be notified when this link closes.
    ///
    /// - Parameter callback: Async callback receiving the close reason, or nil to clear
    public func setCloseCallback(_ callback: (@Sendable (TeardownReason) async -> Void)?) {
        self.closeCallback = callback
    }

    // MARK: - Packet Callback

    /// Generic per-link packet callback matching Python's link.set_packet_callback().
    /// Called for context 0x00 (DATA) packets before LXMF routing.
    /// Other protocols use this for raw link data delivery.
    private var packetCallback: (@Sendable (Data, Packet) async -> Void)?

    /// Whether a packet callback is registered on this link.
    public var hasPacketCallback: Bool {
        packetCallback != nil
    }

    /// Set a generic packet callback for this link.
    ///
    /// Matches Python's `link.set_packet_callback(callback)`.
    /// The callback receives decrypted plaintext and the original packet.
    /// When set, context 0x00 DATA packets are delivered here instead of LXMF routing.
    ///
    /// - Parameter callback: Async callback receiving (plaintext, packet), or nil to clear
    public func setPacketCallback(_ callback: (@Sendable (Data, Packet) async -> Void)?) {
        self.packetCallback = callback
    }

    /// Deliver decrypted data to the packet callback if one is registered.
    ///
    /// - Parameters:
    ///   - data: Decrypted plaintext
    ///   - packet: Original wire packet
    /// - Returns: true if delivered to callback, false if no callback set
    public func deliverToPacketCallback(data: Data, packet: Packet) async -> Bool {
        guard let callback = packetCallback else { return false }
        await callback(data, packet)
        return true
    }

    /// Channel for typed message communication (lazy-created via getOrCreateChannel).
    var channel: Channel?

    /// Remote peer's identity (after LINKIDENTIFY received)
    public private(set) var remoteIdentity: Identity?

    /// Identity callbacks delegate for remote identification notifications.
    /// Strong reference: the Link owns the handler for its lifetime.
    private var identifyCallbacks: (any IdentifyCallbacks)?

    /// Whether the remote peer has identified themselves
    public var isRemoteIdentified: Bool {
        remoteIdentity != nil
    }

    // MARK: - Initialization

    /// Create a new outbound link to a destination.
    ///
    /// Generates fresh ephemeral keypairs for ECDH key exchange.
    ///
    /// - Parameters:
    ///   - destination: Target destination for the link
    ///   - identity: Local identity for authentication
    ///   - hwMtu: Hardware MTU of the next-hop interface (signals MTU in LINKREQUEST)
    public init(destination: Destination, identity: Identity, hwMtu: Int? = nil,
                stampedKeys: (encryption: Curve25519.KeyAgreement.PrivateKey, signing: Curve25519.Signing.PrivateKey)? = nil) {
        self.destination = destination
        self.localIdentity = identity
        self.initiator = true

        let signaledMtu = hwMtu ?? 500
        linkLogger.info("Init: hwMtu=\(String(describing: hwMtu), privacy: .public), signaling MTU=\(signaledMtu, privacy: .public)")
        let signaling = IncomingLinkRequest.encodeSignaling(
            mtu: UInt32(signaledMtu),
            mode: LinkConstants.MODE_DEFAULT
        )
        if let k = stampedKeys {
            // RNS 1.6 stamped link request: the X25519 public key carries the proof of work.
            self.request = LinkRequest(destination: destination, ephemeralEncryptionPrivateKey: k.encryption,
                                       ephemeralSigningPrivateKey: k.signing, signaling: signaling)
        } else {
            self.request = LinkRequest(destination: destination, signaling: signaling)
        }
    }

    /// Create link with known ephemeral keys (for testing).
    ///
    /// - Parameters:
    ///   - destination: Target destination for the link
    ///   - identity: Local identity for authentication
    ///   - ephemeralEncryptionPrivateKey: X25519 private key for ECDH
    ///   - ephemeralSigningPrivateKey: Ed25519 private key for signing
    public init(
        destination: Destination,
        identity: Identity,
        ephemeralEncryptionPrivateKey: Curve25519.KeyAgreement.PrivateKey,
        ephemeralSigningPrivateKey: Curve25519.Signing.PrivateKey
    ) {
        self.destination = destination
        self.localIdentity = identity
        self.initiator = true
        self.request = LinkRequest(
            destination: destination,
            ephemeralEncryptionPrivateKey: ephemeralEncryptionPrivateKey,
            ephemeralSigningPrivateKey: ephemeralSigningPrivateKey
        )
    }

    // MARK: - Responder Initialization

    /// Create a responder link from an incoming LINKREQUEST.
    ///
    /// This initializer is used when receiving a LINKREQUEST from a remote initiator.
    /// Generates fresh ephemeral keypair for ECDH and stores the peer's public keys.
    ///
    /// After creating the link, call `createProofPacket()` to generate the PROOF
    /// to send back to the initiator.
    ///
    /// - Parameters:
    ///   - incomingRequest: Parsed LINKREQUEST data
    ///   - destination: Our local destination that received the request
    ///   - identity: Our identity for signing the PROOF
    public init(
        incomingRequest: IncomingLinkRequest,
        destination: Destination,
        identity: Identity
    ) {
        self.destination = destination
        self.localIdentity = identity
        self.initiator = false
        self.request = nil  // Responder doesn't have an outgoing request

        // Store link ID from incoming request
        self.storedLinkId = incomingRequest.linkId

        // Store peer's public keys
        self.peerEncryptionPublicKey = incomingRequest.peerEncryptionPublicKey
        self.peerSigningPublicKey = incomingRequest.peerSigningPublicKey
        self.peerEncryptionPublicKeyBytes = incomingRequest.peerEncryptionPublicKeyBytes

        // Generate our ephemeral keypair for ECDH
        self.responderEphemeralEncryptionPrivateKey = Curve25519.KeyAgreement.PrivateKey()

        // Store negotiated MTU from incoming request and compute MDU
        self.mtu = Int(incomingRequest.mtu)
        self.mdu = ((self.mtu - 1 - 19 - 48) / 16) * 16 - 1

        // Start in handshake state (awaiting LRRTT to complete)
        self.state = .handshake
    }

    /// Set the link established callback (for responder links).
    ///
    /// This callback is invoked when the link establishment completes
    /// (after receiving and processing the LRRTT packet).
    ///
    /// - Parameter callback: Async callback to invoke when link is established
    public func setLinkEstablishedCallback(_ callback: @escaping (Link) async -> Void) {
        self.linkEstablishedCallback = callback
    }

    /// Create the PROOF packet to send to the initiator.
    ///
    /// This creates a signed PROOF proving we control the destination,
    /// containing our ephemeral public key for ECDH key exchange.
    ///
    /// - Returns: PROOF packet data (99 bytes)
    /// - Throws: `LinkError.invalidProof` if identity lacks private keys
    public func createProofPacket() throws -> Packet {
        guard !initiator else {
            throw LinkError.invalidState(expected: "responder", actual: "initiator")
        }

        guard let ephemeralKey = responderEphemeralEncryptionPrivateKey else {
            throw LinkError.keyDerivationFailed
        }

        // Create PROOF data — echo the negotiated MTU back to initiator
        let signaling = IncomingLinkRequest.encodeSignaling(
            mtu: UInt32(self.mtu),
            mode: LinkConstants.MODE_DEFAULT
        )
        let proofData = try LinkProof.create(
            linkId: linkId,
            ephemeralEncryptionPublicKey: ephemeralKey.publicKey,
            destinationIdentity: localIdentity,
            signaling: signaling
        )

        // Build PROOF packet
        let header = PacketHeader(
            headerType: .header1,
            hasContext: true,
            transportType: .broadcast,
            destinationType: .link,
            packetType: .proof,
            hopCount: 0
        )

        return Packet(
            header: header,
            destination: linkId,
            context: LinkConstants.CONTEXT_LRPROOF,
            data: proofData
        )
    }

    /// Process received LRRTT packet (for responder).
    ///
    /// When the responder receives the LRRTT packet from the initiator,
    /// it extracts the RTT value and completes the link establishment.
    /// This triggers the link_established callback.
    ///
    /// - Parameter data: Decrypted LRRTT packet data (msgpack-encoded RTT)
    /// - Throws: `LinkError.invalidState` if not in handshake state
    public func processLRRTT(_ data: Data) async throws {
        guard !initiator else {
            throw LinkError.invalidState(expected: "responder", actual: "initiator")
        }

        guard state == .handshake else {
            throw LinkError.invalidState(expected: "handshake", actual: "\(state)")
        }

        // Derive shared key before processing LRRTT
        // (Need to decrypt the packet first in transport, then pass here)
        if token == nil {
            try deriveSharedKey()
        }

        // Parse RTT from msgpack (optional, mainly for stats)
        if let value = try? unpackMsgPack(data), case .double(let rttValue) = value {
            self.rtt = rttValue
            self.keepaliveInterval = LinkConstants.keepaliveInterval(forRTT: rttValue)
        }

        // Transition to active
        lastInbound = Date()
        transitionState(to: .active)

        // Start keep-alive and watchdog
        startKeepalive()
        startWatchdog()

        // Trigger link established callback
        if let callback = linkEstablishedCallback {
            await callback(self)
        }
    }

    /// Complete responder key derivation (call before processLRRTT).
    ///
    /// Derives the shared encryption key using ECDH between our ephemeral
    /// private key and the peer's ephemeral public key from the LINKREQUEST.
    ///
    /// - Throws: `LinkError.keyDerivationFailed` on crypto failure
    public func deriveResponderKeys() throws {
        guard !initiator else {
            throw LinkError.invalidState(expected: "responder", actual: "initiator")
        }

        try deriveSharedKey()
    }

    // MARK: - State Observation

    /// AsyncStream for observing link state changes.
    ///
    /// Yields the current state immediately upon subscription, then yields
    /// each subsequent state change. The stream finishes when the link closes.
    ///
    /// - Returns: AsyncStream that yields LinkState values
    public var stateUpdates: AsyncStream<LinkState> {
        AsyncStream { continuation in
            self.stateContinuation = continuation
            continuation.yield(self.isSendingLRRTT ? .handshake : self.state)

            continuation.onTermination = { @Sendable _ in
                // Cleanup if needed
            }
        }
    }

    /// Transition to a new state.
    ///
    /// State transitions are validated to ensure they follow the expected
    /// lifecycle: pending -> handshake -> active -> stale -> closed.
    /// The closed state is terminal; no transitions out of it are allowed.
    ///
    /// - Parameter newState: Target state
    private func transitionState(to newState: LinkState) {
        guard state != newState else { return }

        // Validate transition (pending -> handshake -> active -> stale -> closed)
        // Note: closed is terminal, no transitions out of it
        guard !state.isTerminal else {
            let linkIdHex = linkId.prefix(8).map { String(format: "%02x", $0) }.joined()
            linkLogger.debug("Link \(linkIdHex, privacy: .public) ignoring transition \(String(describing: self.state), privacy: .public) -> \(String(describing: newState), privacy: .public) (terminal state)")
            return
        }

        let linkIdHex = linkId.prefix(8).map { String(format: "%02x", $0) }.joined()
        linkLogger.info("Link \(linkIdHex, privacy: .public) transitioning: \(String(describing: self.state), privacy: .public) -> \(String(describing: newState), privacy: .public)")
        state = newState
        if newState.isEstablished || newState.isTerminal { stopEstablishmentTimeout() }
        if isSendingLRRTT, newState == .active { return }
        stateContinuation?.yield(newState)
    }

    // MARK: - Establishment timeout

    /// Close the link after `timeout` unless it has come up by then.
    ///
    /// The watchdog starts only once a link is active, so until this ran out
    /// nothing ended a link that someone opened and never finished setting up.
    /// Python's watchdog covers the handshake too (`Link.__watchdog_job`).
    func startEstablishmentTimeout(_ timeout: TimeInterval) {
        guard !state.isEstablished, !state.isTerminal else { return }
        establishmentDeadline = Date().addingTimeInterval(timeout)
        establishmentTask?.cancel()
        establishmentTask = Task { [weak self] in
            try? await Task.sleep(for: .seconds(timeout))
            guard !Task.isCancelled else { return }
            await self?.establishmentTimedOut()
        }
    }

    private func establishmentTimedOut() {
        guard !state.isEstablished else { return }
        close(reason: .timeout)
    }

    private func stopEstablishmentTimeout() {
        establishmentDeadline = nil
        establishmentTask?.cancel()
        establishmentTask = nil
    }

    // MARK: - Handshake

    /// Get the LINKREQUEST packet to send.
    ///
    /// Creates a packet ready for transmission over the transport layer.
    /// This should only be called once when the link is in pending state.
    /// Only valid for initiator links.
    ///
    /// - Returns: Packet ready for transport
    /// - Throws: `LinkError.alreadyEstablished` if link is not pending
    /// - Throws: `LinkError.notActive` if called on a responder link
    public func getLinkRequestPacket() throws -> Packet {
        guard state == .pending else {
            throw LinkError.alreadyEstablished
        }

        guard let req = request else {
            throw LinkError.notActive  // Responder links don't have a request to send
        }

        return req.packet()
    }

    /// Mark LINKREQUEST as sent, start handshake.
    ///
    /// Records the send timestamp for RTT measurement and transitions
    /// the link state to handshake.
    public func markRequestSent() {
        guard state == .pending else { return }

        requestSentAt = Date()
        transitionState(to: .handshake)
    }

    /// Process received PROOF packet.
    ///
    /// Validates the PROOF signature, extracts the peer's ephemeral key,
    /// measures RTT, derives the shared encryption key, sends LRRTT packet,
    /// and transitions to active state.
    ///
    /// The LRRTT (Link Request RTT) packet is essential for link establishment:
    /// it triggers the responder's link_established callback, completing the
    /// handshake from the responder's perspective.
    ///
    /// - Parameters:
    ///   - proofData: Raw PROOF packet data (99+ bytes)
    ///   - interfaceId: Where the proof came in, which is where the link's
    ///     packets go out.
    ///   - willActivate: Called once the proof has checked out and the keys are
    ///     ready, before anyone can see the link as active or the other end is
    ///     told. What the link hears next can arrive within milliseconds.
    /// - Throws: `LinkError.invalidState` if not in handshake state
    /// - Throws: `LinkError.invalidProof` if validation fails
    /// - Throws: `LinkError.keyDerivationFailed` if ECDH fails
    public func processProof(
        _ proofData: Data,
        from interfaceId: String? = nil,
        willActivate: (@Sendable () async -> Void)? = nil
    ) async throws {
        let linkIdHex = linkId.prefix(8).map { String(format: "%02x", $0) }.joined()
        linkLogger.info("processProof called for link \(linkIdHex, privacy: .public), state=\(String(describing: self.state), privacy: .public)")
        linkLogger.debug("proofData length: \(proofData.count, privacy: .public) bytes")

        guard state == .handshake, !proofAccepted else {
            linkLogger.error("Not in handshake state, currently \(String(describing: self.state), privacy: .public)")
            throw LinkError.invalidState(expected: "handshake", actual: "\(state)")
        }

        // Parse PROOF
        linkLogger.debug("Parsing PROOF data...")
        let proof = try LinkProof(from: proofData)
        linkLogger.debug("PROOF parsed successfully")

        // Validate signature against destination's identity
        guard let destIdentity = destination.identity else {
            linkLogger.error("Destination has no identity")
            throw LinkError.invalidProof(reason: "Destination has no identity for verification")
        }

        linkLogger.debug("Validating PROOF signature against destination identity...")
        try proof.validate(linkId: linkId, destinationIdentity: destIdentity)
        linkLogger.info("PROOF signature validated")

        // Extract confirmed MTU from PROOF signaling
        let (confirmedMtu, _) = IncomingLinkRequest.decodeSignaling(proof.signaling)
        if confirmedMtu > 0 {
            self.mtu = Int(confirmedMtu)
            updateMdu()
            linkLogger.info("MTU negotiated: \(self.mtu, privacy: .public), MDU=\(self.mdu, privacy: .public)")
        }

        // Store peer's ephemeral key
        peerEncryptionPublicKey = proof.peerEncryptionPublicKey
        let peerKeyHex = proof.peerEncryptionPublicKey.rawRepresentation.prefix(8).map { String(format: "%02x", $0) }.joined()
        linkLogger.debug("Peer encryption key stored: \(peerKeyHex, privacy: .public)...")

        // Measure RTT
        if let sentAt = requestSentAt {
            rtt = Date().timeIntervalSince(sentAt)
            keepaliveInterval = LinkConstants.keepaliveInterval(forRTT: rtt)
            linkLogger.info("RTT measured: \(String(format: "%.3f", self.rtt), privacy: .public)s")
        }

        // Derive shared key
        linkLogger.debug("Deriving shared key...")
        try deriveSharedKey()
        linkLogger.info("Shared key derived successfully")

        proofAccepted = true
        if let interfaceId { setAttachedInterface(interfaceId) }
        await willActivate?()
        // Closed meanwhile, by whoever opened it or by its timeout.
        guard state == .handshake else {
            throw LinkError.invalidState(expected: "handshake", actual: "\(state)")
        }

        // Transition to active
        lastInbound = Date()
        lastProof = Date() // L10: Track proof receipt for stale detection
        linkLogger.debug("Transitioning to active state...")
        isSendingLRRTT = true
        transitionState(to: .active)

        // Send LRRTT packet to complete handshake from responder's perspective
        // This triggers the responder's link_established callback
        // Anyone waiting for the link hears that it is up only once the LRRTT
        // has gone. A request sent ahead of it reaches a responder that is
        // still in its handshake, which drops it without a word. Python calls
        // link_established after sending it, too (Link.py `validate_proof`).
        linkLogger.debug("Sending LRRTT packet...")
        defer {
            isSendingLRRTT = false
            if state == .active { stateContinuation?.yield(.active) }
        }
        try await sendLRRTT()
        linkLogger.debug("LRRTT sent")

        // Start keep-alive and watchdog
        startKeepalive()
        startWatchdog()
        linkLogger.info("Link \(linkIdHex, privacy: .public) fully established")
    }

    /// Send LRRTT (Link Request RTT) packet to responder.
    ///
    /// The LRRTT packet contains the msgpack-encoded RTT measurement.
    /// When the responder receives and decrypts this packet, it triggers
    /// their link_established callback, completing the handshake.
    ///
    /// - Throws: `LinkError.notActive` if no send callback is set
    /// - Throws: `LinkError.encryptionFailed` if encryption fails
    private func sendLRRTT() async throws {
        let linkIdHex = linkId.prefix(8).map { String(format: "%02x", $0) }.joined()
        linkLogger.debug("sendLRRTT called for link \(linkIdHex, privacy: .public), sendCallback set: \(self.sendCallback != nil, privacy: .public)")

        // Encode RTT as msgpack double
        let rttData = packMsgPack(.double(rtt))
        linkLogger.debug("LRRTT rttData=\(rttData.count, privacy: .public) bytes, rtt=\(self.rtt, privacy: .public)")

        // Encrypt the RTT data
        let encrypted = try encrypt(rttData)
        linkLogger.debug("LRRTT encrypted=\(encrypted.count, privacy: .public) bytes")

        // Build LRRTT packet
        // Header: HEADER_1, hasContext, BROADCAST, LINK destination, DATA type
        let header = PacketHeader(
            headerType: .header1,
            hasContext: true,
            transportType: .broadcast,
            destinationType: .link,
            packetType: .data,
            hopCount: 0
        )

        let packet = Packet(
            header: header,
            destination: linkId,
            context: LinkConstants.CONTEXT_LRRTT,
            data: encrypted
        )

        let packetBytes = packet.encode()
        linkLogger.debug("LRRTT packet=\(packetBytes.count, privacy: .public) bytes, context=0x\(String(format: "%02x", LinkConstants.CONTEXT_LRRTT), privacy: .public)")

        // Send via callback if available, otherwise store for manual send
        if let send = sendCallback {
            linkLogger.debug("Sending LRRTT via callback...")
            try await send(packetBytes)
            linkLogger.debug("LRRTT sent successfully")
        } else {
            // If no callback, caller must handle sending manually
            // Store packet for getLRRTTPacket() to retrieve
            linkLogger.debug("No sendCallback, storing LRRTT for manual retrieval")
            pendingLRRTTPacket = packet
        }
    }

    /// Pending LRRTT packet when no send callback is set.
    private var pendingLRRTTPacket: Packet?

    /// Get the pending LRRTT packet if no send callback was set.
    ///
    /// When no send callback is configured, the LRRTT packet is stored
    /// for manual retrieval and sending by the caller.
    ///
    /// - Returns: The LRRTT packet, or nil if already sent via callback
    public func getLRRTTPacket() -> Packet? {
        let packet = pendingLRRTTPacket
        pendingLRRTTPacket = nil
        return packet
    }

    // MARK: - Key Derivation

    /// Derive shared key from ECDH exchange.
    ///
    /// Performs X25519 ECDH with our ephemeral private key and the peer's
    /// ephemeral public key, then derives a 64-byte key using HKDF with
    /// the link ID as salt.
    ///
    /// For initiators: Uses request.ephemeralEncryptionPrivateKey
    /// For responders: Uses responderEphemeralEncryptionPrivateKey
    ///
    /// - Throws: `LinkError.keyDerivationFailed` on crypto failure
    private func deriveSharedKey() throws {
        guard let peerPublicKey = peerEncryptionPublicKey else {
            throw LinkError.keyDerivationFailed
        }

        // Get our ephemeral private key (different for initiator vs responder)
        let ourPrivateKey: Curve25519.KeyAgreement.PrivateKey
        if let req = request {
            // Initiator: use request's ephemeral key
            ourPrivateKey = req.ephemeralEncryptionPrivateKey
        } else if let responderKey = responderEphemeralEncryptionPrivateKey {
            // Responder: use responder's ephemeral key
            ourPrivateKey = responderKey
        } else {
            throw LinkError.keyDerivationFailed
        }

        do {
            // Perform ECDH
            let sharedSecret = try ourPrivateKey.sharedSecretFromKeyAgreement(
                with: peerPublicKey
            )

            // Convert SharedSecret to Data for HKDF
            let sharedSecretData = sharedSecret.withUnsafeBytes { Data($0) }

            // Derive 64-byte key using HKDF
            // Salt: linkId, Context: nil (RNS standard)
            derivedKey = KeyDerivation.deriveKey(
                length: 64,
                inputKeyMaterial: sharedSecretData,
                salt: linkId,
                context: nil
            )

            guard let key = derivedKey else {
                throw LinkError.keyDerivationFailed
            }

            // Create Token for encryption
            token = try Token(derivedKey: key)

        } catch let error as LinkError {
            throw error
        } catch {
            throw LinkError.keyDerivationFailed
        }
    }

    // MARK: - Encryption

    /// Encrypt data for sending over link.
    ///
    /// Uses the Token created after ECDH key exchange to encrypt data
    /// with AES-256-CBC and HMAC-SHA256 authentication.
    ///
    /// - Parameter plaintext: Data to encrypt
    /// - Returns: Encrypted data in Token format
    /// - Throws: `LinkError.notActive` if link not established
    /// - Throws: `LinkError.encryptionNotReady` if Token not created
    /// - Throws: `LinkError.encryptionFailed` if encryption fails
    public func encrypt(_ plaintext: Data) throws -> Data {
        guard state.isEstablished else {
            throw LinkError.notActive
        }

        guard let token = token else {
            throw LinkError.encryptionNotReady
        }

        do {
            lastOutbound = Date()
            return try token.encrypt(plaintext)
        } catch {
            throw LinkError.encryptionFailed(reason: error.localizedDescription)
        }
    }

    /// Decrypt data received over link.
    ///
    /// Uses the Token created after ECDH key exchange to verify and decrypt
    /// data received from the peer.
    ///
    /// Note: No state check — the responder must decrypt LRRTT while still
    /// in `.handshake` state (before processLRRTT transitions to `.active`).
    /// Python's Link.decrypt() has no state guard either. The token guard
    /// is sufficient: if keys have been derived, decryption should work.
    ///
    /// - Parameter ciphertext: Encrypted data in Token format
    /// - Returns: Decrypted plaintext
    /// - Throws: `LinkError.encryptionNotReady` if Token not created
    /// - Throws: `LinkError.decryptionFailed` if decryption fails
    public func decrypt(_ ciphertext: Data) throws -> Data {
        guard let token = token else {
            throw LinkError.encryptionNotReady
        }

        do {
            let plaintext = try token.decrypt(ciphertext)
            stampInboundActivity()
            return plaintext
        } catch {
            throw LinkError.decryptionFailed(reason: error.localizedDescription)
        }
    }

    /// Record that something arrived on this link.
    ///
    /// One place, so every inbound path stamps liveness the same way and a new
    /// packet context cannot quietly fail to. Python does this once at the top
    /// of `Link.__receive`, which is why it cannot have this bug.
    ///
    /// Recovering from stale is part of it, and part of Python's too
    /// (`if self.status == Link.STALE: self.status = Link.ACTIVE`, Link.py:464):
    /// traffic arriving is exactly the evidence that the link is not stale
    /// after all.
    func stampInboundActivity() {
        lastInbound = Date()
        if state == .stale {
            transitionState(to: .active)
        }
    }

    // MARK: - Send Callback

    /// Set the callback for sending packets over the link.
    ///
    /// This callback is used by the keep-alive mechanism to send encrypted
    /// keep-alive packets over the transport layer.
    ///
    /// - Parameter callback: Async closure that sends data
    public func setSendCallback(_ callback: @escaping (Data) async throws -> Void) {
        self.sendCallback = callback
    }

    /// Set the interface this link is attached to (H2).
    /// Called by transport when link is established (request or proof).
    public func setAttachedInterface(_ id: String) {
        attachedInterfaceId = id
    }

    func setRequestInterface(_ id: String?) {
        requestInterfaceId = id
    }

    #if DEBUG
    /// Test-only helper that forces the link's state without running the
    /// full LRRTT handshake. Skips the `transitionState` validity guard
    /// so unit tests can stand a link up directly in `.active` and
    /// exercise APIs (like `provePacket`) that gate on
    /// `state.isEstablished`. Not for production use — wrapping this in
    /// `#if DEBUG` keeps it out of release builds entirely.
    func _setStateForTesting(_ newState: LinkState) {
        state = newState
    }
    #endif

    // MARK: - Keep-Alive

    /// Start the keep-alive task.
    ///
    /// Called after link becomes active. Periodically sends encrypted
    /// keep-alive packets to maintain link liveness.
    private func startKeepalive() {
        keepaliveTask?.cancel()
        // H1: Only initiator sends periodic keepalives. Responder echoes on receipt.
        guard initiator else { return }
        let linkHex = linkId.prefix(8).map { String(format: "%02x", $0) }.joined()
        linkLogger.info("Starting keepalive for \(linkHex, privacy: .public), interval=\(self.keepaliveInterval, privacy: .public)s, initiator=\(self.initiator, privacy: .public)")

        keepaliveTask = Task { [weak self] in
            while !Task.isCancelled {
                guard let self = self else { break }

                // Sleep for keepalive interval
                let interval = await self.keepaliveInterval
                try? await Task.sleep(for: .seconds(interval))

                // Check if still active
                guard !Task.isCancelled else { break }
                let currentState = await self.state
                guard currentState.isEstablished else { break }

                // Send keep-alive
                await self.sendKeepalive()
            }
        }
    }

    /// Send a keep-alive packet.
    ///
    /// Sends a single-byte keep-alive marker (0xFF for initiator,
    /// 0xFE for responder) to the peer. NOT encrypted, matching Python RNS.
    /// Python Packet.pack() treats KEEPALIVE context as passthrough (no encryption).
    private var keepaliveSendCount: Int = 0
    private func sendKeepalive() async {
        guard state.isEstablished else { return }
        guard let send = sendCallback else {
            linkLogger.warning("No sendCallback, can't send keepalive")
            return
        }

        // Keep-alive content: 0xFF for initiator, 0xFE for responder
        // NOT encrypted - Python RNS sends keepalive as raw bytes
        let keepaliveData = Data([initiator ? LinkConstants.KEEPALIVE_INITIATOR : LinkConstants.KEEPALIVE_RESPONDER])

        do {
            // Build keep-alive packet (data is NOT encrypted per Python RNS)
            let header = PacketHeader(
                headerType: .header1,
                hasContext: true,
                transportType: .broadcast,
                destinationType: .link,
                packetType: .data,
                hopCount: 0
            )

            let packet = Packet(
                header: header,
                destination: linkId,
                context: LinkConstants.CONTEXT_KEEPALIVE,
                data: keepaliveData
            )

            let encoded = packet.encode()
            try await send(encoded)
            keepaliveSendCount += 1
            lastOutbound = Date()
            let linkHex = linkId.prefix(8).map { String(format: "%02x", $0) }.joined()
            linkLogger.debug("Keepalive sent #\(self.keepaliveSendCount, privacy: .public) for \(linkHex, privacy: .public), byte=0x\(String(format: "%02x", keepaliveData[0]), privacy: .public), pktLen=\(encoded.count, privacy: .public)")
        } catch {
            let linkHex = linkId.prefix(8).map { String(format: "%02x", $0) }.joined()
            linkLogger.error("Keepalive failed for \(linkHex, privacy: .public): \(error, privacy: .public)")
        }
    }

    /// Process received keep-alive packet.
    ///
    /// Updates the last inbound timestamp and recovers from stale state
    /// if a valid keep-alive response is received.
    ///
    /// - Parameter data: Decrypted keep-alive content (1 byte)
    public func processKeepalive(_ data: Data) {
        guard data.count == 1 else { return }

        let byte = data[data.startIndex]

        // Initiator receives 0xFE (responder acknowledgment)
        // Responder receives 0xFF (initiator keep-alive)
        if (initiator && byte == LinkConstants.KEEPALIVE_RESPONDER) ||
           (!initiator && byte == LinkConstants.KEEPALIVE_INITIATOR) {
            lastInbound = Date()

            // If we were stale, recover to active
            if state == .stale {
                transitionState(to: .active)
            }
        }

        // H1: Responder echoes 0xFE when receiving initiator's 0xFF
        if !initiator && byte == LinkConstants.KEEPALIVE_INITIATOR {
            Task { [weak self] in await self?.sendKeepalive() }
        }
    }

    /// Stop keep-alive task.
    private func stopKeepalive() {
        keepaliveTask?.cancel()
        keepaliveTask = nil
    }

    // MARK: - Watchdog

    /// Start the watchdog task for stale detection.
    ///
    /// Called after link becomes active. Periodically checks link liveness
    /// and transitions to stale/closed states as needed.
    private func startWatchdog() {
        watchdogTask?.cancel()

        watchdogTask = Task { [weak self] in
            while !Task.isCancelled {
                guard let self = self else { break }

                // Sleep for watchdog interval
                try? await Task.sleep(for: .seconds(LinkConstants.WATCHDOG_MAX_SLEEP))

                // Check if still running
                guard !Task.isCancelled else { break }

                await self.checkLiveness()
                await self.startResourceSweep()
            }
        }
    }

    /// Check transfer deadlines every quarter second until no transfer is left.
    ///
    /// The deadlines are often shorter than the five seconds between liveness
    /// checks, and a part lost on Wi-Fi used to wait for the next of those.
    private func startResourceSweep() {
        guard resourceSweepTask == nil, state.isEstablished,
              !(outboundResources.isEmpty && inboundResources.isEmpty) else { return }
        resourceSweepTask = Task { [weak self] in
            while !Task.isCancelled {
                try? await Task.sleep(for: .milliseconds(250))
                guard !Task.isCancelled, let self, await self.sweepWhileTransferring() else { return }
            }
        }
    }

    /// One pass. False when there is nothing left to watch.
    private func sweepWhileTransferring() async -> Bool {
        await sweepResourceDeadlines()
        if await currentTransfer?.state.isTerminal ?? true { await offerNextTransfer() }
        if state.isEstablished, !(outboundResources.isEmpty && inboundResources.isEmpty) { return true }
        resourceSweepTask = nil
        return false
    }

    /// Give every resource on this link one watchdog pass, and conclude the
    /// ones that have run out of patience.
    ///
    /// Python gives each resource its own thread for this. Here the link
    /// already runs a timer for its own staleness and already owns both
    /// resource dictionaries and the callbacks, so the pass rides along on it —
    /// a phone should not spend a task per in-flight attachment, and the
    /// decisions are identical either way.
    ///
    /// The conclusion is the point. `resourceConcluded` is what LXMF listens to
    /// in order to re-queue a message whose transfer died (`LXMRouter`'s
    /// `handleOutboundResourceFailed`), and until now nothing ever put a
    /// resource into a state that would fire it — so a stalled attachment was
    /// never retried and never reported, on either side.
    /// - Parameter now: the moment to judge deadlines against. Injectable for
    ///   the same reason `Resource.watchdogTick(now:)` already takes one: this
    ///   pass is driven by a timer a unit test cannot wait out, and hardcoding
    ///   `Date()` is what left it executed by no test at all.
    private func sweepResourceDeadlines(now: Date = Date()) async {
        guard state.isEstablished else { return }

        for (hash, resource) in outboundResources {
            guard await resource.watchdogTick(now: now, rtt: rtt) == .failed else { continue }
            let hex = hash.prefix(8).map { String(format: "%02x", $0) }.joined()
            linkLogger.warning("Outbound resource \(hex, privacy: .public) timed out; concluding as failed")
            outboundResources.removeValue(forKey: hash)

            // A split transfer concludes against its HEAD, not against whichever
            // internal segment happened to time out.
            //
            // LXMF registers the first segment's hash and tracks the message by
            // it (`pendingResourceDeliveries`, LXMRouter+Delivery). Segments two
            // and up are this layer's business and LXMF has never heard of them,
            // so concluding one of those hands `handleOutboundResourceFailed` a
            // hash it cannot map — it logs "no pending message mapping" and
            // returns, and the message stays in `.sending` forever. Which is the
            // precise hang this watchdog exists to end, reintroduced for every
            // attachment over a megabyte.
            let toConclude = dropOutboundTransfer(of: hash) ?? resource
            await toConclude.concludeLinkClosed()
            await concludeOutbound(toConclude)
        }

        for (hash, resource) in inboundResources {
            guard await resource.watchdogTick(now: now, rtt: rtt) == .failed else { continue }
            let hex = hash.prefix(8).map { String(format: "%02x", $0) }.joined()
            linkLogger.warning("Inbound resource \(hex, privacy: .public) timed out; concluding as failed")
            inboundResources.removeValue(forKey: hash)

            // And drop whatever earlier segments of this transfer were already
            // assembled. `inboundSegmentAssemblies` accumulates each completed
            // segment's plaintext under the chain's `original_hash`, so a split
            // transfer that dies on its last segment was leaving every megabyte
            // before it resident — held by a dictionary keyed on a transfer that
            // will never complete, with nothing that would ever remove the entry.
            let chainKey = await resource.originalHash ?? hash
            if let dropped = inboundSegmentAssemblies.removeValue(forKey: chainKey) {
                linkLogger.warning("Discarded \(dropped.received, privacy: .public) assembled segment(s), \(dropped.data.count, privacy: .public) bytes, from the failed transfer")
            }

            await resourceCallbacks?.resourceConcluded(resource)
        }

        await dropStaleAssemblies(now: now)
        updateInboundHeld()
    }

    /// Report the end of an outbound transfer, and give the next one its turn.
    ///
    /// Reported first: a listener that closes the link over it leaves nothing
    /// to offer.
    private func concludeOutbound(_ head: Resource) async {
        lastOfferUnanswered = await head.offerWentUnanswered
        await resourceCallbacks?.resourceConcluded(head)
        guard currentTransfer === head || currentTransfer == nil else { return }
        currentTransfer = nil
        await offerNextTransfer()
    }

    /// Advertise the transfer that has waited longest, once none is running.
    private func offerNextTransfer() async {
        if let currentTransfer, await !currentTransfer.state.isTerminal { return }
        while state.isEstablished, !waitingTransfers.isEmpty {
            let hash = waitingTransfers.removeFirst()
            guard let resource = outboundResources[hash] else { continue }
            currentTransfer = resource
            do {
                try await resource.sendAdvertisement(linkMDU: LinkConstants.LINK_MDU)
                return
            } catch {
                linkLogger.error("Advertising a waiting resource failed: \(error, privacy: .public); concluding it")
                outboundResources.removeValue(forKey: hash)
                outboundSegmentChains.removeValue(forKey: hash)
                await resource.concludeLinkClosed()
                await resourceCallbacks?.resourceConcluded(resource)
                guard currentTransfer === resource else { return }
                currentTransfer = nil
            }
        }
    }

    /// Forget every segment of the split transfer that `hash` belongs to.
    ///
    /// - Returns: The transfer's head, which stands for all of it, or nil if
    ///   `hash` is not part of a split transfer.
    private func dropOutboundTransfer(of hash: Data) -> Resource? {
        guard let head = outboundSegmentChains[hash]?.head else { return nil }
        for (segmentHash, chain) in outboundSegmentChains where chain.head === head {
            outboundSegmentChains[segmentHash] = nil
            outboundResources[segmentHash] = nil
            heldLastParts[segmentHash] = nil
            segmentsOnFastLink.remove(segmentHash)
            upcomingSegments.removeValue(forKey: segmentHash)?.task.cancel()
            outboundResources[chain.originalHash] = nil
        }
        return head
    }

    /// Check link liveness and transition to stale/closed if needed.
    ///
    /// Called periodically by the watchdog task. Detects stale links based
    /// on elapsed time since last inbound traffic.
    private func checkLiveness() {
        guard state.isEstablished else { return }

        guard let lastIn = lastInbound else {
            // No inbound traffic yet - use request sent time
            guard let sentAt = requestSentAt else { return }

            let elapsed = Date().timeIntervalSince(sentAt)
            let timeout = LinkConstants.ESTABLISHMENT_TIMEOUT_PER_HOP * 5 // Assume 5 hop max

            if elapsed > timeout {
                close(reason: .timeout)
            }
            return
        }

        // L10: Consider lastProof as activity alongside lastInbound
        let lastActivity = [lastInbound, lastProof].compactMap { $0 }.max() ?? lastIn
        let elapsed = Date().timeIntervalSince(lastActivity)
        let staleTime = keepaliveInterval * 2.0

        if state == .active && elapsed > staleTime {
            // Transition to stale
            transitionState(to: .stale)
        } else if state == .stale && elapsed > (staleTime + rtt * LinkConstants.KEEPALIVE_TIMEOUT_FACTOR + LinkConstants.STALE_GRACE) {
            // M8: Stale grace includes RTT-proportional timeout (Python: rtt * KEEPALIVE_TIMEOUT_FACTOR + STALE_GRACE)
            close(reason: .timeout)
        }
    }

    /// Stop watchdog task.
    private func stopWatchdog() {
        watchdogTask?.cancel()
        watchdogTask = nil
    }

    deinit {
        inboundBudget?.setHeld(0, by: inboundBudgetID)
    }

    // MARK: - Inbound limits

    /// Limit what this link accepts from its peer. Responses to requests made
    /// from this side are not limited: they were asked for.
    public func setInboundTransferBudget(_ budget: InboundTransferBudget?) {
        inboundBudget?.setHeld(0, by: inboundBudgetID)
        inboundBudget = budget
        updateInboundHeld()
    }

    /// Everything inbound this link holds, apart from one resource.
    private func inboundHeld(without hash: Data? = nil) -> Int {
        inboundSegmentBytes.reduce(0) { $1.key == hash ? $0 : $0 + $1.value }
            + inboundSegmentAssemblies.values.reduce(0) { $0 + $1.data.count }
            + deliveringBytes
    }

    /// Tell the budget what is held now. Called after anything is let go.
    private func updateInboundHeld() {
        guard let inboundBudget else { return }
        inboundSegmentBytes = inboundSegmentBytes.filter { inboundResources[$0.key] != nil }
        inboundBudget.setHeld(inboundHeld(), by: inboundBudgetID)
    }

    /// Drop split transfers whose next segment never came. A keepalive can
    /// hold a link open for good, and nothing else would let them go.
    private func dropStaleAssemblies(now: Date) async {
        guard !inboundSegmentAssemblies.isEmpty else { return }
        var arriving = Set<Data>()
        for (hash, resource) in inboundResources {
            arriving.insert(await resource.originalHash ?? hash)
        }
        for (key, assembly) in inboundSegmentAssemblies
        where !arriving.contains(key) && now.timeIntervalSince(assembly.updatedAt) > Self.inboundAssemblyTimeout {
            inboundSegmentAssemblies.removeValue(forKey: key)
            linkLogger.warning("Dropped a split transfer with no next segment (\(assembly.received, privacy: .public) of \(assembly.totalSegments, privacy: .public) held)")
        }
    }

    // MARK: - Teardown

    /// Close the link.
    ///
    /// Sends a LINKCLOSE packet to the remote peer (if link was active),
    /// stops keep-alive and watchdog tasks, transitions to closed state,
    /// and finishes the state observation stream.
    /// Once closed, the link cannot be reused.
    ///
    /// - Parameter reason: Reason for closing (defaults to initiatorClosed)
    public func close(reason: TeardownReason = .initiatorClosed) {
        guard !state.isTerminal else { return }

        // Send LINKCLOSE to remote peer if link was active
        // Python RNS sends encrypted(link_id) with context LINKCLOSE
        // Encrypt BEFORE state transition (encrypt() checks state.isEstablished)
        if state.isEstablished, let send = sendCallback, let token = token {
            let linkIdCopy = linkId
            if let encrypted = try? token.encrypt(linkIdCopy) {
                let header = PacketHeader(
                    headerType: .header1,
                    hasContext: true,
                    transportType: .broadcast,
                    destinationType: .link,
                    packetType: .data,
                    hopCount: 0
                )
                let packet = Packet(
                    header: header,
                    destination: linkIdCopy,
                    context: LinkConstants.CONTEXT_LINKCLOSE,
                    data: encrypted
                )
                let packetBytes = packet.encode()
                Task {
                    try? await send(packetBytes)
                }
            }
        }

        // Conclude every transfer this link was carrying, before the thing that
        // could have concluded them is stopped.
        //
        // Python's `link_closed()` cancels each incoming and outgoing resource
        // (Link.py:685-687). This did neither, and then `stopWatchdog()` killed
        // the only mechanism that could have noticed — so a link that dropped
        // mid-transfer left the message hanging forever with no error and no
        // retry. That is the exact symptom the resource watchdog was written to
        // remove, arriving by the commonest route of all, and the watchdog did
        // not cover it.
        var stranded = Array(outboundResources.values) + Array(inboundResources.values)

        // A split transfer's head is not in `outboundResources` once its first
        // segment has been proven — from then on the table holds only the
        // segment currently in flight, and the head lives in the chain. The
        // head is the object LXMF registered and tracks, so without this a
        // >1 MiB attachment interrupted by a link drop stays exactly as
        // stranded as it was before any of this.
        for chain in outboundSegmentChains.values where chain.segmentIndex > 1
            && !stranded.contains(where: { $0 === chain.head }) {
            stranded.append(chain.head)
        }

        outboundResources.removeAll()
        waitingTransfers.removeAll()
        currentTransfer = nil
        let behindSilence = lastOfferUnanswered
        inboundResources.removeAll()
        outboundSegmentChains.removeAll()
        upcomingSegments.values.forEach { $0.task.cancel() }
        upcomingSegments.removeAll()
        heldLastParts.removeAll()
        segmentsOnFastLink.removeAll()
        resourceSweepTask?.cancel()
        resourceSweepTask = nil
        // Partly-assembled inbound split transfers go with them. They are
        // keyed by a chain that cannot continue once the link is gone, and
        // nothing else would ever remove them.
        inboundSegmentAssemblies.removeAll()
        updateInboundHeld()
        if !stranded.isEmpty {
            linkLogger.warning("Link closing with \(stranded.count, privacy: .public) transfer(s) in flight; concluding them as failed")
            let callbacks = resourceCallbacks
            Task {
                for resource in stranded {
                    await resource.concludeLinkClosed(behindSilence: behindSilence)
                    await callbacks?.resourceConcluded(resource)
                }
            }
        }

        // Nor can an answer come. Left alone, a request waited out its own
        // timeout on a link that was gone: 120 s for a mailbox sync, in which
        // no other sync could start. Hail patch, 22 Dec 2026.
        let unanswered = pendingRequests
        pendingRequests.removeAll()
        if !unanswered.isEmpty {
            Task {
                for receipt in unanswered { await receipt.markFailed(reason: "The link closed") }
            }
        }

        stopKeepalive()
        stopWatchdog()

        transitionState(to: .closed(reason: reason))
        stateContinuation?.finish()

        // Fire close callback asynchronously so callers of close() aren't blocked
        if let cb = closeCallback {
            closeCallback = nil  // clear to prevent double-fire
            Task { await cb(reason) }
        }
    }

    // MARK: - Resource Management

    /// Test seam: put a resource into the outbound table without a wire.
    ///
    /// `sendResource` needs a handshaken link with an encryption token, which a
    /// unit test has no way to produce — but the close-and-conclude path is
    /// exactly the one that was silently dropping transfers, so it needs a test.
    internal func registerOutboundResourceForTesting(_ resource: Resource) async {
        let hash = await resource.hash ?? Data([0xAB, 0xCD])
        outboundResources[hash] = resource
    }

    /// Test seam: the inbound half of the same thing.
    internal func registerInboundResourceForTesting(_ resource: Resource) async {
        let hash = await resource.hash ?? Data([0xAB, 0xCD])
        inboundResources[hash] = resource
    }

    /// Test seam: register a split transfer mid-chain, as `advanceSegmentChain`
    /// leaves it — the segment in flight in `outboundResources`, and the chain
    /// (which is what carries the head) beside it.
    internal func registerSegmentChainForTesting(
        segment: Resource,
        head: Resource,
        segmentIndex: Int,
        totalSegments: Int,
        originalHash: Data,
        payload: Data
    ) async {
        let hash = await segment.hash ?? Data([0xAB, 0xCD])
        outboundResources[hash] = segment
        outboundSegmentChains[hash] = OutboundSegmentChain(
            payload: .data(payload),
            requestId: nil,
            isResponse: false,
            originalHash: originalHash,
            totalSegments: totalSegments,
            segmentIndex: segmentIndex,
            head: head
        )
    }

    /// Test seam: seed a partly-assembled inbound split transfer.
    internal func registerInboundAssemblyForTesting(
        chainKey: Data, bytes: Int, received: Int, totalSegments: Int
    ) {
        inboundSegmentAssemblies[chainKey] = InboundSegmentAssembly(
            data: Data(repeating: 0x5A, count: bytes),
            received: received,
            totalSegments: totalSegments
        )
    }

    /// Test seam: how many partly-assembled inbound transfers are being held.
    internal var heldInboundAssemblyCountForTesting: Int { inboundSegmentAssemblies.count }

    /// Test seam: run one pass of the resource deadline sweep.
    ///
    /// The sweep is driven by the link watchdog's timer, which a unit test
    /// cannot wait out — so nothing executed it, including the segment-chain
    /// head substitution that stops LXMF being handed a hash it cannot map.
    internal func sweepResourceDeadlinesForTesting(now: Date = Date()) async {
        await sweepResourceDeadlines(now: now)
    }

    /// Test seam: put the link into `.active` without a handshake.
    ///
    /// `sweepResourceDeadlines` is gated on `state.isEstablished` — correctly,
    /// since a pending link has no transfers — so a test that skips the
    /// handshake gets an empty sweep and an assertion that passes for the wrong
    /// reason.
    internal func forceActiveForTesting() {
        transitionState(to: .active)
    }

    /// Resources still going out on this link.
    var outboundResourceCount: Int { outboundResources.count }

    /// Test seam: whether a resource is still being tracked.
    internal func tracksOutboundResourceForTesting(_ hash: Data) -> Bool {
        outboundResources[hash] != nil
    }

    /// Set the resource acceptance strategy.
    ///
    /// - Parameter strategy: ResourceStrategy to use
    public func setResourceStrategy(_ strategy: ResourceStrategy) {
        self.resourceStrategy = strategy
    }

    /// Set the resource callbacks for transfer notifications.
    ///
    /// - Parameter callbacks: Callback handler conforming to ResourceCallbacks
    public func setResourceCallbacks(_ callbacks: (any ResourceCallbacks)?) {
        self.resourceCallbacks = callbacks
    }

    /// Send a plaintext payload over the link as a single DATA packet.
    ///
    /// Mirrors Python `Link.send(...)`: encrypts the plaintext with the
    /// link's session key, wraps it in a CONTEXT_NONE DATA packet addressed
    /// to `linkId`, and dispatches via `sendCallback`. Used by the
    /// conformance bridge's `wire_link_send` to deliver small single-packet
    /// payloads; for larger arbitrary-size data use `sendResource` instead.
    ///
    /// - Parameter plaintext: Unencrypted payload bytes
    /// - Throws: LinkError if the link is not active or encryption fails
    public func send(_ plaintext: Data) async throws {
        guard state.isEstablished else { throw LinkError.notActive }
        // sendCallback is wired in `initiateLink` / link-establishment paths
        // before the link transitions to .active, so an active link with no
        // callback indicates an internal wiring bug rather than a state
        // problem. Surface that as `transportNotAvailable` so callers can
        // distinguish "link closed" from "callback never set" without
        // having to read the call site.
        guard let sendCallback else { throw LinkError.transportNotAvailable }
        let ciphertext = try encrypt(plaintext)

        let header = PacketHeader(
            headerType: .header1,
            hasContext: false,
            transportType: .broadcast,
            destinationType: .link,
            packetType: .data,
            hopCount: 0
        )
        let packet = Packet(
            header: header,
            destination: linkId,
            context: 0x00,
            data: ciphertext
        )
        try await sendCallback(packet.encode())
    }

    /// The Ed25519 key the peer signs its packet proofs with, Python's
    /// `Link.peer_sig_pub`: the destination's own key on a link we opened, the
    /// key sent with the link request on one opened to us.
    public var peerSigningKey: Data? {
        initiator
            ? destination.identity?.signingPublicKey.rawRepresentation
            : peerSigningPublicKey?.rawRepresentation
    }

    /// Prove a received packet over the link. Mirrors Python's
    /// `RNS.Link.prove_packet`: signs the packet's full hash with the
    /// destination identity's signing key (the responder reuses
    /// `owner.identity.sig_prv`) and emits an unencrypted PROOF packet
    /// addressed to the link itself, with explicit-format proof data
    /// (32-byte hash + 64-byte signature).
    ///
    /// The python sender's outbound `PacketReceipt.validate_link_proof`
    /// requires explicit format AND verifies the signature with the
    /// peer's signing public key — which, for an outbound link, is the
    /// remote destination identity's key. Sending an implicit (signature
    /// only) proof or signing with a non-identity key would silently
    /// fail validation on python and the message would never reach
    /// `delivered`.
    ///
    /// - Parameter packet: the inbound packet that should be proven
    public func provePacket(_ packet: Packet) async throws {
        // Initiators must not call provePacket. The signature is
        // produced with `localIdentity`, but the Python sender on
        // an initiator-attached link verifies with
        // `link.destination.identity.verify(...)` — i.e., the
        // *responder's* identity public key. An initiator-side
        // proof would sign with the wrong key and silently fail
        // verification on the peer (no thrown error, no callback
        // fired). LXMF DIRECT only ever needs the responder to
        // prove packets, so reject this misuse loudly here rather
        // than letting it become a confusing "messages send but
        // never deliver" failure mode.
        guard !initiator else {
            throw LinkError.invalidState(expected: "responder", actual: "initiator")
        }
        guard state.isEstablished else { throw LinkError.notActive }
        guard let sendCallback else { throw LinkError.transportNotAvailable }

        let packetHash = packet.getFullHash()
        let signature = try localIdentity.sign(packetHash)
        var proofData = Data()
        proofData.append(packetHash)
        proofData.append(signature)

        let header = PacketHeader(
            headerType: .header1,
            hasContext: false,
            transportType: .broadcast,
            destinationType: .link,
            packetType: .proof,
            hopCount: 0
        )
        let proofPacket = Packet(
            header: header,
            destination: linkId,
            context: 0x00,
            data: proofData
        )
        try await sendCallback(proofPacket.encode())
    }

    /// Send a resource over the link.
    ///
    /// Creates a new outbound resource, prepares it, sends the advertisement,
    /// and manages the transfer. The resource is tracked until completion.
    ///
    /// - Parameters:
    ///   - data: Data to transfer as a resource
    ///   - metadata: Metadata to send with it, already packed with msgpack, or
    ///     nil. The receiver is handed it beside the data rather than in it,
    ///     which is how a file response names its file (Link.py:846).
    ///   - requestId: Optional request ID (16 bytes) for response tracking
    ///   - isResponse: Whether this is a response resource
    /// - Returns: The created Resource actor
    /// - Throws: LinkError if link is not active
    public func sendResource(data: Data, metadata: Data? = nil, requestId: Data? = nil, isResponse: Bool = false,
                             appFlag: Bool = false) async throws -> Resource {
        try await sendResource(payload: .data(data), metadata: metadata, requestId: requestId, isResponse: isResponse,
                               appFlag: appFlag)
    }

    /// Send a resource whose bytes may be read a segment at a time; see
    /// `ResourcePayload`.
    public func sendResource(payload data: ResourcePayload, metadata: Data? = nil, requestId: Data? = nil, isResponse: Bool = false,
                             appFlag: Bool = false) async throws -> Resource {
        guard state.isEstablished else {
            throw LinkError.notActive
        }
        let metadataPrefix = try metadata.map { try Resource.metadataPrefix(packed: $0) } ?? Data()
        // The receiver reads the metadata out of the first segment alone
        // (Resource.py:711), so a prefix that fills or overflows a segment
        // can be sent but never received.
        guard metadataPrefix.count < ResourceConstants.MAX_EFFICIENT_SIZE else {
            throw ResourceError.transferFailed(reason: "Resource metadata is too large to send")
        }

        linkLogger.info("Starting resource transfer: \(data.count, privacy: .public) bytes")

        // A payload above MAX_EFFICIENT_SIZE is split into segments, sent one
        // at a time. This used to advertise the whole payload as a single
        // segment with l=1, which is malformed by RNS's own rules and cannot
        // complete against a conforming peer — it only appeared to work
        // between two peers that both did it.
        let totalSegments = Resource.segmentCount(forTotalSize: metadataPrefix.count + data.count)
        if totalSegments > 1 {
            linkLogger.info("Transfer spans \(totalSegments, privacy: .public) segments")
        }

        // Create the first segment. It doubles as the handle for the whole
        // transfer, so callers polling its state see the chain conclude.
        let resource = try await prepareOutboundSegment(
            payload: data,
            requestId: requestId,
            isResponse: isResponse,
            segmentIndex: 1,
            originalHash: nil,
            metadataPrefix: metadataPrefix,
            appFlag: appFlag
        )

        // Store resource (hash is available after prepare)
        let hash = await resource.hash ?? Data()
        outboundResources[hash] = resource
        let hashHex = hash.prefix(8).map { String(format: "%02x", $0) }.joined()
        linkLogger.info("Stored resource hash=\(hashHex, privacy: .public), outboundResources count=\(self.outboundResources.count, privacy: .public)")

        if totalSegments > 1 {
            outboundSegmentChains[hash] = OutboundSegmentChain(
                payload: data,
                requestId: requestId,
                isResponse: isResponse,
                originalHash: await resource.originalHash ?? hash,
                totalSegments: totalSegments,
                segmentIndex: 1,
                head: resource,
                metadataPrefix: metadataPrefix,
                appFlag: appFlag
            )
        }

        startResourceSweep()
        // Another transfer has the link: this one is offered when it ends.
        guard currentTransfer == nil, waitingTransfers.isEmpty else {
            waitingTransfers.append(hash)
            linkLogger.info("Resource \(hashHex, privacy: .public) waits its turn, \(self.waitingTransfers.count, privacy: .public) waiting")
            return resource
        }
        currentTransfer = resource

        // Inserted, then advertised — and a throw in between strands the whole
        // transfer, exactly as it did mid-chain in `advanceSegmentChain`.
        //
        // The resource is already in `outboundResources` in `.queued` by now,
        // and `Resource.watchdogTick` returns `.idle` for `.queued` — its
        // default branch says so explicitly, and correctly: a queued resource is
        // not waiting on the peer for anything the watchdog could ask for again.
        // So nothing ever failed it, nothing concluded, and LXMF was never told.
        // The entry then survives until the link tears down, which a keepalive
        // can hold open indefinitely, while `Resource` retains three copies of
        // the payload (`originalData`, `preparedData`, `parts`) — and LXMF's
        // eight delivery attempts each build a fresh one, so a single large
        // photo can pin megabytes on a phone with no path to release them.
        //
        // Failing it here is the same treatment `sweepResourceDeadlines` gives a
        // resource that times out, and it is what lets LXMF's
        // `handleOutboundResourceFailed` see the conclusion on the first attempt
        // rather than the eighth.
        do {
            try await resource.sendAdvertisement(linkMDU: LinkConstants.LINK_MDU)
        } catch {
            linkLogger.error("Advertising resource \(hashHex, privacy: .public) failed: \(error, privacy: .public); concluding it")
            outboundResources.removeValue(forKey: hash)
            outboundSegmentChains.removeValue(forKey: hash)
            await resource.concludeLinkClosed()
            await concludeOutbound(resource)
            throw error
        }
        linkLogger.info("Advertisement sent for resource \(hashHex, privacy: .public)")

        return resource
    }

    /// Build one outbound segment: construct, wire its send callback, and
    /// prepare it (compress, encrypt, hash, split into parts). Does not
    /// advertise — the caller decides when the segment goes on the wire.
    ///
    /// - Parameter partSize: Overrides the link's negotiated MDU. Only for
    ///   conformance harnesses that need to force a small per-part SDU; leave
    ///   nil on every real transfer.
    private func prepareOutboundSegment(
        payload: ResourcePayload,
        requestId: Data?,
        isResponse: Bool,
        segmentIndex: Int,
        originalHash: Data?,
        partSize: Int? = nil,
        metadataPrefix: Data = Data(),
        appFlag: Bool = false
    ) async throws -> Resource {
        // Only this segment's bytes are taken from the payload, and only now.
        // For a file that is a read, which throws if the file has changed.
        let range = Resource.dataRange(ofSegment: segmentIndex, dataCount: payload.count,
                                       prefixSize: metadataPrefix.count)
        let resource = Resource(
            segmentData: try payload.read(range),
            dataCount: payload.count,
            link: self,
            requestId: requestId,
            isResponse: isResponse,
            segmentIndex: segmentIndex,
            originalHash: originalHash,
            metadataPrefix: metadataPrefix,
            appFlag: appFlag
        )

        // Set send callback that creates proper link DATA packets
        await resource.setSendCallback { [weak self] packetData in
            guard let self = self else {
                throw LinkError.notActive
            }
            try await self.sendResourcePacket(packetData)
        }

        // Capture the token directly (not the Link actor) for Sendable closure
        guard let encryptToken = self.token else {
            throw LinkError.encryptionNotReady
        }

        // BZ2 compression disabled: our BZ2 output may not decompress correctly on
        // the Python receiver. Disable until interop is verified with E2E tests.
        //
        // partSize MUST match the formula the receiver uses to size its own
        // part and hashmap arrays — `ceil(transfer_size / sdu)` over the sdu it
        // derives from the same negotiated MTU (Resource.py:187/335). See
        // `resourcePartSize` for why that is not `mdu`.
        //
        // `self.mtu` is updated by MTU discovery in processProof, so by the
        // time this runs it reflects whatever the peers agreed during link
        // establishment.
        let effectivePartSize = partSize ?? self.resourcePartSize
        try await resource.prepare(partSize: effectivePartSize, linkEncrypt: { plaintext in
            return try encryptToken.encrypt(plaintext)
        }, autoCompress: false)

        let numParts = await resource.numParts
        let transferSize = await resource.transferSize
        linkLogger.info("Resource prepared: \(numParts, privacy: .public) parts, partSize=\(effectivePartSize, privacy: .public), transferSize=\(transferSize, privacy: .public), compressed=false")

        return resource
    }

    /// Build a prepared but unadvertised resource on this link.
    ///
    /// Nothing is sent and no transfer state is registered — the resource is
    /// inert. This exists so a conformance harness can observe what the
    /// implementation *computed* for a payload (segment counts, hashmap, part
    /// hashes) without moving the data, which is how the multi-segment and
    /// HMU-threshold cases are pinned without a megabyte on the wire.
    ///
    /// - Parameters:
    ///   - data: The complete payload
    ///   - partSize: Per-part SDU override; nil uses the link's negotiated MDU
    ///   - segmentIndex: Which segment to build (1-based)
    public func makeResource(
        data: Data,
        partSize: Int? = nil,
        segmentIndex: Int = 1
    ) async throws -> Resource {
        guard state.isEstablished else {
            throw LinkError.notActive
        }
        return try await prepareOutboundSegment(
            payload: .data(data),
            requestId: nil,
            isResponse: false,
            segmentIndex: segmentIndex,
            originalHash: nil,
            partSize: partSize
        )
    }

    /// Overall outbound progress for a transfer, given the resource
    /// `sendResource` handed back.
    ///
    /// The head resource is segment ONE, not the transfer. Reading its
    /// `partsSent` alone reports a 3 MB photo as finished once the first
    /// megabyte is gone — a bar that fills, disappears, and leaves two thirds
    /// of the payload still going. The chain is where the rest lives, so this
    /// walks it.
    ///
    /// Returns nil for a transfer with no chain, which is the ordinary
    /// single-segment case: the caller then reads the head directly and is
    /// right to.
    ///
    /// - Returns: the segment being sent, how many there are, and the parts
    ///   sent and total for that segment.
    public func outboundSegmentProgress(
        head: Resource
    ) async -> (segmentIndex: Int, totalSegments: Int, partsSent: Int, numParts: Int)? {
        // Two segments are listed while the next one waits for this one's
        // proof. The earlier is the one being sent.
        let current = outboundSegmentChains.filter { $0.value.head === head && outboundResources[$0.key] != nil }
            .min { $0.value.segmentIndex < $1.value.segmentIndex }
        if let (segmentHash, chain) = current, let segment = outboundResources[segmentHash] {
            return (chain.segmentIndex,
                    chain.totalSegments,
                    await segment.partsSent,
                    await segment.numParts)
        }
        return nil
    }

    /// Prepare and advertise the next segment of a split transfer.
    ///
    /// Called from the proof handler once the previous segment is proven, which
    /// is the point at which RNS advances the chain (Resource.py:826). Every
    /// segment carries the first segment's hash as `original_hash` so the
    /// receiver can group them.
    private func advanceSegmentChain(_ chain: OutboundSegmentChain, provenHash: Data) async throws {
        let nextIndex = chain.segmentIndex + 1

        // Usually it is built already, and advertised.
        let upcoming = await upcomingSegments[provenHash]?.task.value
        if let nextHash = upcomingSegments.removeValue(forKey: provenHash)?.advertisedHash {
            await sendHeldLastPart(of: nextHash)
            // One segment fewer on the wire may make room for another.
            for (hash, live) in outboundSegmentChains where live.head === chain.head && segmentsOnFastLink.contains(hash) {
                await advertiseUpcomingSegment(after: live, hash: hash)
            }
            return
        }

        let segment: Resource
        do {
            if let upcoming { segment = upcoming } else { segment = try await prepareSegment(after: chain) }
        } catch {
            // The segment could not be built, which for a file means it
            // changed underneath the transfer. The head stands for the whole
            // of it, so the head is what fails.
            linkLogger.error("Preparing segment \(nextIndex, privacy: .public)/\(chain.totalSegments, privacy: .public) failed: \(error, privacy: .public); concluding the transfer head")
            outboundResources.removeValue(forKey: chain.originalHash)
            await chain.head.concludeLinkClosed()
            await concludeOutbound(chain.head)
            throw error
        }

        try await advertise(segment, after: chain)
    }

    private func prepareSegment(after chain: OutboundSegmentChain) async throws -> Resource {
        try await prepareOutboundSegment(
            payload: chain.payload,
            requestId: chain.requestId,
            isResponse: chain.isResponse,
            segmentIndex: chain.segmentIndex + 1,
            originalHash: chain.originalHash,
            metadataPrefix: chain.metadataPrefix,
            appFlag: chain.appFlag
        )
    }

    /// Build the segment after `chain`'s while that one is being sent.
    ///
    /// A failure here is not the transfer's: the proof path builds the segment
    /// again, and reports it if that fails too.
    private func prepareUpcomingSegment(after chain: OutboundSegmentChain, hash: Data) {
        guard chain.segmentIndex < chain.totalSegments, upcomingSegments[hash] == nil else { return }
        upcomingSegments[hash] = UpcomingSegment(task: Task { [weak self] in
            try? await self?.prepareSegment(after: chain)
        })
    }

    /// The segment before `hash` is proven, so this one may finish.
    private func sendHeldLastPart(of hash: Data) async {
        guard heldLastParts.removeValue(forKey: hash) == true, let segment = outboundResources[hash] else { return }
        do {
            try await segment.sendPart(at: segment.numParts - 1)
        } catch {
            // The receiver asks again, and is answered this time.
            linkLogger.error("Failed to send a segment's last part: \(error.localizedDescription, privacy: .public)")
        }
        if let chain = outboundSegmentChains[hash] {
            await advertiseUpcomingSegment(after: chain, hash: hash)
        }
    }

    /// Advertise the segment after `hash`, unless it has been or too many are
    /// on the wire already.
    private func advertiseUpcomingSegment(after chain: OutboundSegmentChain, hash: Data) async {
        func hasRoom() -> Bool {
            outboundSegmentChains.values.filter { $0.head === chain.head }.count < ResourceConstants.SEGMENTS_ON_WIRE
        }
        guard hasRoom(), upcomingSegments[hash]?.advertisedHash == nil else { return }
        guard let segment = await upcomingSegments[hash]?.task.value,
              let nextHash = await segment.hash,
              // Neither proven nor dropped while that was being built, and not
              // advertised by an earlier request for the same last part.
              outboundSegmentChains[hash] != nil, hasRoom(),
              upcomingSegments[hash] != nil, upcomingSegments[hash]?.advertisedHash == nil else { return }
        upcomingSegments[hash]?.advertisedHash = nextHash
        heldLastParts[nextHash] = false
        try? await advertise(segment, after: chain)
    }

    /// Put a built segment on the wire, and start on the one after it.
    private func advertise(_ segment: Resource, after chain: OutboundSegmentChain) async throws {
        let nextIndex = chain.segmentIndex + 1
        let segmentHash = await segment.hash ?? Data()
        outboundResources[segmentHash] = segment
        outboundSegmentChains[segmentHash] = OutboundSegmentChain(
            payload: chain.payload,
            requestId: chain.requestId,
            isResponse: chain.isResponse,
            originalHash: chain.originalHash,
            totalSegments: chain.totalSegments,
            segmentIndex: nextIndex,
            head: chain.head,
            metadataPrefix: chain.metadataPrefix,
            appFlag: chain.appFlag
        )

        // Inserted, then advertised — and a throw in between used to strand the
        // whole transfer.
        //
        // `sendAdvertisement` can fail for the ordinary reasons a send fails,
        // and the segment is already in `outboundResources` in `.queued` by
        // then. `Resource.watchdogTick` returns `.idle` for `.queued` — its
        // default branch says so explicitly, and correctly: a queued resource
        // is not waiting on the peer for anything the watchdog could ask for
        // again. So nothing ever failed it, nothing concluded, and LXMF was
        // never told. A >1 MiB attachment stopped mid-chain with no recovery
        // path at all.
        //
        // Failing the transfer here is the same treatment `sweepResourceDeadlines`
        // gives a segment that times out, and for the same reason: the
        // conclusion has to name the HEAD, because that is the hash LXMF
        // registered and the only one it can map back to a message.
        do {
            try await segment.sendAdvertisement(linkMDU: LinkConstants.LINK_MDU)
        } catch {
            linkLogger.error("Advertising segment \(nextIndex, privacy: .public)/\(chain.totalSegments, privacy: .public) failed: \(error, privacy: .public); concluding the transfer head")
            _ = dropOutboundTransfer(of: segmentHash)
            await chain.head.concludeLinkClosed()
            await concludeOutbound(chain.head)
            throw error
        }
        linkLogger.info("Advertised segment \(nextIndex, privacy: .public)/\(chain.totalSegments, privacy: .public)")
    }

    /// Send a resource packet as a proper link DATA packet.
    ///
    /// Resource packets start with a context byte (0x01-0x07) followed by payload.
    /// This method extracts the context, creates a link DATA packet with that context
    /// as the wire context, and sends it through the link's send callback.
    ///
    /// Per Python RNS Packet.pack():
    /// - Context 0x01 (RESOURCE data): NOT link-encrypted (Resource handles own encryption)
    /// - Context 0x02-0x07 (control): Link-encrypted
    ///
    /// - Parameter data: Resource packet data (context byte + payload)
    private func sendResourcePacket(_ data: Data) async throws {
        guard data.count >= 1 else { throw LinkError.notActive }

        let resourceContext = data[data.startIndex]
        let payload = Data(data.dropFirst())

        // Encryption rules per Python Packet.pack():
        // - Resource data parts (0x01): NOT link-encrypted (Resource handles own encryption)
        // - Resource proof (0x05): NOT encrypted (PROOF packets over links are plaintext)
        //   Python: "Packet proofs over links are not encrypted" → ciphertext = data
        // - All other resource packets (0x02-0x04, 0x06-0x07): ARE link-encrypted
        let wirePayload: Data
        if resourceContext == ResourcePacketContext.resource ||
           resourceContext == ResourcePacketContext.resourceProof {
            wirePayload = payload
        } else {
            wirePayload = try encrypt(payload)
        }

        // Resource proof (0x05) uses PROOF packet type per Python
        // Python: RNS.Packet(self.link, proof_data, packet_type=RNS.Packet.PROOF, context=RNS.Packet.RESOURCE_PRF)
        // Python's Link.receive() only handles RESOURCE_PRF in the PROOF branch
        let pktType: PacketType = resourceContext == ResourcePacketContext.resourceProof ? .proof : .data

        let header = PacketHeader(
            headerType: .header1,
            hasContext: false,
            hasIFAC: false,
            transportType: .broadcast,
            destinationType: .link,
            packetType: pktType,
            hopCount: 0
        )

        let packet = Packet(
            header: header,
            destination: linkId,
            transportAddress: nil,
            context: resourceContext,
            data: wirePayload
        )

        guard let send = sendCallback else { throw LinkError.notActive }
        let encoded = packet.encode()

        // Keep the proof, so a sender that never saw it can ask again.
        if resourceContext == ResourcePacketContext.resourceProof {
            await proofCache.cache(packetHash: packet.getFullHash(), raw: encoded)
        }

        try await send(encoded)
        linkLogger.debug("Sent resource packet context=0x\(String(format: "%02x", resourceContext), privacy: .public), payload=\(wirePayload.count, privacy: .public) bytes")
    }

    // MARK: - Cache requests

    /// Ask the far end to re-send a packet we know the hash of.
    ///
    /// The sender of a resource can build the proof packet it is expecting —
    /// `expectedProof` is `full_hash(plaintext + resource_hash)`, which it
    /// computed at prepare time — so it can name the exact packet by hash
    /// without ever having seen it. Python: `Transport.cache_request`
    /// (Transport.py:3114), reached from the resource watchdog's proof retry
    /// (Resource.py:669).
    func requestCachedPacket(hash: Data) async throws {
        guard state.isEstablished, let send = sendCallback else { throw LinkError.notActive }
        let header = PacketHeader(
            headerType: .header1,
            hasContext: false,
            hasIFAC: false,
            transportType: .broadcast,
            destinationType: .link,
            packetType: .data,
            hopCount: 0
        )
        let packet = Packet(
            header: header,
            destination: linkId,
            transportAddress: nil,
            context: PacketContext.CACHE_REQUEST,
            data: hash
        )
        try await send(packet.encode())
        linkLogger.info("Requested cached packet \(hash.prefix(8).map { String(format: "%02x", $0) }.joined(), privacy: .public) from peer")
    }

    /// Answer a cache request from the far end by replaying the packet.
    ///
    /// Replays the bytes exactly as they were sent, which is what makes this a
    /// re-transmission rather than a new proof: a freshly built one would be
    /// equivalent, but only if the resource is still around to build it from,
    /// and by this point it may not be.
    func handleCacheRequest(_ hash: Data) async {
        stampInboundActivity()
        guard let raw = await proofCache.cached(packetHash: hash) else {
            linkLogger.debug("Cache request for \(hash.prefix(8).map { String(format: "%02x", $0) }.joined(), privacy: .public): not held")
            return
        }
        guard let send = sendCallback else { return }
        try? await send(raw)
        linkLogger.info("Replayed cached packet \(hash.prefix(8).map { String(format: "%02x", $0) }.joined(), privacy: .public) on request")
    }

    /// Handle incoming resource packet.
    ///
    /// Routes resource packets to the appropriate handler based on context.
    /// The context comes from the wire packet header, and data is the pure
    /// payload (no context byte prefix).
    ///
    /// - Parameters:
    ///   - context: Resource packet context (0x01-0x07) from wire packet
    ///   - data: Packet payload (no context byte)
    public func handleResourcePacket(context: UInt8, data: Data) async {
        // Not `resourceDebugLog`: that opens and closes a file, and this runs
        // for every part.
        linkLogger.debug("Received resource packet: context=0x\(String(format: "%02x", context), privacy: .public), data=\(data.count, privacy: .public) bytes")

        // This packet is traffic on the link, so it is proof the link is alive.
        //
        // Python stamps `last_inbound` in `Link.__receive` for *every* packet
        // that arrives on the link, before dispatching on context (Link.py:459)
        // — resource parts, advertisements, proofs and all. This port stamped
        // it in `decrypt()` instead, and resource parts and proofs are
        // deliberately unencrypted (they carry their own integrity), so none of
        // them ever counted.
        //
        // The consequence is specific and bad: a link carrying a photo, busy
        // the entire time, was living on keepalives alone. Miss two and the
        // watchdog calls it stale and then closes it — and since link close now
        // actively fails and re-queues in-flight transfers, that aborts and
        // restarts the whole attachment rather than orphaning it quietly.
        stampInboundActivity()

        switch context {
        case ResourcePacketContext.resource:             // 0x01 - RESOURCE data part
            await handleResourceData(data)
        case ResourcePacketContext.resourceAdvertisement: // 0x02 - RESOURCE_ADV
            await handleResourceAdvertisement(data)
        case ResourcePacketContext.resourceRequest:       // 0x03 - RESOURCE_REQ
            await handleResourceRequest(data)
        case ResourcePacketContext.resourceHMU:           // 0x04 - RESOURCE_HMU
            await handleResourceHMU(data)
        case ResourcePacketContext.resourceProof:         // 0x05 - RESOURCE_PRF
            await handleResourceProof(data)
        case ResourcePacketContext.resourceCancel:        // 0x06 - RESOURCE_ICL
            await handleResourceCancel(data)
        case ResourcePacketContext.resourceReject:        // 0x07 - RESOURCE_RCL
            await handleResourceReject(data)
        default:
            linkLogger.warning("Unknown resource context: 0x\(String(format: "%02x", context), privacy: .public)")
            break
        }
    }

    /// Handle resource advertisement packet.
    ///
    /// Called when receiving a resource advertisement from the peer.
    /// Checks strategy and callbacks to decide whether to accept.
    ///
    /// - Parameter data: Advertisement payload (context already stripped by caller)
    private func handleResourceAdvertisement(_ data: Data) async {
        guard data.count > 0 else { return }

        // Data is pure advertisement payload (context already handled by handleResourcePacket)
        let advData = data

        do {
            let advertisement = try ResourceAdvertisement.unpack(Data(advData))
            let advReqId = advertisement.requestId?.prefix(8).map { String(format: "%02x", $0) }.joined() ?? "nil"
            resourceDebugLog("ADV: size=\(advertisement.dataSize), parts=\(advertisement.numParts), reqId=\(advReqId), segments=\(advertisement.totalSegments)")

            // `numParts` ("n") is attacker-controlled and unpacked with no range
            // check. Resource.init(advertisement:link:) allocates two
            // `numParts`-sized arrays unconditionally, before the accept/reject
            // strategy below ever runs — so a crafted advertisement with a huge
            // `n` crashes a node even if it is configured to reject all
            // resources. Bound `numParts` against what this link's own part
            // size could actually produce for the advertised `transferSize`
            // before constructing the Resource at all, refusing the same way
            // an unparseable advertisement already does (thrown, caught below,
            // logged, otherwise ignored).
            //
            // `transferSize` ("t") is *also* attacker-controlled — checking
            // `numParts` only for consistency with it isn't enough, since a
            // crafted advertisement can set both fields to a large,
            // mutually-consistent pair. `ResourceAdvertisement.unpack` bounds
            // it at `MAX_EFFICIENT_SIZE * 3`, as Python does, before this runs.
            // Not at `MAX_EFFICIENT_SIZE`: `t` is the encrypted size, which
            // exceeds that for every genuine full segment of a split transfer.
            let partSize = max(resourcePartSize, 1)
            let maxPlausibleParts = max(1, (advertisement.transferSize + partSize - 1) / partSize)
            guard advertisement.numParts >= 0, advertisement.numParts <= maxPlausibleParts else {
                throw ResourceError.dataTooLarge(size: advertisement.numParts, max: maxPlausibleParts)
            }

            guard advertisement.dataSize >= 0 else {
                throw ResourceError.dataTooLarge(size: advertisement.dataSize, max: ResourceConstants.MAX_EFFICIENT_SIZE)
            }

            // Create inbound resource
            let resource = Resource(advertisement: advertisement, link: self)

            // Check acceptance strategy
            // Auto-accept resources with requestId matching a pending request (response resources)
            // This matches Python Link.py behavior where response resources bypass strategy
            var shouldAccept: Bool
            // Whether a refusal is said on the wire. Python sends a reject
            // only when an application was asked and said no (Link.py:1064-
            // 1065); a link with no strategy that could accept does nothing
            // at all (Link.py:1058), and the sender's advertisement times out.
            var sendsReject = false
            if let reqId = advertisement.requestId,
               pendingRequests.contains(where: { $0.requestId == reqId }) {
                resourceDebugLog("ADV: Auto-accepting response resource for pending request \(reqId.prefix(8).map { String(format: "%02x", $0) }.joined())")
                linkLogger.info("Auto-accepting response resource for pending request \(reqId.prefix(8).map { String(format: "%02x", $0) }.joined(), privacy: .public)")
                shouldAccept = true
            } else {
                switch resourceStrategy {
                case .acceptNone:
                    shouldAccept = false
                case .acceptAll:
                    shouldAccept = true
                case .acceptApp:
                    if let callbacks = resourceCallbacks {
                        shouldAccept = await callbacks.resourceAdvertised(resource)
                        sendsReject = !shouldAccept
                    } else {
                        shouldAccept = false
                    }
                }

                // Python's LXMF turns an oversize delivery down here, by its
                // advertised size (LXMRouter.py `delivery_resource_advertised`).
                if shouldAccept, let inboundBudget {
                    let hash = advertisement.hash
                    let decision = inboundBudget.decide(
                        on: advertisement, link: inboundBudgetID,
                        linkHolds: inboundHeld(without: hash),
                        isContinuing: inboundSegmentAssemblies[advertisement.originalHash] != nil)
                    shouldAccept = decision == .accept
                    sendsReject = decision == .refuse
                    if shouldAccept {
                        inboundSegmentBytes[hash] = InboundTransferBudget.segmentBytes(of: advertisement)
                    } else {
                        // A refused segment ends its transfer.
                        if sendsReject, inboundSegmentAssemblies.removeValue(forKey: advertisement.originalHash) != nil {
                            updateInboundHeld()
                        }
                        linkLogger.warning("Incoming transfer of \(advertisement.dataSize, privacy: .public) bytes not taken: \(String(describing: decision), privacy: .public), \(inboundBudget.totalHeld, privacy: .public) bytes held")
                    }
                }
            }

            if shouldAccept {
                // Accept the resource. No await between the budget's answer
                // and this line, or the room just taken could be given back.
                let hash = advertisement.hash
                inboundResources[hash] = resource
                let hashHex = hash.prefix(8).map { String(format: "%02x", $0) }.joined()
                resourceDebugLog("ACCEPT: resource \(hashHex), size=\(advertisement.dataSize), parts=\(advertisement.numParts)")
                linkLogger.info("Accepted resource \(hashHex, privacy: .public), size=\(advertisement.dataSize, privacy: .public), parts=\(advertisement.numParts, privacy: .public)")

                // Notify callback
                if let callbacks = resourceCallbacks {
                    await callbacks.resourceStarted(resource)
                }

                // Set send callback for requests/proof (creates proper link DATA packets)
                await resource.setSendCallback { [weak self] (packetData: Data) in
                    guard let self = self else {
                        throw LinkError.notActive
                    }
                    try await self.sendResourcePacket(packetData)
                }

                // Set decrypt callback for assembled resource data
                // Capture the token directly to avoid actor isolation issues
                let linkToken = self.token
                await resource.setDecryptCallback { (ciphertext: Data) in
                    guard let token = linkToken else {
                        throw LinkError.encryptionNotReady
                    }
                    return try token.decrypt(ciphertext)
                }

                // A segment that comes while the one before it is still being
                // received starts from what that one knows so far.
                for other in inboundResources.values where other !== resource {
                    let window = await other.learnedWindow
                    if window.isFast { learnedWindow = window }
                }
                if let learnedWindow { await resource.adoptWindow(learnedWindow) }
                startResourceSweep()

                // Accept the resource (starts requesting parts)
                try await resource.accept()
            } else if !sendsReject {
                resourceDebugLog("IGNORE: resource not accepted (strategy=\(resourceStrategy))")
                linkLogger.info("Ignored resource advertisement (strategy=\(String(describing: self.resourceStrategy), privacy: .public))")
            } else {
                resourceDebugLog("REJECT: resource rejected (strategy=\(resourceStrategy))")
                linkLogger.warning("Rejected resource (strategy=\(String(describing: self.resourceStrategy), privacy: .public))")
                // Reject the resource. It needs the same way out an accepted
                // one is given above: without it `reject()` threw for want of
                // a send callback, the throw was logged below as a parse
                // failure, and the sender was never told.
                await resource.setSendCallback { [weak self] (packetData: Data) in
                    guard let self = self else {
                        throw LinkError.notActive
                    }
                    try await self.sendResourcePacket(packetData)
                }
                try await resource.reject()
            }
        } catch {
            resourceDebugLog("ADV ERROR: Failed to parse: \(error)")
            linkLogger.error("Failed to parse advertisement: \(error, privacy: .public)")
        }
    }

    /// Handle resource request packet.
    ///
    /// Called when receiving a part request from the peer for an outbound resource.
    /// Python RESOURCE_REQ format (from Resource.request_next()):
    ///   [1-byte flag] + [32-byte resource hash] + [N×4-byte part hashes]
    /// Where flag: 0x00 = hashmap not exhausted, 0xFF = hashmap exhausted
    /// If exhausted, an additional 4-byte last_map_hash is prepended before the resource hash.
    ///
    /// - Parameter data: Request packet data
    private func handleResourceRequest(_ data: Data) async {
        let resourceHashLen = 32 // RNS.Identity.HASHLENGTH // 8 = 256 // 8 = 32
        let mapHashLen = ResourceConstants.MAPHASH_LEN // 4

        // Minimum: 1 (flag) + 32 (resource hash) = 33 bytes
        guard data.count >= 1 + resourceHashLen else {
            linkLogger.warning("Resource request too short: \(data.count, privacy: .public) bytes")
            return
        }

        // Parse exhaustion flag
        let exhausted = data[data.startIndex] == 0xFF
        let pad = exhausted ? (1 + mapHashLen) : 1

        // Extract resource hash for matching
        guard data.count >= pad + resourceHashLen else {
            linkLogger.warning("Resource request too short for resource hash: \(data.count, privacy: .public) bytes, pad=\(pad, privacy: .public)")
            return
        }
        let resourceHash = Data(data[data.startIndex + pad ..< data.startIndex + pad + resourceHashLen])

        // Extract requested part hashes
        let hashesStart = pad + resourceHashLen
        let requestedHashes = data.count > hashesStart ? Data(data[(data.startIndex + hashesStart)...]) : Data()

        let resHashHex = resourceHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        linkLogger.info("Resource request: resourceHash=\(resHashHex, privacy: .public), exhausted=\(exhausted, privacy: .public), partHashCount=\(requestedHashes.count / mapHashLen, privacy: .public)")

        // Find matching outbound resource by hash
        for (storedHash, resource) in outboundResources {
            guard storedHash == resourceHash else { continue }

            // Transition from advertised to transferring on first request (matches Python)
            let resourceState = await resource.state
            if resourceState == .advertised {
                await resource.transitionToTransferring()
            }

            if let chain = outboundSegmentChains[resourceHash] {
                prepareUpcomingSegment(after: chain, hash: resourceHash)
                // A receiver asks for this many at once only after measuring a
                // fast link, and Python's measures as Hail's does. Before the
                // parts, so that the first request for the next segment is here
                // by the time they are out.
                if requestedHashes.count / mapHashLen > ResourceConstants.WINDOW_MAX_SLOW {
                    segmentsOnFastLink.insert(resourceHash)
                    await advertiseUpcomingSegment(after: chain, hash: resourceHash)
                }
            }

            guard let hashmap = await resource.hashmap else { continue }

            // Send all requested parts
            let lastIndex = await resource.numParts - 1
            var nextIndex = 0
            var offset = 0
            var sentCount = 0
            var missCount = 0
            while offset + mapHashLen <= requestedHashes.count {
                let partHash = Data(requestedHashes[requestedHashes.startIndex + offset ..< requestedHashes.startIndex + offset + mapHashLen])
                // Asked for in order, so the next one is just after the last.
                let known = hashmap.count / mapHashLen
                if let partIndex = ResourceHashmap.findPartIndex(for: partHash, in: hashmap, within: min(nextIndex, known)..<known)
                    ?? ResourceHashmap.findPartIndex(for: partHash, in: hashmap) {
                    nextIndex = partIndex + 1
                    offset += mapHashLen
                    // Its turn comes when the segment before this is proven.
                    if partIndex == lastIndex, heldLastParts[resourceHash] != nil {
                        heldLastParts[resourceHash] = true
                        continue
                    }
                    // `sendFragment`'s own credit wait (BLE peripheral role,
                    // `CoreBluetoothBLEDriver.sendCreditAttempts`) already
                    // absorbs a queue that is briefly full — but when this
                    // device is BLE-peripheral to more than one group member
                    // at once, `CBPeripheralManager`'s single manager-wide
                    // transmit queue can stay saturated by a SIBLING resource
                    // transfer for longer than that budget, and
                    // `InterfaceError.sendFailed` surfaces as a genuine
                    // throw rather than a transient hiccup. Giving up on the
                    // spot here used to mean the part was simply never sent
                    // again from this side — recovery depended entirely on
                    // the receiver's own RTT/throughput watchdog eventually
                    // re-requesting it, which can take far longer than the
                    // contention that caused the drop (the field report's
                    // "attachment arrives to one recipient but not the
                    // other, until much later"). A few short retries here
                    // gives the sibling transfer's burst a chance to clear
                    // within the same request/response round instead.
                    var lastError: Error?
                    var sent = false
                    for attempt in 0..<3 {
                        do {
                            try await resource.sendPart(at: partIndex)
                            sent = true
                            break
                        } catch let error as InterfaceError {
                            lastError = error
                            guard case .sendFailed = error, attempt < 2 else { break }
                            try? await Task.sleep(for: .milliseconds(200))
                        } catch {
                            // Not a transient transport error (e.g. the
                            // resource's own state moved on) — retrying
                            // won't help.
                            lastError = error
                            break
                        }
                    }
                    if sent {
                        sentCount += 1
                    } else if let lastError {
                        linkLogger.error("Failed to send part \(partIndex, privacy: .public): \(lastError.localizedDescription, privacy: .public)")
                    }
                } else {
                    missCount += 1
                    offset += mapHashLen
                }
            }
            linkLogger.info("Sent \(sentCount, privacy: .public) parts, \(missCount, privacy: .public) hash misses for \(resHashHex, privacy: .public)")

            // Handle hashmap exhaustion (send more hashmap entries)
            // Python RNS computes the HMU segment from last_map_hash rather than
            // using a sequential counter. This handles retransmissions, duplicates,
            // and packet loss correctly.
            if exhausted {
                let lastMapHash = Data(data[data.startIndex + 1 ..< data.startIndex + 1 + mapHashLen])
                let maxLength = ResourceHashmap.hashmapMaxLength(linkMDU: LinkConstants.LINK_MDU)

                do {
                    let sent: Bool
                    if let partIndex = ResourceHashmap.findPartIndex(for: lastMapHash, in: hashmap) {
                        // Compute next wire segment from the part that was exhausted
                        let exhaustedSegment = partIndex / maxLength
                        let nextWireSegment = exhaustedSegment + 1
                        linkLogger.info("last_map_hash→part \(partIndex, privacy: .public), exhaustedSeg=\(exhaustedSegment, privacy: .public), nextWireSeg=\(nextWireSegment, privacy: .public)")
                        sent = try await resource.sendHashmapForWireSegment(nextWireSegment, linkMDU: LinkConstants.LINK_MDU)
                    } else {
                        // Fallback to sequential counter if hash lookup fails
                        linkLogger.warning("last_map_hash lookup failed, falling back to sequential")
                        sent = try await resource.sendNextHashmapSegment(linkMDU: LinkConstants.LINK_MDU)
                    }
                    if sent {
                        linkLogger.info("Sent HMU for resource \(resHashHex, privacy: .public)")
                    } else {
                        linkLogger.warning("Hashmap exhausted but no more segments to send")
                    }
                } catch {
                    linkLogger.error("Failed to send HMU: \(error.localizedDescription, privacy: .public)")
                }
            }

            if let chain = outboundSegmentChains[resourceHash], await resource.state == .awaitingProof {
                await advertiseUpcomingSegment(after: chain, hash: resourceHash)
            }
            return
        }

        let outboundHashes = outboundResources.keys.map { $0.prefix(8).map { String(format: "%02x", $0) }.joined() }
        linkLogger.error("No matching outbound resource. resHash=\(resHashHex, privacy: .public), have=\(outboundHashes, privacy: .public)")
    }

    /// Handle resource data packet.
    ///
    /// Called when receiving a data part from the peer for an inbound resource.
    /// Parts are identified by content hash SHA256(partData + randomHash)[:4].
    ///
    /// - Parameter data: Part data (no index prefix — identified by content hash)
    private func handleResourceData(_ data: Data) async {
        guard data.count > 0 else { return }

        // Find the inbound resource that's currently transferring
        // Parts don't say which resource they belong to. Several segments can be
        // on their way at once, and a run of parts is usually for the same one,
        // so that is the first to be tried.
        var candidates = Array(inboundResources)
        if let recent = candidates.firstIndex(where: { $0.key == lastPartResource }) { candidates.swapAt(0, recent) }
        for (hash, resource) in candidates {
            let resourceState = await resource.state
            guard resourceState == .transferring else { continue }

            // Whether this part was the one that finished the segment. Parts
            // are handled concurrently, so a stray one can fail here while
            // another is still putting the finished segment together.
            var finishedSegment = false
            do {
                let complete = try await resource.handlePartPacket(data)
                finishedSegment = complete
                lastPartResource = hash
                let total = await resource.numParts
                let received = await resource.receivedCount
                linkLogger.debug("Part received (\(received, privacy: .public)/\(total, privacy: .public)), complete=\(complete, privacy: .public)")

                if complete {
                    learnedWindow = await resource.learnedWindow

                    // Resource transfer complete - assemble and send proof
                    let provenSegment = try await resource.assemble()
                    resourceDebugLog("COMPLETE: assembled \(provenSegment.count)B")
                    linkLogger.info("Resource assembled \(provenSegment.count, privacy: .public) bytes")

                    // The proof must be computed over this segment alone, so it
                    // is made before any reassembled payload is adopted below.
                    // Every segment but the last is proven at once, which is
                    // what asks for the next one. The last waits for the
                    // application: it tells the sender the whole transfer
                    // arrived.
                    let proof = try await resource.makeProof()
                    let isLastSegment = await resource.segmentIndex >= resource.totalSegments
                    if !isLastSegment { try await resource.sendProof(proof) }

                    // Remove from tracking before any early return, so a stalled
                    // segment of a split transfer cannot wedge the link's
                    // inbound table.
                    inboundResources.removeValue(forKey: hash)

                    // Reassemble split transfers. Each segment arrives as its
                    // own advertisement/transfer/proof cycle sharing one
                    // `original_hash`; only the last one yields a payload for
                    // the application (Resource.py:712/729). Previously the
                    // segment fields were parsed and discarded, so a split
                    // transfer delivered its first segment as if it were the
                    // whole thing — or, more often, failed the size check in
                    // `assemble()` and delivered nothing at all.
                    let segmentIndex = await resource.segmentIndex
                    let totalSegments = await resource.totalSegments
                    let assembledData: Data

                    // Metadata comes off the front of the first segment — after
                    // the proof above is made, which covers it. A no-op for a resource
                    // without the `x` flag.
                    let segmentData = try await resource.takeMetadata()

                    if totalSegments > 1 {
                        let chainKey = await resource.originalHash ?? hash
                        let advertisedSize = await resource.originalSize
                        var assembly = inboundSegmentAssemblies[chainKey]
                            ?? InboundSegmentAssembly(
                                data: Data(),
                                received: 0,
                                totalSegments: totalSegments,
                                advertisedSize: advertisedSize
                            )
                        // Segments are taken strictly in order. Without this a
                        // sender could complete segment 1 and advertise it again,
                        // for ever: each round appended another megabyte to the
                        // chain, and the size check only ran on a last segment
                        // that never had to arrive. A segment already held is
                        // dropped and the chain kept, so a sender repeating itself
                        // after a lost proof still finishes; a gap ends the chain.
                        let step = assembly.step(forSegment: segmentIndex, of: totalSegments)
                        // Out of the table while it grows. With a reference left
                        // there, the append copies everything received so far.
                        if step == .append { inboundSegmentAssemblies.removeValue(forKey: chainKey) }
                        guard step == .append else {
                            if step == .repeatOfHeld {
                                linkLogger.warning("Ignored a repeat of segment \(segmentIndex, privacy: .public)/\(totalSegments, privacy: .public)")
                            } else {
                                inboundSegmentAssemblies.removeValue(forKey: chainKey)
                                linkLogger.warning("Dropped a segmented transfer that arrived out of order (\(segmentIndex, privacy: .public) after \(assembly.received, privacy: .public))")
                            }
                            updateInboundHeld()
                            return
                        }
                        guard segmentData.count <= assembly.advertisedSize - assembly.data.count else {
                            inboundSegmentAssemblies.removeValue(forKey: chainKey)
                            updateInboundHeld()
                            linkLogger.warning("Dropped a split transfer that grew past the \(assembly.advertisedSize, privacy: .public) bytes it advertised")
                            await resource.setReassembledData(Data())
                            return
                        }
                        assembly.data.append(segmentData)
                        assembly.received += 1
                        assembly.updatedAt = Date()
                        if segmentIndex == 1 { assembly.metadata = await resource.metadata }

                        guard segmentIndex >= totalSegments else {
                            inboundSegmentAssemblies[chainKey] = assembly
                            updateInboundHeld()
                            linkLogger.info("Segment \(segmentIndex, privacy: .public)/\(totalSegments, privacy: .public) received, awaiting next")
                            return
                        }

                        inboundSegmentAssemblies.removeValue(forKey: chainKey)
                        assembledData = assembly.data
                        linkLogger.info("Reassembled \(totalSegments, privacy: .public) segments into \(assembledData.count, privacy: .public) bytes")

                        // The application receives the Resource, so the payload
                        // it reads has to be the whole transfer, not just the
                        // final segment.
                        await resource.setReassembledData(assembledData)
                        await resource.adoptMetadata(assembly.metadata)
                    } else {
                        assembledData = segmentData
                    }
                    // Still in memory until the application has taken it.
                    deliveringBytes += assembledData.count
                    updateInboundHeld()
                    defer {
                        deliveringBytes -= assembledData.count
                        updateInboundHeld()
                    }

                    // Prove it, unless the application could not keep it. The
                    // sender then hears nothing, as when a proof is lost, and
                    // its own deadline makes it try again. Not a reject: a
                    // Python sender takes that as final (LXMessage.py:595).
                    if await resourceCallbacks?.resourceAssembled(resource) ?? true {
                        do {
                            try await resource.sendProof(proof)
                        } catch {
                            // The data is here and taken; only the sender does
                            // not know yet.
                            linkLogger.error("Resource proof not sent: \(error, privacy: .public)")
                        }
                    } else {
                        linkLogger.warning("Resource was not kept; leaving it unproven")
                    }

                    // If this resource is a response to a pending request,
                    // deliver the assembled data as the request response.
                    // Python: packed_response = umsgpack.packb([request_id, response])
                    // The assembled data IS this msgpack blob.
                    if let reqId = resource.requestId {
                        let reqHex = reqId.prefix(8).map { String(format: "%02x", $0) }.joined()
                        resourceDebugLog("DELIVER: response resource for request \(reqHex), data=\(assembledData.count)B")
                        linkLogger.info("Response resource complete for request \(reqHex, privacy: .public), data=\(assembledData.count, privacy: .public) bytes")
                        if await resource.hasMetadata {
                            // A file response: the data is the file itself, not
                            // `[request_id, response]`, and the request it
                            // answers is named by the advertisement
                            // (Link.py:899-903).
                            await handleFileResponse(requestId: reqId, data: assembledData,
                                                     metadata: await resource.metadata)
                        } else
                        // Unpack msgpack([requestId, responseData]) and deliver
                        if let value = try? unpackMsgPack(assembledData),
                           case .array(let elements) = value,
                           elements.count >= 2,
                           case .binary(let responseRequestId) = elements[0] {
                            let responseData = packMsgPack(elements[1])
                            resourceDebugLog("DELIVER: unpacked OK, responseData=\(responseData.count)B")
                            await handleRequestResponse(requestId: responseRequestId, data: responseData)
                        } else {
                            resourceDebugLog("DELIVER: FAILED to unpack assembled data")
                            linkLogger.error("Failed to unpack assembled data as msgpack([requestId, response])")
                        }
                    }

                    // Notify callback
                    await resourceCallbacks?.resourceConcluded(resource)
                }
                return
            } catch {
                // A part this segment didn't want says nothing about the
                // segment, and may belong to another one.
                guard finishedSegment else { continue }
                linkLogger.error("Part handling error: \(error, privacy: .public)")
                // Every part is in and it still isn't what was advertised.
                // Nothing will ask for it again, so let it go, as Python does
                // with a corrupt resource (Resource.py:732-740).
                let ended = await resource.state
                if ended == .complete {
                    // Whole, but its proof couldn't be sent.
                    inboundResources.removeValue(forKey: hash)
                    updateInboundHeld()
                    return
                }
                if ended == .assembling {
                    inboundResources.removeValue(forKey: hash)
                    inboundSegmentAssemblies.removeValue(forKey: await resource.originalHash ?? hash)
                    updateInboundHeld()
                    await resource.concludeLinkClosed()
                    await resourceCallbacks?.resourceConcluded(resource)
                }
                return
            }
        }
    }

    /// Handle resource proof packet.
    ///
    /// Called when receiving proof of successful transfer from the peer.
    /// Python proof format: resource_hash(32) + SHA256(assembled_data + resource_hash)(32) = 64 bytes
    /// Validation: proof_data[32:] == expected_proof where expected_proof = SHA256(original_data + hash)
    ///
    /// - Parameter data: Proof packet data (64 bytes: hash + proof)
    private func handleResourceProof(_ data: Data) async {
        // Proof should be 64 bytes: resource_hash(32) + proof(32)
        guard data.count >= 64 else {
            linkLogger.warning("Resource proof too short: \(data.count, privacy: .public) bytes (expected 64)")
            return
        }

        let proofHash = data.prefix(32)
        let proofBody = Data(data.suffix(from: data.startIndex + 32).prefix(32))

        // Find matching outbound resource
        for (hash, resource) in outboundResources {
            // Match by resource hash (first 32 bytes of proof)
            if let resourceHash = await resource.hash, Data(proofHash) == resourceHash {
                // And then actually check the proof.
                //
                // The first 32 bytes are the resource hash, which this peer was
                // handed in the advertisement — matching them proves only that
                // the reply is about this resource. The second 32 are the proof
                // proper: `full_hash(plaintext + resource_hash)`, which only a
                // peer holding the assembled plaintext can produce. Python
                // compares exactly that (`proof_data[32:] == self.expected_proof`,
                // Resource.py:799) and concludes the transfer only on a match.
                //
                // This branch used to conclude on the prefix alone, so the
                // strongest delivery claim in the app rested on a value the
                // sender had itself broadcast.
                guard let expected = await resource.expectedProof else {
                    linkLogger.error("Resource proof arrived for \(hash.prefix(8).map { String(format: "%02x", $0) }.joined(), privacy: .public) with no expected proof computed; refusing to conclude")
                    return
                }
                guard proofBody == expected else {
                    // Not concluded, and not failed either: a bad proof is not
                    // evidence the transfer failed, and the resource watchdog
                    // still owns the deadline. Python simply does not take the
                    // branch.
                    linkLogger.warning("Resource proof for \(hash.prefix(8).map { String(format: "%02x", $0) }.joined(), privacy: .public) did not validate; ignoring")
                    return
                }

                do {
                    try await resource.transitionState(to: .awaitingProof)

                    // Remove from tracking
                    outboundResources.removeValue(forKey: hash)
                    segmentsOnFastLink.remove(hash)

                    // A split transfer only concludes once its final segment is
                    // proven; until then this proof just unblocks the next
                    // segment (Resource.py:793-826). Concluding per segment
                    // would tell the application the transfer finished while
                    // most of the payload was still unsent.
                    if let chain = outboundSegmentChains.removeValue(forKey: hash) {
                        // Segment 1 *is* the head — the object the caller holds
                        // and polls — so it must keep standing for the whole
                        // transfer and is left in `.awaitingProof` until the
                        // chain ends. Later segments are internal and complete
                        // as they are proven.
                        if chain.segmentIndex > 1 {
                            try await resource.transitionState(to: .complete)
                        }

                        if chain.segmentIndex < chain.totalSegments {
                            try await advanceSegmentChain(chain, provenHash: hash)
                            return
                        }

                        // Final segment proven — conclude the transfer against
                        // the head resource the caller is holding.
                        try await chain.head.transitionState(to: .complete)
                        await concludeOutbound(chain.head)
                        return
                    }

                    try await resource.transitionState(to: .complete)

                    // Notify callback
                    await concludeOutbound(resource)
                } catch {
                    linkLogger.error("Resource proof handling failed: \(error, privacy: .public)")
                }
                return
            }
        }
    }

    /// Handle resource hashmap update packet.
    ///
    /// Called when receiving additional hashmap segments for a large resource.
    /// HMU format: MessagePack-encoded advertisement with additional hashmap segment.
    ///
    /// - Parameter data: HMU packet data (MessagePack advertisement)
    private func handleResourceHMU(_ data: Data) async {
        // Python HMU wire format (Resource.py line 1000):
        //   resource_hash(32) + msgpack([segment, hashmap_bytes])
        // Python receiver (Resource.py line 442):
        //   update = umsgpack.unpackb(plaintext[HASHLENGTH//8:])
        //   self.hashmap_update(update[0], update[1])
        let hashLen = 32
        guard data.count > hashLen else {
            linkLogger.warning("HMU data too short: \(data.count, privacy: .public) bytes")
            return
        }

        let resourceHash = Data(data.prefix(hashLen))
        let hmuPayload = Data(data.dropFirst(hashLen))

        // Unpack msgpack([segment, hashmap_bytes])
        // Python: update = umsgpack.unpackb(plaintext[HASHLENGTH//8:])
        //         self.hashmap_update(update[0], update[1])
        guard let value = try? unpackMsgPack(hmuPayload),
              case .array(let arr) = value,
              arr.count == 2,
              case .binary(let hashmapChunk) = arr[1] else {
            linkLogger.error("Failed to unpack HMU payload")
            return
        }

        // Extract wire segment number (0-based) from msgpack. Bounded because
        // it comes off the network and is multiplied by the segment length.
        let wireSegment: Int
        switch arr[0] {
        case .int(let i) where (0...Int64(UInt16.max)).contains(i): wireSegment = Int(i)
        case .uint(let u) where u <= UInt64(UInt16.max): wireSegment = Int(u)
        default:
            linkLogger.error("Invalid segment number in HMU")
            return
        }

        let resHashHex = resourceHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        linkLogger.info("Received HMU for \(resHashHex, privacy: .public), wireSeg=\(wireSegment, privacy: .public), \(hashmapChunk.count / 4, privacy: .public) new hashes")

        // Find matching inbound resource by hash
        for (_, resource) in inboundResources {
            let storedHash = await resource.hash
            if storedHash == resourceHash {
                await resource.appendHashmapSegment(hashmapChunk, wireSegment: wireSegment)
                return
            }
        }
        linkLogger.warning("No matching inbound resource for \(resHashHex, privacy: .public)")
    }

    /// Handle resource reject packet.
    ///
    /// Called when the peer rejects an outbound resource.
    /// Reject format: resource hash (32 bytes) - optional, may be empty
    ///
    /// - Parameter data: Reject packet data
    private func handleResourceReject(_ data: Data) async {
        // If data contains resource hash, find specific resource
        if data.count >= 32 {
            let rejectHash = data.prefix(32)
            for (hash, resource) in outboundResources {
                if let resourceHash = await resource.hash, Data(rejectHash) == resourceHash {
                    // Conclude outside the transition, always. A throw here
                    // used to be swallowed while `removeValue` ran anyway,
                    // dropping the resource out of the dictionary the watchdog
                    // sweeps — so the message could never be concluded by
                    // anything, ever again.
                    let concluded = dropOutboundTransfer(of: hash) ?? resource
                    try? await concluded.transitionState(to: .rejected)
                    outboundResources.removeValue(forKey: hash)
                    await concludeOutbound(concluded)
                    return
                }
            }
        }

        // Fallback: reject most recently advertised resource
        if let (hash, resource) = outboundResources.first(where: { !waitingTransfers.contains($0.key) }) {
            let resourceState = await resource.state
            if resourceState == .advertised {
                try? await resource.transitionState(to: .rejected)
                outboundResources.removeValue(forKey: hash)
                await concludeOutbound(resource)
            }
        }
    }

    /// Handle resource cancel packet.
    ///
    /// Called when the peer cancels a resource transfer.
    /// Cancel format: resource hash (32 bytes) - optional
    ///
    /// - Parameter data: Cancel packet data
    private func handleResourceCancel(_ data: Data) async {
        // If data contains resource hash, cancel specific resource
        if data.count >= 32 {
            let cancelHash = data.prefix(32)

            // Check outbound resources
            for (hash, resource) in outboundResources {
                if let resourceHash = await resource.hash, Data(cancelHash) == resourceHash {
                    let concluded = dropOutboundTransfer(of: hash) ?? resource
                    try? await concluded.transitionState(to: .cancelled)
                    outboundResources.removeValue(forKey: hash)
                    await concludeOutbound(concluded)
                    return
                }
            }

            // Check inbound resources
            for (hash, resource) in inboundResources {
                if let resourceHash = await resource.hash, Data(cancelHash) == resourceHash {
                    try? await resource.transitionState(to: .cancelled)
                    inboundResources.removeValue(forKey: hash)
                    // A cancelled transfer takes its earlier segments with it,
                    // as the watchdog path does; otherwise they stay resident
                    // and a fresh segment 1 is appended to them.
                    inboundSegmentAssemblies.removeValue(forKey: await resource.originalHash ?? hash)
                    updateInboundHeld()
                    await resourceCallbacks?.resourceConcluded(resource)
                    return
                }
            }
        }
    }

    // MARK: - Request Management

    /// Add a pending request to track.
    ///
    /// Called when a new request is created via Link.request().
    ///
    /// - Parameter receipt: RequestReceipt to track
    func addPendingRequest(_ receipt: RequestReceipt) {
        pendingRequests.append(receipt)
    }

    /// Handle response for a pending request.
    ///
    /// Called when a response packet is received for one of our pending requests.
    ///
    /// - Parameters:
    ///   - requestId: Request ID from response packet
    ///   - data: Response data
    public func handleRequestResponse(requestId: Data, data: Data) async {
        if let index = pendingRequests.firstIndex(where: { receipt in
            // Compare request IDs (both should be 16-byte truncated hashes)
            receipt.requestId == requestId
        }) {
            let receipt = pendingRequests.remove(at: index)
            await receipt.receiveResponse(data)
        }
    }

    /// Deliver a file response — raw bytes plus packed metadata — to the request
    /// it answers.
    func handleFileResponse(requestId: Data, data: Data, metadata: Data?) async {
        if let index = pendingRequests.firstIndex(where: { $0.requestId == requestId }) {
            let receipt = pendingRequests.remove(at: index)
            await receipt.receiveFileResponse(data, metadata: metadata)
        }
    }

    /// Handle response resource for a pending request.
    ///
    /// Called when a large response arrives as a Resource transfer.
    ///
    /// - Parameters:
    ///   - requestId: Request ID from resource advertisement
    ///   - resource: Response resource
    public func handleResourceResponse(requestId: Data, resource: Resource) async {
        if let receipt = pendingRequests.first(where: { $0.requestId == requestId }) {
            await receipt.receiveResourceResponse(resource)
        }
    }

    /// Handle incoming request response packet.
    ///
    /// Parses the response and delivers to the appropriate receipt.
    ///
    /// - Parameter data: Decrypted response packet (context byte stripped)
    public func handleResponsePacket(_ data: Data) async {
        guard data.count > 16 else { return }

        // Parse: requestId (16 bytes) + response data
        let requestId = Data(data[data.startIndex..<data.startIndex.advanced(by: 16)])
        let responseData = Data(data[data.startIndex.advanced(by: 16)...])

        await handleRequestResponse(requestId: requestId, data: responseData)
    }

    // MARK: - Identity

    /// Set the identity callbacks for remote identification notifications.
    ///
    /// - Parameter callbacks: Callback handler conforming to IdentifyCallbacks
    public func setIdentifyCallbacks(_ callbacks: (any IdentifyCallbacks)?) {
        self.identifyCallbacks = callbacks
    }

    /// Get the remote peer's identity.
    ///
    /// Returns nil if the remote peer has not identified themselves.
    ///
    /// - Returns: The verified identity of the remote peer, or nil
    public func getRemoteIdentity() -> Identity? {
        return remoteIdentity
    }

    /// Handle received LINKIDENTIFY packet.
    ///
    /// Validates the signature and stores the remote peer's identity.
    /// Only responders receive identification from initiators.
    ///
    /// The proof format is:
    /// - public_keys (64 bytes): encryption public key (32) + signing public key (32)
    /// - signature (64 bytes): Ed25519 signature of (link_id + public_keys)
    ///
    /// - Parameter data: Decrypted LINKIDENTIFY packet (context byte stripped)
    /// - Throws: LinkError if validation fails
    public func handleIdentifyPacket(_ data: Data) async throws {
        // Only responder receives identification
        guard !initiator else {
            // Initiator shouldn't receive identify packets
            return
        }

        // Any link that is not closed, as Python has it (Link.py:931, :963).
        // This used to require an established link, and a sender identifies
        // the moment its side is active: the identification travels right
        // behind the packet that establishes this side, each inbound packet is
        // handled on its own task, and when the identification won that race
        // it was dropped here. The peer then stayed anonymous for the life of
        // the link, and whatever it sent next was judged as coming from nobody.
        // The proof is a signature over the link id, which is as valid before
        // that packet as after it.
        if case .closed = state {
            throw LinkError.notActive
        }

        // Parse: public_keys (64) + signature (64) = 128 bytes
        guard data.count == 128 else {
            throw LinkError.invalidState(
                expected: "128 bytes",
                actual: "\(data.count) bytes"
            )
        }

        let publicKeys = data[data.startIndex..<data.startIndex + 64]
        let signature = data[data.startIndex + 64..<data.startIndex + 128]

        // Reconstruct signed data: link_id + public_keys
        var signedData = linkId
        signedData.append(publicKeys)

        // Create identity from public keys and verify signature
        guard let identity = try? Identity(publicKeyBytes: Data(publicKeys)) else {
            throw LinkError.invalidState(
                expected: "valid public keys",
                actual: "invalid public key format"
            )
        }

        // Verify signature
        let valid = identity.verify(signature: Data(signature), for: signedData)
        guard valid else {
            throw LinkError.invalidState(
                expected: "valid signature",
                actual: "invalid signature"
            )
        }

        // Store remote identity
        remoteIdentity = identity

        // Notify callback
        await identifyCallbacks?.remoteIdentified(identity)
    }
}
