// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  Resource.swift
//  ReticulumSwift
//
//  Actor-based resource transfer management for RNS large data transfers.
//  Manages state machine, data preparation, compression, and part assembly.
//
//  Matches Python RNS Resource.py for interoperability.
//

import Foundation
import CryptoKit
import os.log

private let logger = Logger(subsystem: "net.reticulum", category: "Resource")

// MARK: - Resource

/// Actor-based resource transfer for large data over links.
///
/// Resource implements the Reticulum resource protocol:
/// - State machine: none -> queued -> advertised -> transferring -> awaitingProof -> complete
/// - Data preparation: compression, random hash, hashmap generation
/// - Part assembly: hash validation, decompression
/// - AsyncStream for state observation
///
/// Example usage (outbound):
/// ```swift
/// let resource = Resource(
///     data: largeData,
///     link: activeLink,
///     requestId: nil,
///     isResponse: false,
///     autoCompress: true
/// )
/// try await resource.prepare(partSize: link.sdu)
/// let advertisement = resource.getAdvertisement(segment: 1, linkMDU: link.mdu)
/// ```
///
/// Example usage (inbound):
/// ```swift
/// let resource = Resource(advertisement: adv, link: activeLink)
/// let partData = ... // received from network
/// try await resource.receivePart(partData, at: partIndex)
/// if await resource.isComplete {
///     let originalData = try await resource.assemble()
/// }
/// ```
public actor Resource {

    // MARK: - Identity

    /// Resource hash (SHA256 of random_hash || data)
    public private(set) var hash: Data?

    /// Random hash (4 bytes, for collision detection)
    public private(set) var randomHash: Data?

    /// 1-based index of this segment within the transfer (advertisement `i`).
    public private(set) var segmentIndex: Int = 1

    /// Number of segments the whole transfer spans (advertisement `l`).
    ///
    /// RNS caps a single segment at `MAX_EFFICIENT_SIZE` and splits anything
    /// larger into `((total-1) / MAX_EFFICIENT_SIZE) + 1` segments, each
    /// advertised, transferred and proven in turn (Resource.py:299).
    public private(set) var totalSegments: Int = 1

    /// Hash of the transfer's first segment (advertisement `o`).
    ///
    /// Every segment of a split transfer carries the same value, and it is the
    /// only thing tying them together — the receiver reassembles by grouping on
    /// it (Python keys its append-mode spool file on `original_hash`,
    /// Resource.py:199). For the first segment it is that segment's own `hash`
    /// (Resource.py:441-444).
    public private(set) var originalHash: Data?

    /// Associated request ID (16 bytes) or nil
    public let requestId: Data?

    /// Whether this is a response resource
    public let isResponse: Bool

    // MARK: - Data

    /// This segment's uncompressed plaintext (outbound only).
    ///
    /// For a split transfer this is the segment's slice of the payload, not the
    /// whole payload — `hash` covers exactly these bytes, matching Python's
    /// `self.hash = full_hash(data+random_hash)` over the per-segment read
    /// (Resource.py:437, where `data` is the segment returned by the seek/read
    /// at :312-313).
    private var originalData: Data?

    /// Total uncompressed size of the whole transfer, across every segment.
    ///
    /// This is the advertisement's `d` field — Python's `resource.total_size`
    /// (Resource.py:1285), which is the size of the *entire* payload even when
    /// only one segment is in flight. It is deliberately NOT the length this
    /// segment will assemble to; see `segmentSize`.
    public private(set) var originalSize: Int = 0

    /// Uncompressed length of this segment alone (outbound only).
    ///
    /// Distinct from `originalSize` for any split transfer. Conflating the two
    /// is what made large transfers fail silently: `assemble()` compared the
    /// reassembled segment against `d`, which can never match once `d` spans
    /// several segments.
    public private(set) var segmentSize: Int = 0

    /// Prepared data (compressed if beneficial, with random hash prepended)
    private var preparedData: Data?

    /// Transfer size (prepared data size)
    public private(set) var transferSize: Int = 0

    /// Whether data was compressed
    public private(set) var compressed: Bool = false

    /// Assembled data (available after assemble() completes successfully)
    public private(set) var assembledData: Data?

    // MARK: - Parts

    /// Size of each part (Link SDU)
    public private(set) var partSize: Int = 0

    /// Number of parts
    public private(set) var numParts: Int = 0

    /// How many distinct parts of an OUTBOUND resource have been put on the
    /// wire, counted by index so a retransmitted part is not counted twice.
    ///
    /// The one honest measure of outbound progress this type has. Bytes would
    /// be a worse one: parts are equal-sized by construction except the last,
    /// and what a sender is actually waiting on is parts acknowledged through
    /// the window, not bytes handed to a socket.
    public var partsSent: Int { sentPartIndices.count }

    /// Parts array (for inbound resources)
    private var parts: [Data?] = []

    /// Hashmap (4-byte hash per part)
    public private(set) var hashmap: Data?

    /// The proof this outbound segment will accept, computed at prepare time.
    /// See the note where it is assigned. Nil on an inbound resource, which
    /// produces proofs rather than checking them.
    public private(set) var expectedProof: Data?

    // MARK: - State

    /// Current resource state
    public private(set) var state: ResourceState = .none

    /// State observation stream continuation
    private var stateContinuation: AsyncStream<ResourceState>.Continuation?

    // MARK: - Link

    /// Associated link (weak to avoid retain cycles)
    public weak var link: Link?

    /// Send callback for encrypted packet transmission
    private var sendCallback: ((Data) async throws -> Void)?

    /// Decrypt callback for link decryption of assembled resource data
    private var decryptCallback: ((Data) throws -> Data)?

    // MARK: - Window Management

    /// Window manager for flow control
    private let windowManager: ResourceWindow = ResourceWindow()

    /// Parts asked for and not yet here, with their place in the order they
    /// were asked for.
    private var inFlight: [Int: Int] = [:]

    /// When the latest part came in.
    private var lastPartArrivedAt: Date?

    /// Place in that order of the next part to ask for.
    private var nextRequestOrder = 0

    /// Where the order stood when the pending hashmap update was asked for.
    private var hashmapRequestOrder = 0

    /// Parts still to arrive before the current round counts as complete, on a
    /// fast link where rounds overlap.
    private var partsLeftInRound = 0

    /// Transfer start time (for rate calculation)
    private var transferStartTime: Date?

    /// Last request time (for timeout detection)
    private var lastRequestTime: Date?

    // MARK: - Watchdog state

    /// Which end of the transfer this instance is.
    ///
    /// The two sides time out on entirely different things — a sender waits for
    /// part requests and then for a proof, a receiver waits for the parts it
    /// asked for — so the watchdog cannot be written without knowing which one
    /// it is looking at. Stored rather than inferred from `parts.isEmpty`,
    /// which is true of a sender and of a receiver whose advertisement carried
    /// zero parts.
    public let isInbound: Bool

    /// When the advertisement last went out, for the sender's "nobody asked
    /// for anything" timeout.
    private var advertisedAt: Date?

    /// When the last part went on the wire, for the sender's proof timeout.
    private var lastPartSentAt: Date?

    /// When the receiver last asked for parts, for its part timeout.
    private var partsRequestedAt: Date?

    /// Retries left before the transfer is given up on.
    ///
    /// Python decrements this per recovery attempt in `__watchdog_job` and
    /// cancels at zero (Resource.py:590-651) — but it also **replenishes** it on
    /// progress, in three separate places (Resource.py:492, 847, 1004). That
    /// second half was missing here, which turned a per-stall allowance into a
    /// per-transfer one: sixteen lost parts spread anywhere across a 277-part
    /// photo killed a transfer that was otherwise moving perfectly well.
    /// Sixteen lost parts over LoRa is an ordinary afternoon.
    private var retriesLeft: Int = ResourceConstants.RETRY_LIMIT

    /// A separate, smaller allowance for re-advertising.
    ///
    /// Python keeps this distinct (`max_adv_retries`, Resource.py:346/551),
    /// because an unanswered advertisement means nobody is listening — a
    /// different and cheaper thing to give up on than a transfer that started
    /// and stumbled. Spending the full transfer budget on it kept a doomed
    /// advertisement alive far longer than upstream would.
    private var advertisementRetriesLeft: Int = ResourceConstants.MAX_ADV_RETRIES

    /// Every advertisement went out and the receiver neither asked for a part
    /// nor refused. It can't take the transfer now, or it isn't hearing us.
    public private(set) var offerWentUnanswered = false

    /// The link closed while this was still waiting for its turn on it, so the
    /// receiver was never asked. See `Link.sendResource`.
    public private(set) var neverOffered = false

    /// And a smaller one again for the proof; Python sets it to 3 outright
    /// (Resource.py:1083).
    private var proofRetriesLeft: Int = ResourceConstants.PROOF_RETRY_LIMIT

    /// Early requests for a proof that is late on a fast link, on top of the
    /// retries above, and when the last one went out.
    private var fastProofRequestsLeft: Int = ResourceConstants.PROOF_RETRY_LIMIT
    private var lastProofRequestAt: Date?

    /// When this transfer last did anything at all.
    ///
    /// The clock every receiver deadline is measured from. The receiver used to
    /// measure from `partsRequestedAt` — stamped only when a request went
    /// **out** — so a round that was arriving perfectly normally still aged
    /// toward its deadline, and on a slow bearer a healthy round of ten parts
    /// outlived it. Python measures from `last_activity` and refreshes that on
    /// every arriving part (Resource.py:617 against 492/1075).
    private var lastActivityAt: Date?

    /// Distinct part indices this sender has put on the wire, so it can tell
    /// when the last one has gone.
    private var sentPartIndices: Set<Int> = []

    /// Bytes of payload actually received, for an honest rate estimate.
    ///
    /// `calculateTransferRate` divides the resource's *whole* size by elapsed
    /// time, which reports a rate the link has not achieved and is most wrong
    /// exactly when the watchdog first needs it.
    private var receivedBytes: Int = 0

    /// `receivedBytes` as it stood when the current round of parts was
    /// requested. Python's `rtt_rxd_bytes_at_part_req` (Resource.py:919), and
    /// the other half of what makes a *per-round* rate measurable rather than
    /// an average over the whole transfer.
    private var bytesAtRoundStart: Int = 0

    /// Parts received status (true if received)
    private var partsReceived: [Bool] = []

    /// How many of `partsReceived` are true. Kept as parts arrive, because it
    /// is read for every one of them and a segment can have thousands.
    private var partsReceivedCount = 0

    /// Current hashmap segment (1-based, incremented as HMU requests arrive)
    public private(set) var currentHashmapSegment: Int = 1

    /// Total hashmap segments needed
    public private(set) var totalHashmapSegments: Int = 1

    /// Whether we're waiting for a hashmap update (HMU) from the sender.
    /// When true, no further RESOURCE_REQ should be sent until HMU arrives.
    public private(set) var waitingForHMU: Bool = false

    // MARK: - Initialization (Outbound)

    /// Create outbound resource for one segment of a transfer.
    ///
    /// `data` is always the **whole** payload; the resource selects its own
    /// segment from it. That mirrors Python, which hands every segment the same
    /// file handle and seeks to `(segment_index-1) * MAX_EFFICIENT_SIZE`
    /// (Resource.py:302-313). Slicing here rather than at the call site keeps
    /// the segment arithmetic in one place, and `Data` slices share storage so
    /// the payload is not copied per segment.
    ///
    /// With metadata, the transfer is the metadata prefix followed by the
    /// data, and segments are strides of `MAX_EFFICIENT_SIZE` over *that*.
    /// Python says the same thing from the file's side (Resource.py:297-321):
    /// `total_size = data_size + metadata_size`, the first segment reads
    /// `MAX_EFFICIENT_SIZE - metadata_size` bytes from offset 0 and puts the
    /// prefix ahead of them, and segment `i > 1` reads a full stride from
    /// `first_read_size + (i-2) * MAX_EFFICIENT_SIZE`. The prefix is never
    /// joined to the data here; each segment takes its own bytes from the two,
    /// so a large payload is not copied to make room for a few bytes of name.
    ///
    /// Without metadata the prefix is empty and nothing differs from before.
    ///
    /// - Parameters:
    ///   - data: The complete payload for the whole transfer
    ///   - link: Associated link for transfer
    ///   - requestId: Associated request ID (16 bytes) or nil
    ///   - isResponse: Whether this is a response resource
    ///   - autoCompress: Whether to attempt bz2 compression
    ///   - segmentIndex: 1-based segment this instance transfers
    ///   - originalHash: First segment's hash, or nil when this *is* the first
    ///     segment (in which case `prepare()` seeds it with this segment's hash)
    ///   - metadataPrefix: What `Resource.metadataPrefix(packed:)` returned, or
    ///     empty for a transfer without metadata. Pass the same value for
    ///     every segment of a transfer.
    public init(
        data: Data,
        link: Link,
        requestId: Data? = nil,
        isResponse: Bool = false,
        autoCompress: Bool = true,
        segmentIndex: Int = 1,
        originalHash: Data? = nil,
        metadataPrefix: Data = Data(),
        appFlag: Bool = false
    ) {
        let range = Resource.dataRange(ofSegment: segmentIndex, dataCount: data.count,
                                       prefixSize: metadataPrefix.count)
        self.init(
            segmentData: data[data.startIndex + range.lowerBound ..< data.startIndex + range.upperBound],
            dataCount: data.count, link: link, requestId: requestId, isResponse: isResponse,
            segmentIndex: segmentIndex, originalHash: originalHash, metadataPrefix: metadataPrefix,
            appFlag: appFlag)
    }

    /// The part of a transfer's data that segment `index` carries, as a range
    /// of the data alone. The metadata prefix is counted in the strides and
    /// left out of the range.
    static func dataRange(ofSegment index: Int, dataCount: Int, prefixSize: Int) -> Range<Int> {
        let maxSegment = ResourceConstants.MAX_EFFICIENT_SIZE
        let total = prefixSize + dataCount
        // Clamped rather than trusted: an out-of-range index would otherwise
        // reach past the payload.
        let start = min(max(index - 1, 0) * maxSegment, total)
        let end = min(start + maxSegment, total)
        return (max(start, prefixSize) - prefixSize) ..< (max(end, prefixSize) - prefixSize)
    }

    /// Create an outbound segment from its own bytes rather than from the
    /// whole payload, for a payload that is read a segment at a time.
    ///
    /// - Parameters:
    ///   - segmentData: The bytes at `dataRange(ofSegment:dataCount:prefixSize:)`
    ///   - dataCount: The size of the whole transfer's data
    init(
        segmentData: Data,
        dataCount: Int,
        link: Link,
        requestId: Data? = nil,
        isResponse: Bool = false,
        segmentIndex: Int = 1,
        originalHash: Data? = nil,
        metadataPrefix: Data = Data(),
        appFlag: Bool = false
    ) {
        self.appFlag = appFlag
        let maxSegment = ResourceConstants.MAX_EFFICIENT_SIZE

        // `d`, and what the segment count is taken from: the data and its
        // metadata together (Resource.py:297).
        let prefixSize = metadataPrefix.count
        let total = prefixSize + dataCount

        self.originalSize = total
        self.totalSegments = Resource.segmentCount(forTotalSize: total)
        self.segmentIndex = segmentIndex
        self.originalHash = originalHash
        // Every segment of a transfer with metadata carries the flag, though
        // only the first carries the bytes (Resource.py:272).
        self.hasMetadata = prefixSize > 0

        // Clamped rather than trusted: an out-of-range segmentIndex would
        // otherwise index past the payload. Callers inside this package always
        // pass a valid index, but the initializer is public.
        let start = min(max(segmentIndex - 1, 0) * maxSegment, total)
        let end = min(start + maxSegment, total)

        if prefixSize == 0 {
            self.originalData = Data(segmentData)
        } else {
            // `start ..< end` is in the coordinates of prefix-then-data. The
            // part of it below `prefixSize` comes from the prefix, the rest
            // from the data, shifted down by the prefix's length.
            var segment = Data(capacity: end - start)
            if start < prefixSize {
                let base = metadataPrefix.startIndex
                segment.append(metadataPrefix[base + start ..< base + min(end, prefixSize)])
            }
            segment.append(segmentData)
            self.originalData = segment
        }
        self.segmentSize = end - start
        self.link = link
        self.requestId = requestId
        self.isResponse = isResponse
        self.state = .none
        self.isInbound = false
    }

    /// The largest packed metadata a resource may carry: what three bytes of
    /// length can describe (Resource.py:121).
    public static let metadataMaxSize = 16 * 1024 * 1024 - 1

    /// What goes ahead of the data in a transfer with metadata: the packed
    /// metadata's length as three big-endian bytes, then the metadata.
    ///
    /// Python: `struct.pack(">I", metadata_size)[1:] + packed_metadata`
    /// (Resource.py:267). `packed` is the metadata already packed with msgpack.
    public static func metadataPrefix(packed: Data) throws -> Data {
        guard packed.count <= metadataMaxSize else {
            throw ResourceError.transferFailed(reason: "Resource metadata size exceeded")
        }
        var prefix = Data([UInt8((packed.count >> 16) & 0xFF),
                           UInt8((packed.count >> 8) & 0xFF),
                           UInt8(packed.count & 0xFF)])
        prefix.append(packed)
        return prefix
    }

    /// This segment's plaintext, before compression and encryption. For tests.
    var segmentPlaintext: Data? { originalData }

    /// Number of segments a payload of `totalSize` bytes splits into.
    ///
    /// Matches Python exactly, including the inclusive boundary: a payload of
    /// precisely `MAX_EFFICIENT_SIZE` stays single-segment because the guard is
    /// `total_size <= MAX_EFFICIENT_SIZE` (Resource.py:285), and only the next
    /// byte reaches `((total_size-1) // MAX_EFFICIENT_SIZE) + 1`
    /// (Resource.py:299).
    public static func segmentCount(forTotalSize totalSize: Int) -> Int {
        guard totalSize > ResourceConstants.MAX_EFFICIENT_SIZE else { return 1 }
        return ((totalSize - 1) / ResourceConstants.MAX_EFFICIENT_SIZE) + 1
    }

    // MARK: - Initialization (Inbound)

    /// Create inbound resource from advertisement.
    ///
    /// - Parameters:
    ///   - advertisement: Resource advertisement packet
    ///   - link: Associated link for transfer
    public init(advertisement: ResourceAdvertisement, link: Link) {
        self.hash = advertisement.hash
        self.randomHash = advertisement.randomHash
        self.transferSize = advertisement.transferSize
        // `d` is the whole transfer's size, which for a split transfer is
        // larger than what this segment will assemble to. Nothing may compare
        // an assembled segment against it — see `assemble()`.
        self.originalSize = advertisement.dataSize
        self.segmentIndex = advertisement.segmentIndex
        self.totalSegments = advertisement.totalSegments
        self.originalHash = advertisement.originalHash
        self.numParts = advertisement.numParts
        self.requestId = advertisement.requestId
        self.isResponse = advertisement.flags.isResponseFlag
        self.compressed = advertisement.flags.isCompressed
        self.hasMetadata = advertisement.flags.contains(.hasMetadata)
        self.appFlag = advertisement.flags.contains(.appFlag)
        self.link = link
        self.state = .advertised
        self.isInbound = true

        // Initialize parts array with nil placeholders
        self.parts = Array(repeating: nil, count: advertisement.numParts)

        // Store hashmap chunk from first segment
        self.hashmap = advertisement.hashmapChunk

        // Initialize parts received tracking
        self.partsReceived = Array(repeating: false, count: advertisement.numParts)

        // Start transfer timer
        self.transferStartTime = Date()
    }

    // MARK: - State Observation

    /// AsyncStream for observing resource state changes.
    ///
    /// Yields the current state immediately upon subscription, then yields
    /// each subsequent state change. The stream finishes when the resource
    /// reaches a terminal state.
    ///
    /// - Returns: AsyncStream that yields ResourceState values
    public var stateUpdates: AsyncStream<ResourceState> {
        AsyncStream { continuation in
            self.stateContinuation = continuation
            continuation.yield(self.state)

            continuation.onTermination = { @Sendable _ in
                // Cleanup if needed
            }
        }
    }

    /// Transition to a new state.
    ///
    /// State transitions are validated to ensure they follow the expected
    /// lifecycle. Terminal states (.complete, .failed, .rejected, .cancelled)
    /// cannot be transitioned from.
    ///
    /// - Parameter newState: Target state
    /// - Throws: ResourceError.invalidState if transition is invalid
    public func transitionState(to newState: ResourceState) throws {
        guard state != newState else { return }

        // Validate transition
        guard ResourceState.canTransition(from: state, to: newState) else {
            throw ResourceError.invalidState(
                expected: "valid transition from \(state)",
                actual: "\(newState)"
            )
        }

        state = newState
        // The watchdog's deadline for an unanswered advertisement is measured
        // from here rather than from `sendAdvertisement`, so the clock belongs
        // to the state it describes and cannot be left unset by any other route
        // into `.advertised`.
        if newState == .advertised { advertisedAt = Date() }
        stateContinuation?.yield(newState)
    }

    /// Transition from advertised to transferring state.
    ///
    /// Called by the sender when the first RESOURCE_REQ is received from the peer.
    /// This matches Python's behavior where `Resource.request()` transitions to
    /// TRANSFERRING on the first incoming request.
    public func transitionToTransferring() {
        if state == .advertised {
            state = .transferring
            stateContinuation?.yield(.transferring)
        }
    }

    // MARK: - Send Callback

    /// Set the callback for sending encrypted packets via the link.
    ///
    /// The send callback is invoked when the resource needs to send packets
    /// (advertisement, parts, hashmap updates) over the link. The link handles
    /// encryption and framing.
    ///
    /// - Parameter callback: Async closure that encrypts and sends data
    public func setSendCallback(_ callback: @escaping (Data) async throws -> Void) {
        self.sendCallback = callback
    }

    /// Replace this segment's assembled payload with the whole reassembled
    /// transfer.
    ///
    /// Called by the Link on the final segment of a split transfer, once every
    /// segment has been proven and concatenated. The application is handed the
    /// Resource, so `assembledData` has to be the entire payload rather than
    /// the last segment of it.
    ///
    /// Must only be called *after* `makeProof()`: the proof is computed over
    /// this segment's own data, and overwriting it first would produce a proof
    /// the sender rejects.
    public func setReassembledData(_ data: Data) {
        self.assembledData = data
    }

    // MARK: - Metadata (receive side)

    /// The advertisement's `x` flag: this transfer carries metadata ahead of
    /// its data. Set on every segment of such a transfer (Resource.py:272), but
    /// only the first segment holds the bytes.
    public private(set) var hasMetadata = false

    /// RNS 1.6 `app_flag` (advertisement bit 6), carried on every segment. LXMF 1.3
    /// sets it on a message uploaded to a propagation node; a `from_static_only`
    /// node refuses uploads without it from peers that are not its static peers.
    public private(set) var appFlag = false

    /// The packed (msgpack) metadata, once `takeMetadata()` has run. A file
    /// response from `Link.request` carries one — NomadNet's `/media` and
    /// `/file` handlers return `[file, {"name": …}]` (Node.py:216).
    public private(set) var metadata: Data?

    /// Split the metadata off the front of the first segment and return the
    /// data that follows it.
    ///
    /// Python: `metadata_size = data[0] << 16 | data[1] << 8 | data[2]`, then
    /// that many bytes of msgpack, then the payload (Resource.py:709-717).
    ///
    /// Must only be called *after* `makeProof()`, for the reason
    /// `setReassembledData` gives: the hash and the proof are both computed
    /// over the segment with its metadata still attached (Resource.py:707, and
    /// `prove()` over `self.data`).
    ///
    /// This port used to ignore the flag, so the prefix was delivered as the
    /// first bytes of the file and a file response then failed to unpack as
    /// `[request_id, response]`, which it is not.
    public func takeMetadata() throws -> Data {
        guard let assembled = assembledData else {
            throw ResourceError.transferFailed(reason: "No assembled data to read metadata from")
        }
        guard hasMetadata, segmentIndex == 1 else { return assembled }
        guard assembled.count >= 3 else {
            throw ResourceError.transferFailed(reason: "Segment too short to hold its metadata length")
        }
        let b = assembled.startIndex
        let size = Int(assembled[b]) << 16 | Int(assembled[b + 1]) << 8 | Int(assembled[b + 2])
        guard assembled.count >= 3 + size else {
            throw ResourceError.transferFailed(reason: "Metadata length \(size) exceeds the segment")
        }
        metadata = Data(assembled[(b + 3)..<(b + 3 + size)])
        let payload = Data(assembled[(b + 3 + size)...])
        assembledData = payload
        return payload
    }

    /// Hand the first segment's metadata to the segment the application is
    /// given, which on a split transfer is the last one.
    public func adoptMetadata(_ packed: Data?) {
        if let packed { metadata = packed }
    }

    /// Set the callback for link-decrypting assembled resource data.
    ///
    /// Called by the receiver to decrypt the assembled encrypted parts
    /// before stripping the random prefix and decompressing.
    public func setDecryptCallback(_ callback: @escaping (Data) throws -> Data) {
        self.decryptCallback = callback
    }

    // MARK: - Outbound Transfer

    /// Send resource advertisement over the link.
    ///
    /// Prepares and sends the advertisement packet for segment 0 (initial segment).
    /// The advertisement contains resource metadata (size, hash, flags) and the
    /// first hashmap chunk. For large resources requiring multiple segments,
    /// additional segments are sent via sendHashmapUpdate().
    ///
    /// Flow:
    /// 1. Check state is queued (after prepare())
    /// 2. Get advertisement for segment 1 (first segment)
    /// 3. Encode with MessagePack
    /// 4. Frame with resourceAdvertisement context (0x01)
    /// 5. Send via callback (link encrypts and sends)
    /// 6. Transition to advertised state
    ///
    /// - Parameter linkMDU: Link MDU for hashmap segmentation
    /// - Throws: ResourceError if state is invalid or send fails
    public func sendAdvertisement(linkMDU: Int) async throws {
        guard state == .queued else {
            throw ResourceError.invalidState(
                expected: "queued",
                actual: "\(state)"
            )
        }

        try await transmitAdvertisement(linkMDU: linkMDU)

        // Transition to advertised
        try transitionState(to: .advertised)
    }

    /// Put an advertisement on the wire, without touching state.
    ///
    /// Split out of `sendAdvertisement` so the watchdog can re-send one.
    /// `sendAdvertisement` gates on `.queued`, and a resource waiting for part
    /// requests is `.advertised` — so the retry could not call it, and the
    /// `.advertised` branch of `watchdogTick` refreshed its timestamp, decremented
    /// its budget, and put nothing on the air. Its own comment admitted as much.
    ///
    /// The cost of that was out of all proportion to the cause: a single lost
    /// RESOURCE_ADV — one packet, at the very start of a transfer, the moment a
    /// LoRa link is least settled — burned the whole retry budget waiting for
    /// an answer to a question nobody had been asked, then failed the resource
    /// and made LXMF repack and re-send the entire message.
    ///
    /// Python re-sends the packet here (Resource.py:597-600) and treats a throw
    /// as fatal for the resource, which is what the caller does with this.
    func transmitAdvertisement(linkMDU: Int) async throws {
        guard let send = sendCallback else {
            throw ResourceError.transferFailed(reason: "No send callback set")
        }

        // Get advertisement for first segment
        let advertisement = try getAdvertisement(segment: 1, linkMDU: linkMDU)

        // Encode with MessagePack
        let advertisementData = try advertisement.pack()

        // Frame with context byte
        var packet = Data()
        packet.append(ResourcePacketContext.resourceAdvertisement)
        packet.append(advertisementData)

        // Send via link (encrypts and sends)
        try await send(packet)
    }

    /// Send a resource part over the link.
    ///
    /// Sends a single part with its index. The receiver uses the index to
    /// validate the part hash against the hashmap and store it in the correct
    /// position for assembly.
    ///
    /// Packet format:
    /// - Context byte: 0x03 (resourceData)
    /// - Part index: 2 bytes big-endian
    /// - Part data: variable length
    ///
    /// - Parameter index: Part index (0-based)
    /// - Throws: ResourceError if state is invalid or send fails
    public func sendPart(at index: Int) async throws {
        // `.awaitingProof` is allowed as well as `.transferring`, because the
        // receiver can still ask for a part it lost after the sender has sent
        // the last one. Python's `request()` serves those without looking at
        // status at all (Resource.py:1020-1082); refusing them here would make
        // entering `.awaitingProof` on the last part — which is what upstream
        // does — silently break retransmission.
        guard state == .transferring || state == .awaitingProof else {
            throw ResourceError.invalidState(
                expected: "transferring or awaitingProof",
                actual: "\(state)"
            )
        }

        guard let send = sendCallback else {
            throw ResourceError.transferFailed(reason: "No send callback set")
        }

        // Get part data
        let partData = try getPart(at: index)

        // Frame: context (1) + part data
        // Python identifies parts by hash, NOT by index.
        // Python receive_part(): part_hash = get_map_hash(packet.data)
        // So we send raw part data only (no index prefix).
        var packet = Data()
        packet.append(ResourcePacketContext.resource)
        packet.append(partData)

        // Send via link (encrypts and sends)
        try await send(packet)
        lastPartSentAt = Date()
        lastActivityAt = lastPartSentAt
        sentPartIndices.insert(index)

        // Every part is out: start waiting for the proof, and start the clock
        // that gives up on it.
        //
        // The port only entered this state when the proof ARRIVED, which made
        // it a momentary stop on the way to `.complete` and left a sender whose
        // proof was lost sitting in `.transferring` — where the watchdog's
        // sender branch waits out a deadline built for a peer that has gone
        // silent mid-transfer, roughly 96×RTT plus 78 seconds, with no retries.
        // Python enters it the moment the last part is sent and gives it three
        // (Resource.py:1081-1083).
        if numParts > 0, sentPartIndices.count >= numParts, state == .transferring {
            try? transitionState(to: .awaitingProof)
        }
    }

    /// Send hashmap update for additional segments.
    ///
    /// For resources requiring multiple hashmap segments (due to size constraints),
    /// this sends raw hashmap bytes for the next segment. The receiver uses these
    /// to build the complete hashmap for part validation.
    ///
    /// Python wire format (Resource.py line 1000):
    ///   `hmu = self.hash + umsgpack.packb([segment, hashmap])`
    /// Python receiver (Resource.py line 442):
    ///   `update = umsgpack.unpackb(plaintext[HASHLENGTH//8:])`
    ///   `self.hashmap_update(update[0], update[1])`
    ///
    /// Packet format:
    /// - Context byte: 0x04 (resourceHMU)
    /// - Resource hash: 32 bytes
    /// - Msgpack([segment_index, raw_hashmap_bytes])
    ///
    /// - Parameters:
    ///   - segment: Segment number (1-based internal, converted to 0-based for wire)
    ///   - linkMDU: Link MDU for hashmap segmentation
    /// - Throws: ResourceError if state is invalid or send fails
    public func sendHashmapUpdate(segment: Int, linkMDU: Int) async throws {
        guard state == .transferring else {
            throw ResourceError.invalidState(
                expected: "transferring",
                actual: "\(state)"
            )
        }

        guard let send = sendCallback else {
            throw ResourceError.transferFailed(reason: "No send callback set")
        }

        guard let resourceHash = hash, let fullHashmap = hashmap else {
            throw ResourceError.invalidState(
                expected: "prepared (hash/hashmap available)",
                actual: "\(state)"
            )
        }

        // Convert 1-based segment to 0-based for hashmap indexing
        let zeroBasedSegment = segment - 1
        let maxLength = ResourceHashmap.hashmapMaxLength(linkMDU: linkMDU)
        guard let hashmapChunk = ResourceHashmap.getHashmapSegment(
            hashmap: fullHashmap,
            segment: zeroBasedSegment,
            maxLength: maxLength
        ) else {
            throw ResourceError.transferFailed(reason: "Hashmap segment \(segment) out of range")
        }

        // Python wire format: resource_hash(32) + msgpack([segment, hashmap_bytes])
        let hmuPayload = packMsgPack(.array([
            .int(Int64(zeroBasedSegment)),
            .binary(Data(hashmapChunk))
        ]))

        // Frame: context byte + resource hash + msgpack payload
        var packet = Data()
        packet.append(ResourcePacketContext.resourceHMU)
        packet.append(resourceHash)
        packet.append(hmuPayload)

        // Send via link (encrypts and sends)
        try await send(packet)
    }

    /// Send the next hashmap segment when the receiver reports exhaustion.
    ///
    /// Called by the Link when a RESOURCE_REQ arrives with exhausted=true,
    /// meaning the receiver has used all part hashes from the current segment
    /// and needs more.
    ///
    /// - Parameter linkMDU: Link MDU for segmentation calculation
    /// - Returns: True if a new segment was sent, false if all segments already sent
    public func sendNextHashmapSegment(linkMDU: Int) async throws -> Bool {
        let nextSegment = currentHashmapSegment + 1
        guard nextSegment <= totalHashmapSegments else {
            return false
        }
        currentHashmapSegment = nextSegment
        try await sendHashmapUpdate(segment: nextSegment, linkMDU: linkMDU)
        return true
    }

    /// Send hashmap update for a specific wire segment (0-based).
    ///
    /// Used when computing the segment from `last_map_hash` in the exhaustion
    /// request (matches Python RNS behavior). Python computes:
    ///   `segment = part_index // HASHMAP_MAX_LEN`
    /// where `part_index` is looked up from the receiver's `last_map_hash`.
    /// The next segment (segment + 1) is then sent as the HMU.
    ///
    /// This is more robust than the sequential counter approach because it
    /// handles duplicate exhaustion requests, retransmissions, and packet loss
    /// correctly — the sender always sends the segment the receiver actually needs.
    ///
    /// - Parameters:
    ///   - wireSegment: 0-based wire segment to send
    ///   - linkMDU: Link MDU for segmentation calculation
    /// - Returns: True if the segment was sent, false if out of range
    public func sendHashmapForWireSegment(_ wireSegment: Int, linkMDU: Int) async throws -> Bool {
        // Convert wire segment (0-based) to internal (1-based)
        let internalSegment = wireSegment + 1
        guard internalSegment <= totalHashmapSegments else {
            return false
        }
        // Update tracking to match actual state
        currentHashmapSegment = internalSegment
        try await sendHashmapUpdate(segment: internalSegment, linkMDU: linkMDU)
        return true
    }

    /// Append a hashmap segment for large resource transfers.
    ///
    /// Called when receiving RESOURCE_HMU packets containing additional
    /// hashmap segments for resources that exceed HASHMAP_MAX_LEN parts.
    ///
    /// Python's `hashmap_update(segment, hashmap)` uses the segment number
    /// as a positional index: `self.hashmap[i + segment * seg_len]`.
    /// We validate the segment matches our current position and append.
    ///
    /// - Parameters:
    ///   - segmentData: Additional hashmap segment data (4-byte hashes)
    ///   - wireSegment: 0-based wire segment number from HMU packet
    public func appendHashmapSegment(_ segmentData: Data, wireSegment: Int) async {
        // A hashmap update is progress too, and Python treats it as such —
        // clock refreshed and budget refilled on the same two lines
        // (Resource.py:491-492).
        lastActivityAt = Date()
        retriesLeft = ResourceConstants.RETRY_LIMIT

        let maxLength = ResourceHashmap.hashmapMaxLength(linkMDU: LinkConstants.LINK_MDU)
        let currentCoverage = (hashmap?.count ?? 0) / ResourceConstants.MAPHASH_LEN
        let segmentStartPart = wireSegment * maxLength

        if segmentStartPart < currentCoverage {
            // Duplicate HMU for a segment we already have — ignore
            logger.debug("Ignoring duplicate HMU segment \(wireSegment) (coverage=\(currentCoverage))")
            waitingForHMU = false
            if state == .transferring {
                try? await requestNextParts()
            }
            return
        }

        if segmentStartPart > currentCoverage {
            // Gap detected — segment is ahead of our current position
            logger.warning("HMU segment \(wireSegment) starts at part \(segmentStartPart) but coverage is \(currentCoverage)")
        }

        if var existing = hashmap {
            existing.append(segmentData)
            hashmap = existing
        } else {
            hashmap = segmentData
        }
        // Clear HMU wait flag and resume requesting parts
        waitingForHMU = false
        if state == .transferring {
            try? await requestNextParts()
        }
    }

    // MARK: - Data Preparation (Outbound)

    /// Prepare resource for transfer.
    ///
    /// Performs data preparation steps:
    /// 1. Compress data with bz2 (fallback to uncompressed if larger)
    /// 2. Generate 4-byte random hash
    /// 3. Prepend random hash to data
    /// 4. Calculate resource hash (SHA256 of random_hash || data)
    /// 5. Generate hashmap (4-byte hash per part)
    /// 6. Transition to queued state
    ///
    /// - Parameters:
    ///   - partSize: Size of each part (Link SDU)
    ///   - autoCompress: Whether to attempt compression (default true)
    /// - Throws: ResourceError if state is invalid or compression fails
    /// Prepare resource for transfer.
    ///
    /// Follows Python RNS Resource.__init__() sequence:
    /// 1. Compress data if beneficial
    /// 2. Prepend random data prefix (4 bytes) to compressed data
    /// 3. Link-encrypt the entire blob (random prefix + compressed data)
    /// 4. Generate SEPARATE random_hash (4 bytes) for hashmap computation
    /// 5. Compute resource hash = SHA256(original_data + random_hash)
    /// 6. Generate hashmap from encrypted data parts + random_hash
    /// 7. Split encrypted data for transfer
    ///
    /// - Parameters:
    ///   - partSize: Maximum part size (Link SDU/MDU)
    ///   - linkEncrypt: Closure to link-encrypt the data blob
    ///   - autoCompress: Whether to auto-compress data
    public func prepare(partSize: Int, linkEncrypt: (Data) throws -> Data, autoCompress: Bool = true) throws {
        guard state == .none else {
            throw ResourceError.invalidState(expected: "none", actual: "\(state)")
        }

        guard let data = originalData else {
            throw ResourceError.transferFailed(reason: "No original data to prepare")
        }

        self.partSize = partSize

        // Step 1: Compress data if beneficial
        let compressionResult = try ResourceCompression.compress(
            data,
            autoCompress: autoCompress
        )
        self.compressed = compressionResult.compressed

        // Step 2: Generate random data prefix (4 bytes) — prepended before encryption
        // This is NOT the same as self.randomHash (used for hashmap)
        var randomPrefix = Data(count: ResourceConstants.RANDOM_HASH_SIZE)
        _ = randomPrefix.withUnsafeMutableBytes { buffer in
            SecRandomCopyBytes(kSecRandomDefault, ResourceConstants.RANDOM_HASH_SIZE, buffer.baseAddress!)
        }

        // Step 3: Build pre-encryption blob: random_prefix + compressed_data
        var preEncryptionData = Data()
        preEncryptionData.append(randomPrefix)
        preEncryptionData.append(compressionResult.data)

        // Step 4: Link-encrypt the entire blob
        let encryptedData = try linkEncrypt(preEncryptionData)
        self.preparedData = encryptedData
        self.transferSize = encryptedData.count

        // Step 5: Generate SEPARATE random_hash for hashmap (4 bytes)
        var randomBytes = Data(count: ResourceConstants.RANDOM_HASH_SIZE)
        _ = randomBytes.withUnsafeMutableBytes { buffer in
            SecRandomCopyBytes(kSecRandomDefault, ResourceConstants.RANDOM_HASH_SIZE, buffer.baseAddress!)
        }
        self.randomHash = randomBytes

        // Step 6: Calculate resource hash = SHA256(segment_data + random_hash)
        // Python: self.hash = RNS.Identity.full_hash(data + self.random_hash)
        // `data` is this segment's plaintext, so on a split transfer each
        // segment gets its own hash — which is also what the receiver
        // re-derives to validate the segment it assembled.
        var hashInput = Data(data)
        hashInput.append(randomBytes)
        let segmentHash = Hashing.fullHash(hashInput)
        self.hash = segmentHash

        // What a valid proof for this segment has to contain.
        //
        // Python: `self.expected_proof = RNS.Identity.full_hash(data+self.hash)`
        // (Resource.py:448), computed here at prepare time, and checked against
        // the second half of the proof packet in `validate_proof` (:799). The
        // receiver builds the same value from the plaintext it assembled
        // (`prove`, :767), so a matching proof means the far end really does
        // hold the bytes.
        //
        // This port computed nothing and checked nothing: `handleResourceProof`
        // matched the proof's *first* 32 bytes against the resource hash — a
        // value the peer was told in the advertisement — and concluded the
        // transfer. "Delivered" therefore meant something 64 bytes long came
        // back with the right first half, which is the strongest delivery claim
        // this app makes and was weaker than it read.
        var proofInput = Data(data)
        proofInput.append(segmentHash)
        self.expectedProof = Hashing.fullHash(proofInput)

        // The first segment seeds the chain identifier with its own hash;
        // later segments inherit it from the caller (Resource.py:441-444).
        if self.originalHash == nil {
            self.originalHash = segmentHash
        }

        // Step 7: Generate hashmap from ENCRYPTED data parts + random_hash
        // Python: get_map_hash(encrypted_segment) = SHA256(encrypted_segment + random_hash)[:4]
        self.hashmap = ResourceHashmap.generateHashmap(
            data: encryptedData,
            partSize: partSize,
            randomHash: randomBytes
        )

        // Calculate number of parts from encrypted data size
        self.numParts = (encryptedData.count + partSize - 1) / partSize

        // Step 8: Transition to queued
        try transitionState(to: .queued)
    }

    /// Get part data at specified index.
    ///
    /// - Parameter index: Part index (0-based)
    /// - Returns: Part data (may be smaller than partSize for last part)
    /// - Throws: ResourceError if index out of range or data not prepared
    public func getPart(at index: Int) throws -> Data {
        guard let data = preparedData else {
            throw ResourceError.invalidState(
                expected: "queued or later (data prepared)",
                actual: "\(state)"
            )
        }

        guard index >= 0 && index < numParts else {
            throw ResourceError.partMissing(index: index)
        }

        let startOffset = data.startIndex + index * partSize
        let endOffset = min(startOffset + partSize, data.endIndex)
        return data[startOffset..<endOffset]
    }

    /// Get advertisement for a specific segment.
    ///
    /// - Parameters:
    ///   - segment: Segment index (1-based)
    ///   - linkMDU: Link MDU for hashmap segmentation
    /// - Returns: ResourceAdvertisement for the specified segment
    /// - Throws: ResourceError if data not prepared
    public func getAdvertisement(segment: Int, linkMDU: Int) throws -> ResourceAdvertisement {
        guard let resourceHash = hash,
              let randomHash = randomHash,
              let hashmap = hashmap else {
            throw ResourceError.invalidState(
                expected: "queued (data prepared)",
                actual: "\(state)"
            )
        }

        // Calculate hashmap segments needed for HMU tracking.
        //
        // Hashmap segments are NOT resource segments and the two must not be
        // conflated. A hashmap segment is a chunk of *this* segment's part
        // hashes, sent via HMU packets when they do not all fit in the
        // advertisement. A resource segment is up to MAX_EFFICIENT_SIZE of
        // payload, advertised and proven in its own right. A single resource
        // segment can need many hashmap segments.
        let maxLength = ResourceHashmap.hashmapMaxLength(linkMDU: linkMDU)
        let hashmapSegments = ResourceHashmap.segmentCount(
            totalParts: numParts,
            maxLength: maxLength
        )
        // Cache for HMU tracking (number of hashmap chunks, not resource segments)
        self.totalHashmapSegments = hashmapSegments

        // "split" refers to resource segments, not hashmap segments, and Python
        // sets it from `total_segments > 1` (Resource.py:288/301).
        var flags = ResourceFlags(
            encrypted: true,  // Always encrypted for link-based resources
            compressed: compressed,
            split: totalSegments > 1
        )
        if isResponse {
            flags.insert(.isResponse)
        }
        // `x`: the receiver strips the metadata off the first segment and
        // hands it over beside the data (Resource.py:1302, :709).
        if hasMetadata {
            flags.insert(.hasMetadata)
        }
        if appFlag { flags.insert(.appFlag) }  // Resource.py:1343 `a << 6`

        // `dataSize` is the whole transfer's size (`d`), not this segment's:
        // Python advertises `resource.total_size` on every segment
        // (Resource.py:1285). The advertisement always carries hashmap chunk 0
        // of this segment's own hashmap; later chunks follow as HMU packets.
        return ResourceAdvertisement.create(
            transferSize: transferSize,
            dataSize: originalSize,
            numParts: numParts,
            resourceHash: resourceHash,
            randomHash: randomHash,
            originalHash: originalHash ?? resourceHash,
            hashmap: hashmap,
            segment: segmentIndex,
            totalSegments: totalSegments,
            requestId: requestId,
            flags: flags,
            linkMDU: linkMDU
        )
    }

    // MARK: - Inbound Transfer

    /// Accept an advertised resource and begin transfer.
    ///
    /// Called by the receiver after receiving an advertisement to indicate
    /// they want to receive this resource. Transitions to transferring state
    /// and prepares to request parts.
    ///
    /// Flow:
    /// 1. Check state is advertised (after receiving advertisement)
    /// 2. Record transfer start time
    /// 3. Transition to transferring state
    /// 4. Request first batch of parts via requestNextParts()
    ///
    /// - Throws: ResourceError if state is invalid
    public func accept() async throws {
        guard state == .advertised else {
            throw ResourceError.invalidState(
                expected: "advertised",
                actual: "\(state)"
            )
        }

        // Set transfer start time for rate calculation
        transferStartTime = Date()

        // Transition to transferring
        try transitionState(to: .transferring)

        // Request first batch of parts
        try await requestNextParts()
    }

    /// Reject an advertised resource.
    ///
    /// Called by the receiver to indicate they do not want to receive this
    /// resource. Sends a reject packet and transitions to rejected state.
    ///
    /// Packet format:
    /// - Context byte: 0x07 (resourceReject)
    ///
    /// - Throws: ResourceError if state is invalid or send fails
    public func reject() async throws {
        guard state == .advertised else {
            throw ResourceError.invalidState(
                expected: "advertised",
                actual: "\(state)"
            )
        }

        guard let send = sendCallback else {
            throw ResourceError.transferFailed(reason: "No send callback set")
        }

        // Send reject packet, naming the resource: the sender matches the
        // hash against what it has advertised and ignores a reject without
        // one (Resource.py:159, Link.py:1118), leaving it to wait out its
        // advertisement retries before it learns the answer was no.
        var packet = Data()
        packet.append(ResourcePacketContext.resourceReject)
        if let hash { packet.append(hash) }

        try await send(packet)

        // Transition to rejected
        try transitionState(to: .rejected)
    }

    /// Request next batch of parts from sender.
    ///
    /// Uses window manager to determine which parts should be requested based
    /// on current window size and consecutive completion height. Sends a request
    /// packet containing the 4-byte truncated hashes of the desired parts.
    ///
    /// Packet format:
    /// - Context byte: 0x02 (resourceRequest)
    /// - Part hashes: sequence of 4-byte truncated hashes from hashmap
    ///
    /// - Throws: ResourceError if state is invalid or send fails
    /// - Parameter again: Ask afresh for everything missing, including parts
    ///   already asked for, because those requests went unanswered.
    public func requestNextParts(again: Bool = false) async throws {
        guard state == .transferring else {
            throw ResourceError.invalidState(
                expected: "transferring",
                actual: "\(state)"
            )
        }

        // A fast link is kept full: more is asked for while parts are still
        // arriving. Otherwise one round at a time, as Python does, because on a
        // half-duplex radio a request sent during a reply destroys part of it.
        let overlapping = windowManager.isFast
        if again || !overlapping { inFlight.removeAll() }

        // Don't send requests while waiting for a hashmap update, except on a
        // fast link for parts whose hashes are already known.
        guard !waitingForHMU || overlapping else { return }

        guard let send = sendCallback else {
            throw ResourceError.transferFailed(reason: "No send callback set")
        }

        guard let resHash = hash else {
            throw ResourceError.transferFailed(reason: "No resource hash available for request")
        }

        lastRequestTime = Date()

        // Determine hashmap coverage: how many parts have hashmap entries
        let hashmapCoverage = (hashmap?.count ?? 0) / ResourceConstants.MAPHASH_LEN
        let height = windowManager.height

        // How far ahead of the first gap to look. A Python sender only keeps
        // the last WINDOW_MAX_FAST parts before the hashmap boundary it was
        // last asked about (Resource.py:1057), so looking further would leave a
        // lost part that nobody can ask for again.
        let end = min(numParts, height + (overlapping ? ResourceConstants.WINDOW_MAX_FAST : windowManager.currentWindow))
        let room = windowManager.currentWindow - inFlight.count

        var requestedIndices: [Int] = []
        var index = height
        while index < min(end, hashmapCoverage), requestedIndices.count < room {
            if !partsReceived[index], inFlight[index] == nil { requestedIndices.append(index) }
            index += 1
        }

        // On a slow link the next hashes are asked for once the window runs
        // past the known ones; on a fast link, as soon as the sender can answer.
        let needsHashes = hashmapCoverage < end && !waitingForHMU
            && (overlapping || index >= hashmapCoverage && requestedIndices.count < room)

        guard !requestedIndices.isEmpty || needsHashes else {
            // No parts to request (all received or window full)
            return
        }

        // Build request data:
        // Python Resource.request_next():
        //   flag = 0x00 (normal) or 0xFF (hashmap exhausted)
        //   If exhausted: flag(0xFF) + last_map_hash(4) + resource_hash(32) + part_hashes
        //   If normal: flag(0x00) + resource_hash(32) + part_hashes
        var requestData = Data()

        if needsHashes, hashmapCoverage == 0 {
            // RNS 1.6 (Resource.py HASHMAP_IS_EMPTY): the advertisement was too big
            // for the link MDU, so the sender left the hashmap out. There is no
            // last_map_hash to report; ask for the first segment with 0xFE and no
            // part hashes. Sending 0xFF with a zero hash here makes a 1.6 sender
            // cancel with "sequencing error".
            requestData.append(0xFE) // HASHMAP_IS_EMPTY
        } else if needsHashes {
            // Hashmap exhausted: need HMU from sender, which finds its place by
            // the hash of the last part we know about.
            requestData.append(0xFF) // HASHMAP_IS_EXHAUSTED
            requestData.append(try getPartHash(at: hashmapCoverage - 1)) // 4-byte last map hash
        } else {
            requestData.append(0x00) // HASHMAP_IS_NOT_EXHAUSTED
        }
        requestData.append(resHash) // 32-byte resource hash
        for index in requestedIndices {
            requestData.append(try getPartHash(at: index))
            inFlight[index] = nextRequestOrder
            nextRequestOrder += 1
        }
        if needsHashes {
            waitingForHMU = true
            hashmapRequestOrder = nextRequestOrder
        }

        // Only the parts actually sent (not beyond-hashmap indices), and as a
        // replacement rather than an addition — a round asks again for
        // everything the last one did not deliver. See `beginRequestRound`:
        // adding here is what stalls a transfer after four lost parts.
        windowManager.beginRequestRound(count: inFlight.count)

        // Frame with context byte
        var packet = Data()
        packet.append(ResourcePacketContext.resourceRequest)
        packet.append(requestData)

        if !overlapping || partsLeftInRound == 0 {
            partsLeftInRound = windowManager.currentWindow
            partsRequestedAt = Date()
            bytesAtRoundStart = receivedBytes
        }

        // Send via link (encrypts and sends)
        try await send(packet)
        if !overlapping { partsRequestedAt = Date() }
    }

    /// On a fast link: note what has been overtaken, close the round if it is
    /// complete, and ask for more before the line runs dry.
    private func continueOverlappingRequests(after order: Int?) async throws {
        var lost = false
        if let order {
            let overtaken = inFlight.filter { $0.value < order - ResourceConstants.OVERTAKEN_PARTS }
            for index in overtaken.keys { inFlight[index] = nil }
            if waitingForHMU, hashmapRequestOrder < order - ResourceConstants.OVERTAKEN_PARTS {
                waitingForHMU = false
                lost = true
            }
            lost = lost || !overtaken.isEmpty
        }

        partsLeftInRound -= 1
        if partsLeftInRound <= 0 {
            windowManager.onRoundCompleted(transferRate: completedRoundRate())
            partsLeftInRound = windowManager.currentWindow
            partsRequestedAt = Date()
            bytesAtRoundStart = receivedBytes
        }

        if lost || inFlight.count <= windowManager.currentWindow / 2 {
            try await requestNextParts()
        }
    }

    /// What this transfer learned about the link. See `ResourceWindow.adopt`.
    public var learnedWindow: ResourceWindow.Learned { windowManager.learned }

    /// Start with what an earlier transfer on the same link learned.
    public func adoptWindow(_ learned: ResourceWindow.Learned) { windowManager.adopt(learned) }

    /// Handle received part packet.
    ///
    /// Parses the part index and data from a received DATA packet, validates
    /// the part hash, stores the part, and checks for transfer completion.
    /// If the window allows, requests more parts automatically.
    ///
    /// Packet format:
    /// - Part index: 2 bytes big-endian
    /// - Part data: variable length
    ///
    /// - Parameter data: Part packet data (index + part data)
    /// - Returns: true if transfer is complete (all parts received)
    /// - Throws: ResourceError if parsing or validation fails
    public func handlePartPacket(_ data: Data) async throws -> Bool {
        guard data.count > 0 else {
            throw ResourceError.transferFailed(
                reason: "Part packet empty"
            )
        }

        // Python identifies parts by content hash, NOT by index prefix.
        // Compute SHA256(partData + randomHash)[:4] and find matching entry in hashmap.
        guard let rHash = randomHash, let hmap = hashmap else {
            throw ResourceError.transferFailed(
                reason: "No randomHash or hashmap available for part identification"
            )
        }

        let partData = Data(data)
        let contentHash = ResourceHashmap.partHash(partData, randomHash: rHash)

        // Look among the parts still missing first, from the first gap on, as
        // Python does (Resource.py:882-887). What was asked for is right there,
        // so this ends after a few entries however large the segment is. It
        // also keeps a part whose 4-byte hash equals an earlier part's from
        // being taken for a duplicate of it, for ever.
        let known = min(numParts, partsReceived.count)
        let missing = ResourceHashmap.findPartIndex(
            for: contentHash, in: hmap, within: min(windowManager.height, known)..<known
        ) { !partsReceived[$0] }

        // Failing that, one that is already here: a late duplicate.
        guard let foundIndex = missing
                ?? ResourceHashmap.findPartIndex(for: contentHash, in: hmap, within: 0..<known) else {
            throw ResourceError.transferFailed(
                reason: "Part hash not found in hashmap"
            )
        }

        // The hash was checked by finding it.
        let order = inFlight.removeValue(forKey: foundIndex)
        storePart(partData, at: foundIndex)

        // Check if all parts received (don't use isComplete which has a state guard)
        if partsReceivedCount == partsReceived.count {
            // All parts received, transition to assembling
            try transitionState(to: .assembling)
            return true
        }

        // A completed round earns a slightly larger window, then asks for more.
        //
        // Both halves matter and both were wrong. Growth lived on
        // `onAllPartsReceived`, which fires only once the whole transfer has
        // landed — too late to be worth anything — so the window never moved off
        // `WINDOW_INITIAL`. Python grows here instead, in its
        // `outstanding_parts == 0` branch (Resource.py:907).
        //
        // The *gate* was wrong too, and in a way that only became visible once
        // `beginRequestRound` started replacing the outstanding count instead of
        // adding to it. The condition here used to be `outstanding <
        // currentWindow`, which is true on almost every arrival — so the
        // receiver sent one RESOURCE_REQ per part, and each of those re-asked
        // for parts that were still in flight. Python asks again once per
        // *round*, from inside the same `outstanding_parts == 0` branch
        // (Resource.py:907-937), and that is what this now does.
        //
        // A round that never empties because a part was lost is recovered by
        // `watchdogTick`, not by this gate. The two have to exist together:
        // this condition alone would stall on the first lost part, and the old
        // permissive one alone spends a LoRa link's entire airtime budget on
        // requests.
        if windowManager.isFast {
            try await continueOverlappingRequests(after: order)
        } else if windowManager.outstanding == 0 {
            windowManager.onRoundCompleted(transferRate: completedRoundRate())
            partsLeftInRound = 0
            try await requestNextParts()
        }

        return false
    }

    /// Send proof of successful resource assembly.
    ///
    /// Called by the receiver after successfully assembling all parts.
    /// Python Resource.prove() sends:
    ///   proof = SHA256(assembled_data + resource_hash)
    ///   proof_data = resource_hash(32) + proof(32) = 64 bytes
    /// Python sender validates: proof_data[32:] == expected_proof
    /// where expected_proof = SHA256(original_data + resource_hash)
    ///
    /// Packet format:
    /// - Context byte: 0x05 (resourceProof)
    /// - resource_hash (32 bytes)
    /// - SHA256(assembledData + resource_hash) (32 bytes)
    ///
    /// IMPORTANT: This must be sent as packet_type=PROOF (not DATA).
    /// Python's Link.receive() routes RESOURCE_PRF only in the PROOF branch.
    ///
    /// - Throws: ResourceError if state is invalid or send fails
    public func sendProof() async throws {
        try await sendProof(try makeProof())
    }

    /// Send a proof made earlier by `makeProof()`.
    func sendProof(_ packet: Data) async throws {
        guard let send = sendCallback else {
            throw ResourceError.transferFailed(reason: "No send callback set")
        }

        // Send via link (encrypts and sends as PROOF packet type)
        try await send(packet)
    }

    /// The proof of this segment, ready to send.
    ///
    /// Separate from sending it because it covers the segment's own bytes,
    /// which `takeMetadata()` and `setReassembledData(_:)` replace, while the
    /// last proof of a transfer is only sent once the application has it all.
    func makeProof() throws -> Data {
        guard state == .complete else {
            throw ResourceError.invalidState(
                expected: "complete",
                actual: "\(state)"
            )
        }

        guard let resourceHash = hash else {
            throw ResourceError.transferFailed(reason: "No resource hash available")
        }

        guard let assembled = assembledData else {
            throw ResourceError.transferFailed(reason: "No assembled data available for proof")
        }

        // Compute proof = SHA256(assembled_data + resource_hash)
        // Python: proof = RNS.Identity.full_hash(self.data + self.hash)
        var proofInput = assembled
        proofInput.append(resourceHash)
        let proof = Data(SHA256.hash(data: proofInput))

        // Frame: context byte + resource_hash(32) + proof(32) = 65 bytes
        // Python: proof_data = self.hash + proof
        var packet = Data()
        packet.append(ResourcePacketContext.resourceProof)
        packet.append(resourceHash)
        packet.append(proof)
        return packet
    }

    // MARK: - Part Reception (Inbound)

    /// Receive a part from the network.
    ///
    /// Validates the part hash against the hashmap, stores the part, and
    /// updates window management tracking. When all parts are received,
    /// calculates transfer rate and adjusts window accordingly.
    ///
    /// - Parameters:
    ///   - partData: Part data received
    ///   - index: Part index (0-based)
    /// - Throws: ResourceError if validation fails
    public func receivePart(_ partData: Data, at index: Int) throws {
        guard index >= 0 && index < numParts else {
            throw ResourceError.partMissing(index: index)
        }

        // Validate part hash if hashmap and randomHash available
        if let hashmap = hashmap, let randomHash = randomHash {
            let expectedHash = ResourceHashmap.getPartHash(
                from: hashmap,
                at: index
            )
            let actualHash = ResourceHashmap.partHash(partData, randomHash: randomHash)

            guard expectedHash == actualHash else {
                throw ResourceError.hashmapMismatch(partIndex: index)
            }
        }

        storePart(partData, at: index)
    }

    /// Keep a part whose hash and index have been checked.
    private func storePart(_ partData: Data, at index: Int) {
        // A part that has already arrived is counted once, not twice.
        //
        // Python guards this before storing, before incrementing its received
        // count and before decrementing `outstanding_parts`
        // (Resource.py:881-887). Without the guard a duplicate decrements the
        // outstanding count a second time, which can empty a round that has not
        // actually completed — and an empty round is now exactly what opens the
        // request gate. Duplicates are not hypothetical on a half-duplex radio:
        // they are what a re-request produces when the original was merely
        // late rather than lost.
        guard parts[index] == nil else { return }

        // Store part
        parts[index] = partData
        partsReceived[index] = true
        partsReceivedCount += 1

        // Progress. This is the half of the watchdog that was missing: Python
        // refreshes the activity clock and refills the retry budget together on
        // every accepted part (Resource.py:491-492). Without the refill, the
        // allowance is spent across the whole transfer rather than per stall,
        // and a long lossy transfer dies of accumulated bad luck while it is
        // still making progress.
        lastPartArrivedAt = Date()
        lastActivityAt = lastPartArrivedAt
        retriesLeft = ResourceConstants.RETRY_LIMIT
        receivedBytes += partData.count

        // Update window manager
        windowManager.markReceived(index: index, totalParts: numParts)
        windowManager.updateConsecutiveHeight(parts: partsReceived)

        // State transition is handled by the caller (handlePartPacket for
        // inbound, handleResourceProof for outbound). Don't transition here
        // because inbound goes transferring→assembling→complete while outbound
        // goes transferring→awaitingProof→complete.
        //
        // Nothing adjusts the window here any more. It used to call
        // `onAllPartsReceived`, which is the only place the *rate* machinery
        // ran — and by the time every part has landed the window cannot buy
        // anything. See `completedRoundRate()`.
    }

    /// Throughput over the round that has just completed, in bytes/sec.
    ///
    /// Python: `req_transferred / rtt`, where `req_transferred` is the bytes
    /// received since the request went out and `rtt` is the time since
    /// (Resource.py:917-921). Deliberately not `calculateTransferRate`, which
    /// averages over the whole transfer and so lags a link that has just got
    /// faster — which is precisely the condition this measurement exists to
    /// detect.
    ///
    /// Returns nil when there is nothing to measure, which leaves the window
    /// ceiling alone rather than moving it on a guess.
    private func completedRoundRate() -> Double? {
        guard let requestedAt = partsRequestedAt else { return nil }
        let elapsed = Date().timeIntervalSince(requestedAt)
        guard elapsed > 0 else { return nil }
        let transferred = receivedBytes - bytesAtRoundStart
        guard transferred > 0 else { return nil }
        return Double(transferred) / elapsed
    }

    /// Calculate current transfer rate in bytes per second.
    ///
    /// - Returns: Transfer rate (bytes/sec), or 0 if timing not available
    private func calculateTransferRate() -> Double {
        guard let startTime = transferStartTime else { return 0.0 }

        let elapsed = Date().timeIntervalSince(startTime)
        guard elapsed > 0 else { return 0.0 }

        return Double(transferSize) / elapsed
    }

    // MARK: - Window Flow Control

    /// Get indices of next parts to request.
    ///
    /// Uses window manager to determine which parts should be requested
    /// based on current window size and consecutive completion height.
    ///
    /// NOTE: Does NOT call markRequested — the caller (requestNextParts)
    /// must mark only the indices that are actually sent in the request,
    /// since hashmap exhaustion may reduce the set of requestable indices.
    ///
    /// - Returns: Array of part indices to request
    public func getNextPartIndices() -> [Int] {
        lastRequestTime = Date()
        return windowManager.getRequestRange(parts: partsReceived)
    }

    /// Handle timeout for outstanding parts.
    ///
    /// Reduces window size and returns indices of parts to re-request.
    ///
    /// - Returns: Array of part indices to re-request
    public func handleTimeout() -> [Int] {
        windowManager.onTimeout()

        // Return indices of incomplete parts up to new window size
        return windowManager.getRequestRange(parts: partsReceived)
    }

    // MARK: - Watchdog

    /// What one watchdog pass did.
    public enum WatchdogOutcome: Sendable, Equatable {
        /// Nothing was due. The transfer is either healthy or terminal.
        case idle
        /// A deadline passed and a recovery attempt was made. Still running.
        case retried
        /// Out of retries. The resource is now `.failed` and its owner must
        /// conclude it.
        case failed
    }

    /// Advance the transfer's recovery clock by one tick.
    ///
    /// ## Why this exists
    ///
    /// reticulum-swift ported Resource's data path and not its recovery path.
    /// `PROOF_TIMEOUT`, `PART_TIMEOUT` and `RETRY_LIMIT` have been declared
    /// since the first version and read by nothing; `handleTimeout` above is
    /// called from one place in the whole package, and that place is a
    /// *request* receipt, not a resource. So a transfer that lost a part or a
    /// proof had no way back: no error, no timeout, no callback, and the link
    /// still perfectly healthy underneath it. That is the attachment that sits
    /// on "TX · QUEUED" until the app is force-quit, and it is the same hole on
    /// both sides of the wire.
    ///
    /// Python runs one thread per resource doing this (`__watchdog_job`,
    /// Resource.py:577-683). A thread per transfer is not the right shape here,
    /// so this is one pass that `Link`'s existing watchdog calls on every
    /// resource it owns — same decisions, driven by an existing timer.
    ///
    /// ## What it deliberately does not do
    ///
    /// Python's proof-timeout branch re-requests the proof from the network
    /// cache before giving up (Resource.py:661-668). This port has no
    /// `Transport.cache_request`, so that retry would be a no-op dressed as a
    /// recovery; the branch waits out its remaining retries and then fails,
    /// which is the honest version of the same policy.
    ///
    /// - Parameters:
    ///   - now: Injected so the tests can age a transfer without sleeping.
    ///   - rtt: The link's measured round-trip time. Every deadline here is a
    ///     multiple of it, because "too long" on a 200 ms Wi-Fi link and on a
    ///     12 s LoRa link are different numbers by two orders of magnitude.
    /// - Returns: What this pass did.
    @discardableResult
    public func watchdogTick(now: Date = Date(), rtt: TimeInterval) async -> WatchdogOutcome {
        guard !state.isTerminal else { return .idle }

        // A link that has not measured an RTT yet still needs a deadline, and it
        // must be a generous one: an unmeasured link is usually a slow one.
        let rtt = rtt > 0 ? rtt : ResourceConstants.PART_TIMEOUT

        switch state {

        case .advertised where !isInbound:
            // Sender: the advertisement is out and nobody has asked for a part.
            let attempt = ResourceConstants.MAX_ADV_RETRIES - advertisementRetriesLeft
            let deadline = rtt * LinkConstants.TRAFFIC_TIMEOUT_FACTOR
                + ResourceConstants.PROCESSING_GRACE
                + Double(attempt) * ResourceConstants.PER_RETRY_DELAY
            guard let sentAt = advertisedAt, now.timeIntervalSince(sentAt) > deadline else {
                return .idle
            }
            guard advertisementRetriesLeft > 0 else {
                offerWentUnanswered = true
                return fail()
            }
            advertisementRetriesLeft -= 1
            // Re-advertising means re-sending the packet the peer never
            // answered — actually re-sending it. This used to refresh the
            // timestamp and send nothing, so the peer that missed the first
            // advertisement was given more time to answer a question it had
            // never heard, three times over, before the resource failed.
            //
            // A send that throws is fatal for the resource, as in Python
            // (Resource.py:602-604): there is no wire, so there is nothing to
            // wait for.
            do {
                try await transmitAdvertisement(linkMDU: LinkConstants.LINK_MDU)
            } catch {
                logger.error("Could not resend advertisement: \(error, privacy: .public); failing the resource")
                return fail()
            }
            advertisedAt = now
            lastActivityAt = now
            return .retried

        case .transferring where isInbound:
            // Receiver: parts were asked for and are not arriving.
            //
            // The deadline is proportional to the work still outstanding and to
            // how fast this link actually carries bits — not a flat multiple of
            // the link's establishment RTT, which is the round trip of one tiny
            // packet and says nothing about how long ten LoRa parts take. A flat
            // `rtt * 4` fires in the middle of a healthy slow round, re-requests
            // parts that are still in flight, and burns a retry doing it.
            //
            // Python: Resource.py:610-619.
            let deadline = receiverDeadline(rtt: rtt)
            let since = lastActivityAt ?? partsRequestedAt ?? transferStartTime
            guard let since, now.timeIntervalSince(since) > deadline else { return .idle }
            guard retriesLeft > 0 else { return fail() }
            retriesLeft -= 1

            // Step the window down before asking again: a round that timed out
            // is evidence the link cannot carry the current one.
            windowManager.onTimeout()

            // Asking again is what makes the strict `outstanding == 0` gate safe.
            waitingForHMU = false
            lastActivityAt = now
            if ResourceConstants.RETRY_LIMIT - retriesLeft >= ResourceConstants.STALLED_REQUESTS {
                windowManager.onLinkStalled()
            }
            partsLeftInRound = 0
            try? await requestNextParts(again: true)
            return .retried

        case .transferring where !isInbound:
            // Sender: mid-transfer and the requests have stopped coming.
            //
            // The wait includes the whole of the receiver's retry ladder, because
            // giving up while the far end is still working through its own
            // retries would abandon a transfer that is about to recover. Python
            // adds the same `max_extra_wait` (Resource.py:644-645).
            let maxExtraWait = (0 ..< ResourceConstants.RETRY_LIMIT)
                .reduce(0.0) { $0 + Double($1 + 1) * ResourceConstants.PER_RETRY_DELAY }
            let maxWait = rtt * LinkConstants.TRAFFIC_TIMEOUT_FACTOR
                * Double(ResourceConstants.RETRY_LIMIT)
                + ResourceConstants.SENDER_GRACE_TIME
                + maxExtraWait
            let since = lastActivityAt ?? lastPartSentAt ?? advertisedAt ?? transferStartTime
            guard let since, now.timeIntervalSince(since) > maxWait else { return .idle }
            return fail()

        case .awaitingProof:
            // Sender: every part is out and the receiver has not signed for it.
            let attempt = ResourceConstants.PROOF_RETRY_LIMIT - proofRetriesLeft
            // The proof is one packet, and on Wi-Fi it can simply be lost. A
            // sender that has been moving parts quickly asks for it again
            // quickly, a few times, before the long waits meant for radios.
            if fastProofRequestsLeft > 0, let sentAt = lastPartSentAt, let start = advertisedAt,
               Double(transferSize) > ResourceConstants.RATE_FAST * sentAt.timeIntervalSince(start) {
                guard now.timeIntervalSince(lastProofRequestAt ?? sentAt)
                        > rtt * ResourceConstants.PROOF_TIMEOUT_FACTOR + ResourceConstants.FAST_PROOF_GRACE else {
                    return .idle
                }
                fastProofRequestsLeft -= 1
                lastProofRequestAt = now
                await requestProofAgain()
                return .retried
            }
            let deadline = rtt * ResourceConstants.PROOF_TIMEOUT_FACTOR
                + ResourceConstants.SENDER_GRACE_TIME
                + Double(attempt) * ResourceConstants.PER_RETRY_DELAY
            // Falls back to the advertisement rather than giving up on having a
            // clock: a resource in this state without a part timestamp should
            // not be reachable, and if it ever is, waiting forever is the one
            // outcome this whole change exists to remove.
            guard let sentAt = lastPartSentAt ?? advertisedAt,
                  now.timeIntervalSince(sentAt) > deadline else {
                return .idle
            }
            guard proofRetriesLeft > 0 else { return fail() }
            proofRetriesLeft -= 1

            // Ask the peer to re-send the proof it already sent.
            //
            // This used to be a comment saying there was no packet cache to
            // query and that waiting again was the only honest move. There is
            // one now. The proof is the single packet in a transfer with no
            // retransmission of its own — every part can be re-requested, the
            // proof cannot — so without this a lost proof failed a transfer
            // that had arrived complete.
            //
            // The expected proof packet can be built here without ever having
            // seen it: `expectedProof` was computed at prepare time as
            // `full_hash(plaintext + resource_hash)`, and the packet is that
            // preceded by the resource hash. Python does exactly this
            // (Resource.py:665-669) — pack the expected packet purely to learn
            // its hash, then ask for that hash.
            await requestProofAgain()

            lastPartSentAt = now
            return .retried

        default:
            // `.none`, `.queued`, `.assembling`, and the inbound `.advertised`
            // window before the app accepts. None of these are waiting on the
            // peer for something the watchdog could ask for again.
            return .idle
        }
    }

    /// Ask the peer for the proof it has already sent.
    private func requestProofAgain() async {
        if let link, let resourceHash = hash, let expectedProof {
            var proofPayload = Data()
            proofPayload.append(resourceHash)
            proofPayload.append(expectedProof)
            let header = PacketHeader(
                headerType: .header1,
                hasContext: false,
                hasIFAC: false,
                transportType: .broadcast,
                destinationType: .link,
                packetType: .proof,
                hopCount: 0
            )
            let expectedPacket = Packet(
                header: header,
                destination: await link.linkId,
                transportAddress: nil,
                context: ResourcePacketContext.resourceProof,
                data: proofPayload
            )
            try? await link.requestCachedPacket(hash: expectedPacket.getFullHash())
        }
    }

    /// How long a receiver waits for the parts it asked for.
    ///
    /// Scales with the outstanding work and the link's measured throughput,
    /// mirroring Python's `part_timeout_factor * expected_tof_remaining +
    /// RETRY_GRACE_TIME + extra_wait` (Resource.py:617). The point of the
    /// proportionality is that "late" on a Wi-Fi link and "late" on a LoRa link
    /// differ by orders of magnitude, and so does a round of two parts against
    /// a round of ten.
    private func receiverDeadline(rtt: TimeInterval) -> TimeInterval {
        let retriesUsed = ResourceConstants.RETRY_LIMIT - retriesLeft
        let extraWait = Double(retriesUsed) * ResourceConstants.PER_RETRY_DELAY

        let bitsPerPart = Double(effectiveSDU) * 8
        let rate = effectiveRateBitsPerSecond(rtt: rtt)

        // With no measured rate, allow three parts' worth of time — Python's
        // else-branch (Resource.py:619).
        let outstanding = measuredRate == nil
            ? ResourceConstants.UNMEASURED_PARTS_ALLOWANCE
            : Double(max(windowManager.outstanding, 1))

        let expectedTimeOfFlight = (outstanding * bitsPerPart) / rate

        // A receiver waiting on a hashmap update is waiting on a round trip it
        // cannot hurry; Python adds an allowance for it on the same line.
        let hashmapWait = waitingForHMU ? rtt : 0

        let scaled = ResourceConstants.PART_TIMEOUT_FACTOR * expectedTimeOfFlight
            + hashmapWait
            + ResourceConstants.RETRY_GRACE_TIME
            + extraWait

        // Never more aggressive than a flat RTT-derived wait.
        //
        // A measured rate taken over a short elapsed time is an overestimate —
        // the first part of a transfer arrives in milliseconds and implies a
        // link far faster than the one actually carrying it — and an
        // overestimated rate shortens this deadline. Clamping to the flat wait
        // means the work-scaling can only ever *extend* patience, which is the
        // only direction that is safe to be wrong in: a watchdog that fires
        // early re-requests parts that are still in flight, which is the
        // congestion it exists to prevent.
        let floor = rtt * ResourceConstants.PART_TIMEOUT_FACTOR
            + ResourceConstants.RETRY_GRACE_TIME
            + extraWait

        return max(floor, scaled)
    }

    /// Bytes per part, as this transfer actually sees them.
    ///
    /// `partSize` is set by `prepare()` and so exists only on the sending side;
    /// a receiver derives it from the advertisement, which is the same number
    /// the sender used.
    private var effectiveSDU: Int {
        if partSize > 0 { return partSize }
        guard numParts > 0 else { return ResourceConstants.SDU }
        return max(1, (transferSize + numParts - 1) / numParts)
    }

    /// Measured throughput in bytes/sec, or nil before anything has arrived.
    ///
    /// Deliberately not `calculateTransferRate`, which divides the resource's
    /// whole size by elapsed time and therefore reports a speed the link has
    /// never achieved.
    ///
    /// Measured up to the last part, not up to now. Up to now, the rate falls
    /// for as long as nothing arrives, the deadline worked out from it moves
    /// away as fast as the clock runs, and a part lost early in a transfer is
    /// never asked for again.
    private var measuredRate: Double? {
        guard receivedBytes > 0, let start = transferStartTime, let last = lastPartArrivedAt else { return nil }
        let elapsed = last.timeIntervalSince(start)
        guard elapsed > 0 else { return nil }
        let average = Double(receivedBytes) / elapsed
        // One stall drags the average down for the rest of the transfer. A fast
        // link has shown what it can do since.
        return windowManager.isFast ? max(average, windowManager.lastRoundRate) : average
    }

    /// Throughput in bits/sec, falling back to what one RTT implies when
    /// nothing has been measured yet. Python's `update_eifr`
    /// (Resource.py:561-571).
    private func effectiveRateBitsPerSecond(rtt: TimeInterval) -> Double {
        if let measured = measuredRate, measured > 0 { return measured * 8 }
        // One part per round trip is a pessimistic floor, which is the right
        // direction: it lengthens the deadline rather than shortening it.
        return max(1, Double(effectiveSDU) * 8 / rtt)
    }

    /// Drive the resource to `.failed`, and tell the peer it is over.
    ///
    /// `.failed` rather than `.cancelled`, and the difference is not cosmetic:
    /// LXMF treats `.cancelled` as terminal-no-retry and `.failed` as
    /// retryable (`handleOutboundResourceFailed`). The state table used to have
    /// no `.advertised → .failed` edge, so an unanswered advertisement — the
    /// commonest way a transfer dies — concluded as cancelled and was the one
    /// case that never got another attempt. Python's `cancel()` sets FAILED
    /// from every status below COMPLETE (Resource.py:1101-1102).
    ///
    /// The cancel packet matters too. Without it the peer keeps a dead transfer
    /// open until its own watchdog gives up, holding a window and, on the
    /// receiving side, a part buffer. Python sends RESOURCE_ICL from the
    /// initiator and RESOURCE_RCL from the receiver (Resource.py:1103-1116).
    @discardableResult
    private func fail() -> WatchdogOutcome {
        try? transitionState(to: .failed)

        if let send = sendCallback, let resHash = hash {
            var packet = Data()
            packet.append(isInbound
                ? ResourcePacketContext.resourceReject
                : ResourcePacketContext.resourceCancel)
            packet.append(resHash)
            // Detached because `fail()` is called from synchronous branches of
            // the watchdog, and a peer that never hears the cancel is a slower
            // failure than one that does — not a different one.
            Task { try? await send(packet) }
        }

        return .failed
    }

    /// Conclude because the link underneath has gone away.
    ///
    /// Distinct from `fail()` in one respect that matters: no cancel packet.
    /// There is no longer a link to send one on, and Python's `link_closed`
    /// path reaches `cancel()` with `link.status != ACTIVE`, which skips the
    /// send for the same reason (Resource.py:1104/1111).
    ///
    /// - Parameter behindSilence: The transfer ahead of this one on the link
    ///   met silence, and this one would have.
    public func concludeLinkClosed(behindSilence: Bool = false) {
        guard !state.isTerminal else { return }
        if state == .queued {
            neverOffered = true
            if behindSilence { offerWentUnanswered = true }
        }
        try? transitionState(to: .failed)
    }

    /// Retries left before this transfer is given up on. For tests and logging.
    public var remainingRetries: Int { retriesLeft }

    /// Advertisement retries left. For tests and logging.
    public var remainingAdvertisementRetries: Int { advertisementRetriesLeft }

    /// Test seam: age the activity clock without sleeping.
    ///
    /// `watchdogTick` already takes an injected `now`, but the *other* side of
    /// every deadline is stamped by real arrivals, so a test cannot otherwise
    /// separate "the request went out a while ago" from "nothing has arrived
    /// since" — which is precisely the distinction the receiver deadline turns
    /// on. Internal rather than public: this is a seam, not API.
    internal func setActivityForTesting(_ date: Date?) { lastActivityAt = date }

    // MARK: - Window Accessors

    /// Current window size.
    public var windowSize: Int {
        windowManager.currentWindow
    }

    /// Number of parts currently outstanding (requested but not received).
    public var outstandingCount: Int {
        windowManager.outstanding
    }

    /// Highest consecutive completed part index.
    public var consecutiveHeight: Int {
        windowManager.height
    }

    // MARK: - Part Assembly

    /// Get expected hash for a part from hashmap.
    ///
    /// - Parameter index: Part index (0-based)
    /// - Returns: 4-byte expected hash from hashmap
    /// - Throws: ResourceError if hashmap not available or index out of range
    public func getPartHash(at index: Int) throws -> Data {
        guard let hashmap = hashmap else {
            throw ResourceError.invalidState(
                expected: "hashmap available",
                actual: "no hashmap"
            )
        }

        guard index >= 0 && index < numParts else {
            throw ResourceError.partMissing(index: index)
        }

        let startByte = hashmap.startIndex + index * ResourceConstants.MAPHASH_LEN
        let endByte = startByte + ResourceConstants.MAPHASH_LEN

        guard endByte <= hashmap.endIndex else {
            throw ResourceError.partMissing(index: index)
        }

        return hashmap[startByte..<endByte]
    }

    /// Check if all parts have been received.
    public var isComplete: Bool {
        get {
            guard state == .assembling || state == .awaitingProof || state == .complete else {
                return false
            }
            return partsReceivedCount == partsReceived.count
        }
    }

    /// Count of received parts.
    public var receivedCount: Int {
        partsReceivedCount
    }

    /// Assemble received parts into original data.
    ///
    /// Performs final assembly steps:
    /// 1. Concatenate all parts in order
    /// 2. Remove random hash prefix (4 bytes)
    /// 3. Decompress if compressed flag is set
    /// 4. Transition to complete state
    ///
    /// - Returns: Original uncompressed data
    /// - Throws: ResourceError if not all parts received or decompression fails
    public func assemble() throws -> Data {
        guard state == .assembling || state == .awaitingProof else {
            throw ResourceError.invalidState(
                expected: "assembling or awaitingProof",
                actual: "\(state)"
            )
        }

        // Verify all parts received
        guard isComplete else {
            let missing = partsReceived.enumerated()
                .filter { !$0.element }
                .map { $0.offset }
            throw ResourceError.transferFailed(
                reason: "Missing parts: \(missing)"
            )
        }

        // Step 1: Concatenate all parts
        var assembled = Data()
        assembled.reserveCapacity(receivedBytes)
        for part in parts {
            guard let partData = part else {
                throw ResourceError.transferFailed(reason: "Part is nil despite isComplete check")
            }
            assembled.append(partData)
        }

        // Verify assembled data size matches transfer size
        guard assembled.count == transferSize else {
            throw ResourceError.transferFailed(
                reason: "Assembled size \(assembled.count) != transfer size \(transferSize)"
            )
        }

        // Step 2: Link-decrypt the assembled data
        // Python: if self.encrypted: data = self.link.decrypt(stream)
        // Resource parts are transmitted encrypted; the link does NOT decrypt
        // resource data packets (context 0x01 is passthrough).
        let decrypted: Data
        if let decrypt = decryptCallback {
            decrypted = try decrypt(assembled)
        } else {
            decrypted = assembled
        }

        // Step 3: Remove random hash prefix (4 bytes)
        guard decrypted.count >= ResourceConstants.RANDOM_HASH_SIZE else {
            throw ResourceError.transferFailed(
                reason: "Decrypted data too short to contain random hash prefix"
            )
        }
        let dataWithoutRandomHash = decrypted.dropFirst(ResourceConstants.RANDOM_HASH_SIZE)

        // A segment is never larger than was advertised: one segment of a
        // split transfer holds at most `MAX_EFFICIENT_SIZE`, and an unsplit
        // one is exactly `d` (Resource.py:283-318). Compression is the only
        // way to exceed that, so this is what stops a few hundred bytes on
        // the wire from becoming 64 MB in memory after an application
        // accepted a transfer on the strength of the size it was told.
        let largest = totalSegments > 1
            ? min(originalSize, ResourceConstants.MAX_EFFICIENT_SIZE) : originalSize

        // Step 4: Decompress if needed. The decompressor is handed the bound
        // and stops there, rather than producing the bomb and being checked
        // afterwards.
        let finalData: Data
        if compressed {
            finalData = try ResourceCompression.decompress(Data(dataWithoutRandomHash), maxOutput: largest)
        } else {
            finalData = Data(dataWithoutRandomHash)
        }
        guard finalData.count <= largest else {
            throw ResourceError.transferFailed(
                reason: "Segment is \(finalData.count) bytes, more than the \(largest) advertised")
        }

        // Verify the reassembled segment against the hash the sender advertised.
        //
        // Python's check is `full_hash(data + random_hash) == self.hash`
        // (Resource.py:698), over this *segment's* plaintext. This used to
        // compare `finalData.count` against `originalSize`, which is the
        // advertisement's `d` — the size of the whole transfer. On a split
        // transfer those can never be equal, so every segment threw here, the
        // error was swallowed by the caller's `catch`, and the transfer stalled
        // with the receiver holding every part and the sender waiting for a
        // proof that was never sent.
        //
        // The hash is also a strictly stronger check than the length was: it
        // validates content and ordering, not just the total byte count.
        if let expectedHash = hash, let rHash = randomHash {
            var verification = finalData
            verification.append(rHash)
            guard Hashing.fullHash(verification) == expectedHash else {
                throw ResourceError.transferFailed(
                    reason: "Assembled segment hash does not match advertised resource hash"
                )
            }
        } else if finalData.count != originalSize {
            // No advertised hash available — only reachable for a resource
            // assembled outside the normal inbound path. Fall back to the
            // length check, which is still meaningful for a single segment.
            throw ResourceError.transferFailed(
                reason: "Final size \(finalData.count) != original size \(originalSize)"
            )
        }

        // Step 4: Store assembled data and transition to complete
        self.assembledData = finalData
        try transitionState(to: .complete)

        return finalData
    }
}
