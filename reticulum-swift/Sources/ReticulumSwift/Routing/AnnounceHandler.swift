// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  AnnounceHandler.swift
//  ReticulumSwift
//
//  Processes received announce packets according to Reticulum protocol rules.
//  Validates signatures, records paths, and determines rebroadcast behavior.
//
//  The AnnounceHandler implements:
//  - Deduplication via announce hash tracking
//  - Hop limit enforcement (128 max)
//  - Signature validation using AnnounceValidator
//  - Path recording with mode-specific expiration
//  - Mode-based rebroadcast decisions
//

import Foundation
import os.log

private let logger = Logger(subsystem: "net.reticulum", category: "AnnounceHandler")

// MARK: - Process Result

/// Result of processing an announce packet.
public enum AnnounceProcessResult: Sendable, Equatable {
    /// Packet was ignored (not processed).
    case ignored(reason: AnnounceIgnoreReason)

    /// Path was recorded but not rebroadcast.
    case recorded(destinationHash: Data)

    /// Path was recorded and packet should be rebroadcast.
    case recordedAndRebroadcast(destinationHash: Data, packet: Packet)
}

/// Reason why an announce was ignored.
public enum AnnounceIgnoreReason: Sendable, Equatable {
    /// Announce was already seen (duplicate).
    case alreadySeen

    /// Hop count exceeds maximum limit.
    case hopLimitExceeded

    /// Signature verification failed.
    case invalidSignature

    /// Packet format is invalid.
    case invalidFormat

    /// The announce's keys do not derive the destination it claims, or it
    /// claims a destination already known under a different key. Both are
    /// attempts to speak for an address the announcer does not own — see
    /// `AnnounceValidator.validate`.
    case destinationNotOwned
}

// MARK: - Announce Handler

/// Actor that processes received announce packets.
///
/// AnnounceHandler implements the Reticulum announce processing protocol:
/// 1. Deduplication: Tracks seen announce hashes to ignore duplicates
/// 2. Hop limit: Enforces maximum 128 hops
/// 3. Validation: Verifies signatures for SINGLE/GROUP/LINK destinations
/// 4. Path recording: Updates path table with learned routes
/// 5. Rebroadcast: Determines whether to propagate based on interface mode
///
/// Example usage:
/// ```swift
/// let handler = AnnounceHandler(pathTable: pathTable)
/// let result = try await handler.process(
///     packet: announcePacket,
///     from: "tcp-1",
///     interfaceMode: .full
/// )
/// switch result {
/// case .ignored(let reason):
///     print("Announce ignored: \(reason)")
/// case .recorded(let hash):
///     print("Path recorded for \(hash.hexDescription)")
/// case .recordedAndRebroadcast(let hash, let packet):
///     print("Rebroadcasting announce for \(hash.hexDescription)")
///     // Send packet to other interfaces
/// }
/// ```
public actor AnnounceHandler {

    // MARK: - Properties

    /// Path table for recording learned routes.
    private let pathTable: PathTable

    /// Set of seen announce hashes for deduplication.
    private var seenAnnounces: Set<Data> = []

    /// The public key each destination was last seen announcing with.
    ///
    /// Python's `Identity.known_destinations`, which `validate_announce`
    /// consults to refuse a key change for a destination it already knows.
    /// Held here rather than globally: this actor is the one place announces
    /// are accepted, so it is the one place that can answer the question.
    private var knownPublicKeys: [Data: Data] = [:]

    /// Maximum hop count allowed (Reticulum standard is 128).
    public let maxHops: UInt8 = TransportConstants.PATHFINDER_M

    /// Maximum size of seenAnnounces set before pruning.
    public let seenAnnouncesMaxSize: Int = 10000

    // MARK: - Initialization

    /// Create an announce handler with the specified path table.
    ///
    /// - Parameter pathTable: Path table for recording paths.
    public init(pathTable: PathTable) {
        self.pathTable = pathTable
    }

    // MARK: - Processing

    /// Process a received announce packet.
    ///
    /// Processing steps:
    /// 1. Compute announce hash for deduplication
    /// 2. Check if already seen (return .ignored if so and the path is live)
    /// 3. Check hop limit (return .ignored if exceeded)
    /// 4. Parse and validate announce (signature verification)
    /// 5. Record path in path table with mode-specific expiration
    /// 6. Add to seen announces
    /// 7. Determine rebroadcast based on interface mode
    ///
    /// - Parameters:
    ///   - packet: The announce packet to process
    ///   - interfaceId: ID of the interface that received the packet
    ///   - interfaceMode: Mode of the receiving interface
    /// - Returns: Processing result indicating action taken
    /// - Throws: Never (errors are returned as .ignored results)
    public func process(
        packet: Packet,
        from interfaceId: String,
        interfaceMode: InterfaceMode
    ) async -> AnnounceProcessResult {
        logger.debug("Processing announce from \(interfaceId), hops=\(packet.header.hopCount), data=\(packet.data.count) bytes")

        // 1. Compute announce hash for deduplication
        let announceHash = computeAnnounceHash(packet)

        // 2. Check deduplication. A repeat still counts when there is no route:
        // it can be a hub's answer to a request for one, and Python's own
        // duplicate filter lets announces through for the path table to judge.
        if seenAnnounces.contains(announceHash), await pathTable.hasPath(for: packet.destination) {
            logger.debug("Ignored: already seen")
            // Validated when first seen; only the interface can be news.
            if await pathTable.adoptBetterCopy(
                of: packet.data, for: packet.destination, interfaceId: interfaceId,
                hopCount: packet.header.hopCount + 1, nextHop: nextHop(of: packet)) {
                logger.info("Moved a route to \(interfaceId, privacy: .public), which carried the same announce")
            }
            return .ignored(reason: .alreadySeen)
        }

        // 3. Check hop limit
        if packet.header.hopCount >= maxHops {
            logger.warning("Ignored: hop limit exceeded (\(packet.header.hopCount) >= \(self.maxHops))")
            return .ignored(reason: .hopLimitExceeded)
        }

        // 4. Parse and validate announce
        let parsed: ParsedAnnounce
        let isPlain = packet.header.destinationType == .plain
        logger.debug("Parsing announce, isPlain=\(isPlain)")

        do {
            parsed = try AnnounceValidator.parseAndValidate(
                packet: packet,
                isPlain: isPlain,
                knownPublicKey: knownPublicKeys[packet.destination]
            )
            logger.debug("Parsed successfully: destHash=\(parsed.destinationHash.prefix(8).map { String(format: "%02x", $0) }.joined())")
        } catch {
            logger.warning("Parse/validate error: \(error)")
            if let validationError = error as? AnnounceValidationError {
                switch validationError {
                case .signatureInvalid:
                    return .ignored(reason: .invalidSignature)
                case .destinationNotOwned, .publicKeyChanged:
                    return .ignored(reason: .destinationNotOwned)
                default:
                    break
                }
            }
            return .ignored(reason: .invalidFormat)
        }

        // Remember the key this destination announced with, so a later announce
        // claiming the same destination with a different key is refused rather
        // than silently replacing it.
        if let keys = parsed.publicKeys, !parsed.isPlain {
            knownPublicKeys[parsed.destinationHash] = keys
            // Bounded alongside `seenAnnounces` and pruned the same way it is:
            // about a tenth at a time, rather than emptied.
            //
            // The difference matters here more than it does for a dedup set.
            // This map backs a security check — refusing an announce that
            // claims a known destination under a different key — so emptying it
            // wholesale switches that check off for *every* destination at
            // once, until each re-announces and re-seeds its entry. Pruning
            // costs the check only for the entries actually dropped.
            if knownPublicKeys.count > seenAnnouncesMaxSize {
                for key in knownPublicKeys.keys.prefix(seenAnnouncesMaxSize / 10) {
                    knownPublicKeys.removeValue(forKey: key)
                }
            }
        }

        // 5. Record path in path table
        // For PLAIN destinations, we need to handle missing public keys
        let publicKeys = parsed.publicKeys ?? Data(repeating: 0, count: 64)

        let nextHop = nextHop(of: packet)

        // Debug: Log announce header type and nextHop extraction
        let destHex = parsed.destinationHash.prefix(8).logHex
        logger.debug("Announce processing: dest=\(destHex), headerType=\(String(describing: packet.header.headerType)), hopCount=\(packet.header.hopCount)")
        if let nh = nextHop {
            let nhHex = nh.prefix(8).logHex
            if packet.header.headerType == .header2 {
                logger.debug("HEADER_2 announce: nextHop=\(nhHex) (from transportAddress)")
            } else {
                logger.debug("HEADER_1 announce with hops>0: nextHop=\(nhHex) (set to destHash for relay forwarding)")
            }
        } else {
            logger.debug("Direct announce (hops=0): no nextHop needed")
        }

        let pathRecorded = await pathTable.record(
            destinationHash: parsed.destinationHash,
            publicKeys: publicKeys,
            randomBlob: parsed.randomHash,
            interfaceId: interfaceId,
            hopCount: packet.header.hopCount + 1, // Increment for next hop
            expiration: interfaceMode.pathExpiration,
            ratchet: parsed.ratchet,  // Pass ratchet for forward secrecy encryption
            appData: parsed.applicationData,  // 1.6 extension block stripped
            nextHop: nextHop,  // Pass transport address for multi-hop routing
            announceData: packet.data  // Cache raw announce payload for path responses
        )

        // Only proceed if path was actually recorded (not a replay or worse path)
        guard pathRecorded else {
            // Path was rejected (replay or worse hop count), but still mark as seen
            addToSeenAnnounces(announceHash)
            return .ignored(reason: .alreadySeen)
        }

        // 6. Add announce hash to seen set
        addToSeenAnnounces(announceHash)

        // 7. Determine rebroadcast based on interface mode
        if interfaceMode.shouldPropagateAnnounces {
            // Create rebroadcast packet with incremented hop count
            let rebroadcastPacket = createRebroadcastPacket(from: packet)
            return .recordedAndRebroadcast(
                destinationHash: parsed.destinationHash,
                packet: rebroadcastPacket
            )
        } else {
            return .recorded(destinationHash: parsed.destinationHash)
        }
    }

    // MARK: - Private Helpers

    /// Compute announce hash for deduplication.
    ///
    /// C4: Uses the packet's full hash (SHA256 of wire-format hashable part),
    /// matching Python's `packet.packet_hash`. This allows announces via
    /// different relay hops (different transport address, incremented hop count)
    /// to produce different hashes, letting potentially better paths through.
    ///
    /// - Parameter packet: Packet to hash
    /// - Returns: 32-byte SHA256 packet hash
    private func computeAnnounceHash(_ packet: Packet) -> Data {
        return packet.getFullHash()
    }

    /// Whom to route through, going by an announce.
    /// - HEADER_2: the transport node that relayed it.
    /// - HEADER_1 with hops > 0: the destination hash, as Python's
    ///   `received_from`. HEADER_2 conversion then works with the relay unknown.
    private func nextHop(of packet: Packet) -> Data? {
        if packet.header.headerType == .header2, let relay = packet.transportAddress { return relay }
        return packet.header.hopCount > 0 ? packet.destination : nil
    }

    /// Add an announce hash to the seen set, pruning if needed.
    ///
    /// - Parameter hash: Hash to add
    private func addToSeenAnnounces(_ hash: Data) {
        // Prune if over max size (remove oldest by removing arbitrary element)
        if seenAnnounces.count >= seenAnnouncesMaxSize {
            // Remove approximately 10% of entries to avoid frequent pruning
            let removeCount = seenAnnouncesMaxSize / 10
            for _ in 0..<removeCount {
                if let first = seenAnnounces.first {
                    seenAnnounces.remove(first)
                }
            }
        }
        seenAnnounces.insert(hash)
    }

    /// Create a rebroadcast packet with incremented hop count.
    ///
    /// - Parameter original: Original packet to rebroadcast
    /// - Returns: New packet with hop count + 1
    private func createRebroadcastPacket(from original: Packet) -> Packet {
        // Create new header with incremented hop count
        let newHeader = PacketHeader(
            headerType: original.header.headerType,
            hasContext: original.header.hasContext,
            hasIFAC: original.header.hasIFAC,
            transportType: original.header.transportType,
            destinationType: original.header.destinationType,
            packetType: original.header.packetType,
            hopCount: original.header.hopCount + 1
        )

        return Packet(
            header: newHeader,
            destination: original.destination,
            transportAddress: original.transportAddress,
            context: original.context,
            data: original.data
        )
    }

    // MARK: - Testing Support

    /// Number of seen announces (for testing).
    public var seenCount: Int {
        seenAnnounces.count
    }

    /// Check if an announce hash has been seen (for testing).
    ///
    /// - Parameter packet: Packet to check
    /// - Returns: true if the announce hash has been seen
    public func hasSeen(packet: Packet) -> Bool {
        let hash = computeAnnounceHash(packet)
        return seenAnnounces.contains(hash)
    }

    /// Clear all seen announces (for testing).
    public func clearSeen() {
        seenAnnounces.removeAll()
    }
}
