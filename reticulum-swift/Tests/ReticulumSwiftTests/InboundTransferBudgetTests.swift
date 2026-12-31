// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  InboundTransferBudgetTests.swift
//  ReticulumSwiftTests
//
//  How much a sender can make this side hold: the size of one transfer, the
//  total across links, and what happens to the room when a transfer ends.
//

import XCTest
import CryptoKit
@testable import ReticulumSwift

final class InboundTransferBudgetTests: XCTestCase {

    // MARK: - Harness

    private actor Sent {
        private(set) var packets: [Data] = []
        func append(_ data: Data) { packets.append(data) }
    }

    private final class Collector: ResourceCallbacks, @unchecked Sendable {
        private let lock = NSLock()
        private var _delivered: [Data] = []
        private var _failed = 0
        var delivered: [Data] { lock.lock(); defer { lock.unlock() }; return _delivered }
        var failed: Int { lock.lock(); defer { lock.unlock() }; return _failed }
        func resourceConcluded(_ resource: Resource) async {
            let data = await resource.state == .complete ? await resource.assembledData : nil
            lock.withLock {
                if let data { _delivered.append(data) } else { _failed += 1 }
            }
        }
    }

    private struct Peer {
        let link: Link
        let sent: Sent
        let collector: Collector
    }

    /// An established link that takes everything offered, within `budget`.
    /// The MTU is TCP's, so that a full segment is a handful of parts.
    private func makePeer(_ budget: InboundTransferBudget?) async throws -> Peer {
        let identity = Identity()
        let dest = Destination(identity: identity, appName: "test", aspects: ["budget"])
        var requestData = Data()
        requestData.append(Curve25519.KeyAgreement.PrivateKey().publicKey.rawRepresentation)
        requestData.append(Curve25519.Signing.PrivateKey().publicKey.rawRepresentation)
        requestData.append(IncomingLinkRequest.encodeSignaling(mtu: 262_144, mode: LinkConstants.MODE_DEFAULT))
        let header = PacketHeader(headerType: .header1, hasContext: false, transportType: .broadcast,
                                  destinationType: .single, packetType: .linkRequest, hopCount: 0)
        let packet = Packet(header: header, destination: dest.hash, context: 0x00, data: requestData)
        let link = Link(incomingRequest: try IncomingLinkRequest(data: requestData, packet: packet),
                        destination: dest, identity: identity)
        try await link.deriveResponderKeys()
        await link.forceActiveForTesting()
        let sent = Sent(), collector = Collector()
        await link.setSendCallback { await sent.append($0) }
        await link.setResourceCallbacks(collector)
        await link.setInboundTransferBudget(budget)
        await link.setResourceStrategy(.acceptAll)
        return Peer(link: link, sent: sent, collector: collector)
    }

    private struct Segment {
        let advertisement: ResourceAdvertisement
        let parts: [Data]
    }

    /// One segment as a sender builds it.
    private func segment(_ plaintext: Data, over link: Link, size: Int? = nil,
                         index: Int = 1, of total: Int = 1, original: Data? = nil,
                         corrupt: Bool = false) async throws -> Segment {
        let randomHash = Data([1, 2, 3, 4])
        let wire = try await link.encrypt(randomHash + plaintext)
        let partSize = await link.resourcePartSize
        let parts = stride(from: 0, to: wire.count, by: partSize).map {
            Data(wire[(wire.startIndex + $0)..<min(wire.startIndex + $0 + partSize, wire.endIndex)])
        }
        let hash = corrupt ? Data((0..<32).map { _ in UInt8.random(in: 0...255) })
            : Hashing.fullHash(plaintext + randomHash)
        return Segment(advertisement: ResourceAdvertisement(
            transferSize: wire.count, dataSize: size ?? plaintext.count, numParts: parts.count,
            hash: hash, randomHash: randomHash, originalHash: original ?? hash,
            segmentIndex: index, totalSegments: total, requestId: nil,
            flags: ResourceFlags(encrypted: true, compressed: false, split: total > 1),
            hashmapChunk: parts.reduce(into: Data()) { $0 += ResourceHashmap.partHash($1, randomHash: randomHash) }
        ), parts: parts)
    }

    /// An advertisement with nothing behind it.
    private func offer(size: Int, index: Int = 1, of total: Int? = nil, transferSize: Int? = nil) -> ResourceAdvertisement {
        let hash = Data((0..<32).map { _ in UInt8.random(in: 0...255) })
        let transferSize = transferSize ?? min(size, ResourceConstants.MAX_EFFICIENT_SIZE) + 64
        return ResourceAdvertisement(
            transferSize: transferSize, dataSize: size, numParts: 1, hash: hash,
            randomHash: Data([1, 2, 3, 4]), originalHash: hash, segmentIndex: index,
            totalSegments: total ?? Resource.segmentCount(forTotalSize: size), requestId: nil,
            flags: ResourceFlags(encrypted: true, compressed: false, split: false),
            hashmapChunk: Data(repeating: 7, count: 4))
    }

    private func advertise(_ advertisement: ResourceAdvertisement, to peer: Peer) async throws {
        await peer.link.handleResourcePacket(
            context: ResourcePacketContext.resourceAdvertisement, data: try advertisement.pack())
    }

    private func send(_ segment: Segment, to peer: Peer) async throws {
        try await advertise(segment.advertisement, to: peer)
        for part in segment.parts {
            await peer.link.handleResourcePacket(context: ResourcePacketContext.resource, data: part)
        }
    }

    private func contexts(_ peer: Peer) async throws -> [UInt8] {
        try await peer.sent.packets.map { try Packet(from: $0).context }
    }

    private let full = ResourceConstants.MAX_EFFICIENT_SIZE

    // MARK: - One transfer

    func testATransferPastTheLimitIsRefusedByItsAdvertisedSize() async throws {
        let budget = InboundTransferBudget(maxTransferBytes: 5_000_000, maxTotalBytes: 20_000_000)
        let peer = try await makePeer(budget)

        try await advertise(offer(size: 5_000_001), to: peer)
        let refused = try await contexts(peer)
        XCTAssertEqual(refused, [ResourcePacketContext.resourceReject], "the sender must be told no")
        XCTAssertEqual(budget.totalHeld, 0)

        try await advertise(offer(size: 5_000_000), to: peer)
        let taken = try await contexts(peer)
        XCTAssertEqual(taken.last, ResourcePacketContext.resourceRequest, "a transfer at the limit is taken")
        XCTAssertEqual(budget.totalHeld, full, "only the segment arriving is counted")
    }

    func testALinkWithNoBudgetTakesAnySize() async throws {
        let peer = try await makePeer(nil)
        try await advertise(offer(size: 5_000_000_000), to: peer)
        let taken = try await contexts(peer)
        XCTAssertEqual(taken, [ResourcePacketContext.resourceRequest])
    }

    func testNumbersThatDoNotAgreeAreRefused() async throws {
        let budget = InboundTransferBudget(maxTransferBytes: 5_000_000, maxTotalBytes: 20_000_000)
        for bad in [offer(size: 100, of: 40),                     // more segments than 100 bytes need
                    offer(size: 100, index: 2, of: 1),            // past the last segment
                    offer(size: 100, index: 0, of: 1),
                    offer(size: 100, transferSize: 3_000_000)] {  // more on the wire than promised
            XCTAssertEqual(budget.decide(on: bad, link: UUID(), linkHolds: 0, isContinuing: false), .refuse)
        }
        XCTAssertEqual(budget.totalHeld, 0)
    }

    func testASplitTransferWithinTheLimitArrivesWhole() async throws {
        let budget = InboundTransferBudget(maxTransferBytes: 1_500_000, maxTotalBytes: 1_500_000)
        let peer = try await makePeer(budget)
        let message = Data((0..<1_500_000).map { UInt8(truncatingIfNeeded: $0 &* 31) })
        let first = try await segment(Data(message.prefix(full)), over: peer.link, size: message.count, index: 1, of: 2)
        try await send(first, to: peer)
        XCTAssertEqual(budget.totalHeld, full)
        let second = try await segment(Data(message.dropFirst(full)), over: peer.link, size: message.count,
                                       index: 2, of: 2, original: first.advertisement.hash)
        try await send(second, to: peer)
        XCTAssertEqual(peer.collector.delivered, [message])
        XCTAssertEqual(budget.totalHeld, 0, "room must come back once the message is handed over")
    }

    /// With a limit the last segment is refused as it is offered; without one,
    /// as for a page or a file, it is dropped as it lands.
    func testASplitTransferThatGrowsPastItsAdvertisedSizeIsDropped() async throws {
        for budget in [InboundTransferBudget(maxTransferBytes: 5_000_000, maxTotalBytes: 20_000_000), nil] {
            let peer = try await makePeer(budget)
            let first = try await segment(Data(repeating: 0x42, count: full), over: peer.link,
                                          size: 1_200_000, index: 1, of: 2)
            try await send(first, to: peer)
            let before = await peer.link.heldInboundAssemblyCountForTesting
            XCTAssertEqual(before, 1)
            let second = try await segment(Data(repeating: 0x43, count: full), over: peer.link,
                                           size: 1_200_000, index: 2, of: 2, original: first.advertisement.hash)
            try await send(second, to: peer)
            XCTAssertEqual(peer.collector.delivered, [])
            let held = await peer.link.heldInboundAssemblyCountForTesting
            XCTAssertEqual(held, 0)
            XCTAssertEqual(budget?.totalHeld ?? 0, 0)
        }
    }

    // MARK: - The total

    func testTheTotalIsSharedAcrossLinksAndRunningOutIsNotAReject() async throws {
        let budget = InboundTransferBudget(maxTransferBytes: 1_000_000, maxTotalBytes: 2_000_000)
        let first = try await makePeer(budget), second = try await makePeer(budget)
        try await advertise(offer(size: 1_000_000), to: first)
        try await advertise(offer(size: 1_000_000), to: first)
        XCTAssertEqual(budget.totalHeld, 2_000_000)

        // LXMF never sends a rejected message again, so this has to be silence.
        try await advertise(offer(size: 1_000), to: second)
        let waiting = try await contexts(second)
        XCTAssertEqual(waiting, [])

        await first.link.close()
        XCTAssertEqual(budget.totalHeld, 0)
        try await advertise(offer(size: 1_000), to: second)
        let taken = try await contexts(second)
        XCTAssertEqual(taken, [ResourcePacketContext.resourceRequest])
    }

    func testAnAdvertisementSentAgainIsCountedOnce() async throws {
        let budget = InboundTransferBudget(maxTransferBytes: 1_000_000, maxTotalBytes: 1_500_000)
        let peer = try await makePeer(budget)
        let same = offer(size: 1_000_000)
        try await advertise(same, to: peer)
        try await advertise(same, to: peer)
        XCTAssertEqual(budget.totalHeld, 1_000_000)
        let taken = try await contexts(peer)
        XCTAssertEqual(taken.count, 2)
    }

    // MARK: - Room comes back

    func testACorruptSegmentIsLetGo() async throws {
        let budget = InboundTransferBudget(maxTransferBytes: 1_000_000, maxTotalBytes: 2_000_000)
        let peer = try await makePeer(budget)
        for _ in 0..<5 {
            let bad = try await segment(Data(repeating: 1, count: 900_000), over: peer.link, corrupt: true)
            try await send(bad, to: peer)
        }
        XCTAssertEqual(peer.collector.failed, 5, "each must be concluded as failed")
        XCTAssertEqual(budget.totalHeld, 0)
    }

    func testASplitTransferWithNoNextSegmentIsDroppedInTime() async throws {
        let budget = InboundTransferBudget(maxTransferBytes: 5_000_000, maxTotalBytes: 20_000_000)
        let peer = try await makePeer(budget)
        let first = try await segment(Data(repeating: 9, count: full), over: peer.link, size: 3_000_000, index: 1, of: 3)
        try await send(first, to: peer)

        await peer.link.sweepResourceDeadlinesForTesting(now: Date() + Link.inboundAssemblyTimeout - 30)
        XCTAssertEqual(budget.totalHeld, full, "a slow sender keeps what it has sent")
        await peer.link.sweepResourceDeadlinesForTesting(now: Date() + Link.inboundAssemblyTimeout + 30)
        XCTAssertEqual(budget.totalHeld, 0)
    }

    func testACancelledTransferGivesItsRoomBack() async throws {
        let budget = InboundTransferBudget(maxTransferBytes: 5_000_000, maxTotalBytes: 20_000_000)
        let peer = try await makePeer(budget)
        let one = offer(size: 1_000_000)
        try await advertise(one, to: peer)
        await peer.link.handleResourcePacket(context: ResourcePacketContext.resourceCancel, data: one.hash)
        XCTAssertEqual(budget.totalHeld, 0)
    }

    // MARK: - What the phone can spare

    func testInTheBackgroundOnlyASmallerTransferStarts() {
        let budget = InboundTransferBudget(maxTransferBytes: 100_000_000, maxTotalBytes: 200_000_000,
                                           maxBackgroundBytes: 50_000_000, availableMemory: { nil })
        let big = offer(size: 60_000_000), small = offer(size: 40_000_000)
        budget.setForeground(false)
        XCTAssertEqual(budget.decide(on: big, link: UUID(), linkHolds: 0, isContinuing: false), .noRoom)
        XCTAssertEqual(budget.decide(on: small, link: UUID(), linkHolds: 0, isContinuing: false), .accept)
        XCTAssertEqual(budget.decide(on: big, link: UUID(), linkHolds: 55_000_000, isContinuing: true), .accept,
                       "one under way when the app left the screen is left to finish")
        budget.setForeground(true)
        XCTAssertEqual(budget.decide(on: big, link: UUID(), linkHolds: 0, isContinuing: false), .accept)
    }

    func testATransferWaitsWhenMemoryIsShort() {
        let budget = InboundTransferBudget(maxTransferBytes: 100_000_000, maxTotalBytes: 200_000_000,
                                           availableMemory: { 100_000_000 })
        XCTAssertEqual(budget.decide(on: offer(size: 60_000_000), link: UUID(), linkHolds: 0, isContinuing: false), .noRoom)
        XCTAssertEqual(budget.decide(on: offer(size: 5_000_000), link: UUID(), linkHolds: 0, isContinuing: false), .accept)
    }
}
