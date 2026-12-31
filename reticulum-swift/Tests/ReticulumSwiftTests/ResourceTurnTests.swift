// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  ResourceTurnTests.swift
//  ReticulumSwiftTests
//
//  A link carries one outgoing transfer at a time, as Python's does. See
//  port-deviations.md, "One outgoing transfer at a time on a link".
//

import XCTest
@testable import ReticulumSwift

final class ResourceTurnTests: XCTestCase {

    /// What crossed the wire, in order.
    private actor Wire {
        private(set) var offered = 0
        private(set) var proven = 0
        private(set) var mostAtOnce = 0
        func offer() { offered += 1; mostAtOnce = max(mostAtOnce, offered - proven) }
        func prove() { proven += 1 }
    }

    private actor Ended: ResourceCallbacks {
        private(set) var hashes: [Data] = []
        private(set) var neverOffered = 0
        private(set) var unanswered = 0
        func resourceConcluded(_ resource: Resource) async {
            if let hash = await resource.hash { hashes.append(hash) }
            if await resource.neverOffered { neverOffered += 1 }
            if await resource.offerWentUnanswered { unanswered += 1 }
        }
    }

    private func payload(_ size: Int) -> Data { Data((0..<size).map { _ in UInt8.random(in: 0...255) }) }

    private func wait(_ limit: TimeInterval = 20, until done: () async -> Bool) async throws {
        let end = Date().addingTimeInterval(limit)
        while await !done(), Date() < end { try await Task.sleep(nanoseconds: 20_000_000) }
    }

    /// Five handed over together arrive one after another, in that order, a
    /// split one among them.
    func testTransfersHandedOverTogetherTakeTurns() async throws {
        let wire = Wire(), ended = Ended()
        let pair = try await TransferPair(toReceiver: { context, _ in
            if context == ResourcePacketContext.resourceAdvertisement { await wire.offer() }
            return true
        }, toSender: { context, _ in
            if context == ResourcePacketContext.resourceProof { await wire.prove() }
            return true
        })
        defer { pair.stop() }
        await pair.sender.setResourceCallbacks(ended)

        var sent: [Resource] = []
        for size in [3_000, 9_000, 1_200_000, 2_000, 4_000] {
            sent.append(try await pair.sender.sendResource(data: payload(size)))
        }
        try await wait { await ended.hashes.count == sent.count }

        var expected: [Data] = []
        for resource in sent {
            let state = await resource.state
            XCTAssertEqual(state, .complete)
            expected.append(await resource.hash ?? Data())
        }
        let hashes = await ended.hashes
        XCTAssertEqual(hashes, expected)
    }

    /// The same, counting offers: the second goes out once the first is proven.
    func testTheNextIsOfferedOnceTheOneBeforeIsProven() async throws {
        let wire = Wire(), ended = Ended()
        let pair = try await TransferPair(toReceiver: { context, _ in
            if context == ResourcePacketContext.resourceAdvertisement { await wire.offer() }
            return true
        }, toSender: { context, _ in
            if context == ResourcePacketContext.resourceProof { await wire.prove() }
            return true
        })
        defer { pair.stop() }
        await pair.sender.setResourceCallbacks(ended)
        for _ in 0..<6 { _ = try await pair.sender.sendResource(data: payload(3_000)) }
        try await wait { await ended.hashes.count == 6 }
        let offered = await wire.offered, most = await wire.mostAtOnce
        XCTAssertEqual(offered, 6)
        XCTAssertEqual(most, 1)
    }

    /// One the far end turns down makes way for the next.
    func testARefusedTransferMakesWay() async throws {
        let ended = Ended()
        let pair = try await TransferPair()
        defer { pair.stop() }
        await pair.sender.setResourceCallbacks(ended)
        await pair.receiver.setResourceStrategy(.acceptNone)
        let first = try await pair.sender.sendResource(data: payload(3_000))
        await pair.receiver.setResourceStrategy(.acceptAll)
        let second = try await pair.sender.sendResource(data: payload(3_000))
        let waiting = await second.state
        XCTAssertEqual(waiting, .queued)
        await pair.sender.handleResourcePacket(context: ResourcePacketContext.resourceReject,
                                               data: await first.hash ?? Data())
        try await wait { await ended.hashes.count == 2 }
        let state = await second.state
        XCTAssertEqual(state, .complete)
    }

    /// The link closing ends those still waiting, and says they were never
    /// offered, so nobody counts it as a try.
    func testAClosedLinkEndsTheWaitingOnesAsNeverOffered() async throws {
        let ended = Ended()
        let pair = try await TransferPair(toReceiver: { _, _ in false })
        defer { pair.stop() }
        await pair.sender.setResourceCallbacks(ended)
        for _ in 0..<3 { _ = try await pair.sender.sendResource(data: payload(3_000)) }
        await pair.sender.close()
        try await wait(5) { await ended.hashes.count == 3 }
        let count = await ended.hashes.count, never = await ended.neverOffered, silent = await ended.unanswered
        XCTAssertEqual(count, 3)
        XCTAssertEqual(never, 2)
        XCTAssertEqual(silent, 0)
    }
}
