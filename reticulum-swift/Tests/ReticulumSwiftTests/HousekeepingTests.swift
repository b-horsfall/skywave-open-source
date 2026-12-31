//
//  HousekeepingTests.swift
//  ReticulumSwiftTests
//
//  What a phone that doesn't relay clears out as it runs, and what it keeps.
//

import XCTest
@testable import ReticulumSwift

final class HousekeepingTests: XCTestCase {

    func testFinishedLinksAreLetGo() async throws {
        let pair = try await LinkPair()
        let up = try await pair.openAndFinish()
        await up.caller.close(reason: .initiatorClosed)
        let abandoned = try await pair.caller.initiateLink(to: pair.destination, identity: pair.callerIdentity)
        await abandoned.close(reason: .timeout)

        await pair.caller.runHousekeeping(cleaningPaths: false)
        let pending = await pair.caller.pendingLinkCount
        let active = await pair.caller.activeLinkCount
        XCTAssertEqual([pending, active], [0, 0])

        // The other end never heard the close, so its link is still good.
        await pair.answerer.runHousekeeping(cleaningPaths: false)
        let kept = await pair.answerer.activeLinkCount
        XCTAssertEqual(kept, 1)
    }

    /// Nothing has to ask for it: having an interface is enough.
    func testItRunsOnAPhoneThatDoesNotRelay() async throws {
        let transport = ReticulumTransport()
        await transport.setHousekeepingIntervalForTesting(0.02)
        let hub = HeldInterface(id: "hub")
        try await transport.addInterface(hub)
        let gone = Destination(identity: Identity(), appName: "test", aspects: ["gone"])
        await transport.getPathTable().record(entry: PathEntry(
            destinationHash: gone.hash, publicKeys: gone.identity!.publicKeys, interfaceId: hub.id,
            hopCount: 1, randomBlob: Data(repeating: 7, count: 10)))
        let link = try await transport.initiateLink(to: gone, identity: Identity())
        await link.close(reason: .timeout)
        try await Task.sleep(nanoseconds: 300_000_000)
        let pending = await transport.pendingLinkCount
        XCTAssertEqual(pending, 0)
    }

    /// Someone who gave up on a link says something about the path when they
    /// do it. Clearing the link away later says nothing new.
    func testClearingALinkLeavesThePathAlone() async throws {
        let pair = try await LinkPair()
        let link = try await pair.caller.initiateLink(to: pair.destination, identity: pair.callerIdentity)
        await link.close(reason: .timeout)
        await pair.caller.runHousekeeping(cleaningPaths: true)
        let has = await pair.caller.getPathTable().hasPath(for: pair.destination.hash)
        XCTAssertTrue(has)
    }

    func testPathsAreClearedOnceTheirKeysAreOldToo() async throws {
        let transport = ReticulumTransport()
        let table = await transport.getPathTable()
        func entry(_ byte: UInt8, heardDaysAgo: Double, expires: TimeInterval) -> PathEntry {
            let heard = Date().addingTimeInterval(-heardDaysAgo * 86_400)
            return PathEntry(destinationHash: Data(repeating: byte, count: 16),
                             publicKeys: Data(repeating: byte, count: 64), interfaceId: "not up yet",
                             hopCount: 1, timestamp: heard, expires: Date().addingTimeInterval(expires),
                             randomBlob: Data(repeating: byte, count: 10))
        }
        await table.record(entry: entry(1, heardDaysAgo: 1, expires: 3600))    // live, interface not up
        await table.record(entry: entry(2, heardDaysAgo: 1, expires: -3600))   // expired, keys still useful
        await table.record(entry: entry(3, heardDaysAgo: 8, expires: -3600))   // expired and old

        await transport.runHousekeeping(cleaningPaths: true)

        let live = await table.hasPath(for: Data(repeating: 1, count: 16))
        XCTAssertTrue(live, "A path restored at launch names an interface that comes up later")
        let keys = await table.recall(destinationHash: Data(repeating: 2, count: 16))?.publicKeys
        XCTAssertEqual(keys, Data(repeating: 2, count: 64))
        let old = await table.recall(destinationHash: Data(repeating: 3, count: 16))
        XCTAssertNil(old)
    }

    func testALimitOnIncomingLinksCountsOnlyOpenOnes() async throws {
        let pair = try await LinkPair()
        pair.destination.maxInboundLinks = 1
        let (_, answering) = try await pair.openAndFinish()
        await answering.close(reason: .timeout)

        let second = try await pair.caller.initiateLink(to: pair.destination, identity: pair.callerIdentity)
        await pair.answerer.receive(packet: try await pair.callerSide.next(.linkRequest), from: pair.answererSide.id)
        let accepted = await pair.answerer.getLink(linkId: await second.linkId)
        XCTAssertNotNil(accepted)
    }
}
