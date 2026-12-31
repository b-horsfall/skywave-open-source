//
//  RouteAfterFailureTests.swift
//  ReticulumSwiftTests
//
//  After a route fails, the hub's answer to a request for a new one is often
//  the announce it already gave. That answer has to count.
//

import XCTest
@testable import ReticulumSwift

final class RouteAfterFailureTests: XCTestCase {

    private func entry(for destination: Data, blob: Data, hops: UInt8 = 2) -> PathEntry {
        PathEntry(destinationHash: destination, publicKeys: Data(repeating: 1, count: 64),
                  interfaceId: "hub", hopCount: hops, randomBlob: blob)
    }

    func testTheSameAnswerIsTakenAfterTheRouteExpired() async throws {
        let table = PathTable()
        let destination = Data(repeating: 0x11, count: 16)
        let same = entry(for: destination, blob: Data(repeating: 9, count: 10))
        await table.record(entry: same)
        await table.expirePath(destinationHash: destination)
        let gone = await table.hasPath(for: destination)
        XCTAssertFalse(gone)

        let accepted = await table.record(entry: same)
        XCTAssertTrue(accepted)
        let back = await table.hasPath(for: destination)
        XCTAssertTrue(back)
        // A live route still turns down a repeat.
        let again = await table.record(entry: same)
        XCTAssertFalse(again)
    }

    /// An older announce than the failed route's, from another hub.
    func testAnOlderAnswerIsTakenAfterTheRouteExpired() async throws {
        let table = PathTable()
        let destination = Data(repeating: 0x12, count: 16)
        await table.record(entry: entry(for: destination, blob: Data(repeating: 9, count: 10)))
        await table.expirePath(destinationHash: destination)
        let accepted = await table.record(entry: entry(for: destination, blob: Data(repeating: 3, count: 10)))
        XCTAssertTrue(accepted)
    }

    /// The whole way in: the announce handler remembers what it has seen, and
    /// must not refuse the answer before the table is asked.
    func testARepeatedAnnounceIsTakenOnceItsRouteExpired() async throws {
        let table = PathTable()
        let handler = AnnounceHandler(pathTable: table)
        let identity = Identity()
        let destination = Destination(identity: identity, appName: "lxmf", aspects: ["delivery"])
        let packet = try Announce(destination: destination).buildPacket()

        func take() async -> Bool {
            if case .ignored = await handler.process(packet: packet, from: "hub", interfaceMode: .full) { return false }
            return true
        }
        let first = await take(), repeated = await take()
        XCTAssertTrue(first)
        XCTAssertFalse(repeated, "A repeat adds nothing while the route is live")

        await table.expirePath(destinationHash: destination.hash)
        let answer = await take()
        XCTAssertTrue(answer)
        let live = await table.hasPath(for: destination.hash)
        XCTAssertTrue(live)
    }
}
