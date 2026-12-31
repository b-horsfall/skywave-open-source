// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Horsfall Labs LLC

import XCTest
@testable import ReticulumSwift

/// Night to iPad Pro, 22 Dec 2026: with a fresh Nearby link between them, a file
/// went through a third device in 393-byte parts.
final class DirectRouteTests: XCTestCase {
    private final class Link: NetworkInterface, @unchecked Sendable {
        let id: String
        let config: InterfaceConfig
        var state: InterfaceState = .connected
        init(_ id: String, _ type: InterfaceType) {
            self.id = id
            config = InterfaceConfig(id: id, name: id, type: type, enabled: true,
                                     mode: .full, host: "", port: 0)
        }
        func connect() async throws {}
        func disconnect() async {}
        func send(_ data: Data) async throws {}
        func setDelegate(_ delegate: InterfaceDelegate) async {}
    }

    private let peer = Data(repeating: 0xAA, count: 16)

    private func entry(over id: String, hops: UInt8, emitted: UInt8, ratchet: UInt8 = 1) -> PathEntry {
        PathEntry(destinationHash: peer, publicKeys: Data(count: 64), interfaceId: id,
                  hopCount: hops, randomBlob: Data([emitted, 0, 0, 0, 0, 0, 0, 0, 0, emitted]),
                  ratchet: Data(repeating: ratchet, count: 32),
                  nextHop: hops > 1 ? Data(repeating: 0xBB, count: 16) : nil)
    }

    private func route(_ table: PathTable) async throws -> PathEntry {
        let found = await table.lookup(destinationHash: peer)
        return try XCTUnwrap(found)
    }

    func testARelayedCopyDoesNotReplaceADirectLinkThatIsUp() async throws {
        let table = PathTable()
        let transport = ReticulumTransport(pathTable: table)
        try await transport.addInterface(Link("mpc-1-ipad", .multipeerConnectivity))
        await table.record(entry: entry(over: "mpc-1-ipad", hops: 1, emitted: 10))
        let taken = await table.record(entry: entry(over: "mpc-1-day", hops: 2, emitted: 11, ratchet: 2))

        XCTAssertTrue(taken, "it is still news")
        var now = try await route(table)
        XCTAssertEqual(now.interfaceId, "mpc-1-ipad")
        XCTAssertEqual(now.hopCount, 1)
        XCTAssertNil(now.nextHop)
        XCTAssertEqual(now.ratchet, Data(repeating: 2, count: 32), "the newer key is used")

        // The link drops: the next relayed announce is the way there.
        await transport.removeInterface(id: "mpc-1-ipad")
        await table.record(entry: entry(over: "mpc-1-day", hops: 2, emitted: 12))
        now = try await route(table)
        XCTAssertEqual(now.interfaceId, "mpc-1-day")

        // It comes back and announces: direct again, and stays so.
        try await transport.addInterface(Link("mpc-1-ipad", .multipeerConnectivity))
        await table.record(entry: entry(over: "mpc-1-ipad", hops: 1, emitted: 13))
        await table.record(entry: entry(over: "mpc-1-day", hops: 2, emitted: 14))
        now = try await route(table)
        XCTAssertEqual(now.interfaceId, "mpc-1-ipad")
    }

    /// The direct link is dead but still listed: the dial fails, the route is
    /// expired, and the relay answers with the announce it holds.
    func testAfterAFailedDialTheRelaysHeldAnnounceIsUsed() async throws {
        let table = PathTable()
        let transport = ReticulumTransport(pathTable: table)
        try await transport.addInterface(Link("mpc-1-ipad", .multipeerConnectivity))
        await table.record(entry: entry(over: "mpc-1-ipad", hops: 1, emitted: 10))
        await table.record(entry: entry(over: "mpc-1-day", hops: 2, emitted: 11))
        await table.expirePath(destinationHash: peer)
        await table.record(entry: entry(over: "mpc-1-day", hops: 2, emitted: 11))
        let now = try await route(table)
        XCTAssertEqual(now.interfaceId, "mpc-1-day")
    }

    func testADirectAnnounceThatLandsAfterTheRelayedOneIsUsed() async throws {
        let table = PathTable()
        let transport = ReticulumTransport(pathTable: table)
        await table.record(entry: entry(over: "mpc-1-day", hops: 2, emitted: 100))
        let down = await table.record(entry: entry(over: "mpc-1-ipad", hops: 1, emitted: 99))
        XCTAssertFalse(down, "no such link is up")
        try await transport.addInterface(Link("mpc-1-ipad", .multipeerConnectivity))
        let old = await table.record(entry: entry(over: "mpc-1-ipad", hops: 1, emitted: 90))
        XCTAssertFalse(old, "an old recording")
        await table.record(entry: entry(over: "mpc-1-ipad", hops: 1, emitted: 99))
        let now = try await route(table)
        XCTAssertEqual(now.interfaceId, "mpc-1-ipad")
    }

    func testAnUnresponsiveDirectRouteIsReplaced() async throws {
        let table = PathTable()
        let transport = ReticulumTransport(pathTable: table)
        try await transport.addInterface(Link("ble-1-ipad", .ble))
        await table.record(entry: entry(over: "ble-1-ipad", hops: 1, emitted: 10))
        await table.markPathUnresponsive(peer)
        await table.record(entry: entry(over: "tcp", hops: 2, emitted: 11))
        let now = try await route(table)
        XCTAssertEqual(now.interfaceId, "tcp")
    }

    /// A radio or a server that is up doesn't mean the peer still is.
    func testOtherConnectionsFollowTheFreshestAnnounce() async throws {
        let table = PathTable()
        let transport = ReticulumTransport(pathTable: table)
        try await transport.addInterface(Link("tcp", .tcp))
        await table.record(entry: entry(over: "tcp", hops: 1, emitted: 10))
        await table.record(entry: entry(over: "other", hops: 2, emitted: 11))
        let now = try await route(table)
        XCTAssertEqual(now.interfaceId, "other")
    }
}
