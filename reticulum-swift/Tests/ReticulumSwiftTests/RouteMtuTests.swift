// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  RouteMtuTests.swift
//  ReticulumSwiftTests
//
//  A link uses the best connection to a peer, and the packet size of it.
//

import XCTest
@testable import ReticulumSwift

final class RouteMtuTests: XCTestCase {

    private final class Wire: NetworkInterface, @unchecked Sendable {
        let id: String
        let config: InterfaceConfig
        let hwMtu: Int
        var state: InterfaceState { .connected }
        nonisolated(unsafe) private(set) var sent: [Data] = []
        init(_ id: String, hwMtu: Int) {
            self.id = id
            self.hwMtu = hwMtu
            config = InterfaceConfig(id: id, name: id, type: .tcp, enabled: true, mode: .full,
                                     host: "127.0.0.1", port: 0)
        }
        func connect() async throws {}
        func disconnect() async {}
        func send(_ data: Data) async throws { sent.append(data) }
        func setDelegate(_ delegate: InterfaceDelegate) async {}

        /// The packet size asked for by the last link request sent here.
        var askedFor: UInt32? {
            sent.compactMap { try? Packet(from: $0) }.last { $0.header.packetType == .linkRequest }
                .map { IncomingLinkRequest.decodeSignaling(Data($0.data.suffix(3))).0 }
        }
    }

    private let peer = Identity()
    private var destination: Destination {
        Destination(identity: peer, appName: "test", aspects: ["mtu"], type: .single, direction: .out)
    }
    private let slow = Wire("slow", hwMtu: 508)
    private let fast = Wire("fast", hwMtu: 16384)

    private func makeTransport(ranked: Bool = true) async throws -> (ReticulumTransport, PathTable) {
        let table = PathTable()
        if ranked { await table.setInterfacePriority { $0 == "fast" ? 0 : 1 } }
        let transport = ReticulumTransport(pathTable: table)
        try await transport.addInterface(slow)
        try await transport.addInterface(fast)
        return (transport, table)
    }

    private func entry(on wire: String, age: UInt8) -> PathEntry {
        PathEntry(destinationHash: destination.hash, publicKeys: peer.publicKeys, interfaceId: wire, hopCount: 1,
                  randomBlob: Data((0..<5).map { _ in UInt8.random(in: 0...255) }) + Data([0, 0, 0, 0, age]))
    }

    // MARK: Packet size

    /// The route moved between the link being made and its request going out.
    func testARequestAsksForTheSizeOfTheInterfaceItLeavesBy() async throws {
        let (transport, table) = try await makeTransport()
        let link = Link(destination: destination, identity: Identity(), hwMtu: 508)
        let request = try await link.getLinkRequestPacket()
        await table.record(entry: entry(on: "fast", age: 1))
        try await transport.send(packet: request)

        XCTAssertEqual(fast.askedFor, 16384)
        XCTAssertEqual(slow.sent.count, 0)
        let sent = try Packet(from: try XCTUnwrap(fast.sent.last))
        let id = await link.linkId
        XCTAssertEqual(try IncomingLinkRequest(data: sent.data, packet: sent).linkId, id, "Still the same link")
    }

    /// After a relaunch the saved route names an interface that no longer
    /// exists, so the request waits for a new route.
    func testARequestThatWaitedForARouteAsksForThatRoutesSize() async throws {
        let (transport, table) = try await makeTransport()
        await table.record(entry: entry(on: "gone", age: 1))
        _ = try await transport.initiateLink(to: destination, identity: Identity())
        XCTAssertNil(fast.askedFor)

        await transport.receive(packet: try announce(), from: "fast")
        for _ in 0..<50 where fast.askedFor == nil { try await Task.sleep(nanoseconds: 100_000_000) }
        XCTAssertEqual(fast.askedFor, 16384)
    }

    func testARequestIsLoweredForASlowerInterfaceToo() async throws {
        let (transport, table) = try await makeTransport()
        let link = Link(destination: destination, identity: Identity(), hwMtu: 16384)
        let request = try await link.getLinkRequestPacket()
        await table.record(entry: entry(on: "slow", age: 1))
        try await transport.send(packet: request)
        XCTAssertEqual(slow.askedFor, 508)
    }

    // MARK: Which interface

    private func announce() throws -> Packet {
        let keys = peer.publicKeys
        let name = Hashing.destinationNameHash(appName: "test", aspects: ["mtu"])
        let random = Data((0..<10).map { _ in UInt8.random(in: 0...255) })
        let signature = try peer.sign(destination.hash + keys + name + random)
        return Packet(header: PacketHeader(headerType: .header1, hasContext: false, transportType: .broadcast,
                                           destinationType: .single, packetType: .announce, hopCount: 0),
                      destination: destination.hash, context: 0, data: keys + name + random + signature)
    }

    private func routeAfterHearing(on wires: [String], ranked: Bool = true) async throws -> String? {
        let (transport, table) = try await makeTransport(ranked: ranked)
        let packet = try announce()
        for wire in wires { await transport.receive(packet: packet, from: wire) }
        return await table.lookup(destinationHash: destination.hash)?.interfaceId
    }

    /// A peer in reach of both is heard on both, in either order.
    func testTheSameAnnounceOnABetterInterfaceMovesTheRoute() async throws {
        let slowFirst = try await routeAfterHearing(on: ["slow", "fast"])
        let fastFirst = try await routeAfterHearing(on: ["fast", "slow"])
        XCTAssertEqual(slowFirst, "fast")
        XCTAssertEqual(fastFirst, "fast")
    }

    func testWithoutARankingTheFirstCopyWinsAsInPython() async throws {
        let route = try await routeAfterHearing(on: ["slow", "fast"], ranked: false)
        XCTAssertEqual(route, "slow")
    }

    // MARK: An interface that went away

    /// A file part is not broadcast when the link's interface is gone. A small
    /// packet still is.
    func testALargeLinkPacketIsNotBroadcast() async throws {
        let (transport, _) = try await makeTransport()
        do {
            try await transport.sendRawBytes(Data(count: 8000), interfaceId: "gone")
            XCTFail("Should have thrown")
        } catch { XCTAssertEqual(error as? TransportError, .interfaceNotFound(id: "gone")) }
        XCTAssertEqual(slow.sent.count + fast.sent.count, 0)

        try await transport.sendRawBytes(Data(count: 100), interfaceId: "gone")
        XCTAssertEqual(slow.sent.count + fast.sent.count, 2)
    }
}
