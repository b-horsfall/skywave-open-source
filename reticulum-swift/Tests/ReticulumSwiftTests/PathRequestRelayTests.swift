// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  PathRequestRelayTests.swift
//  ReticulumSwiftTests
//
//  What a relay says when it is asked for a path: it passes the question on
//  with the asker's stamp, and answers from memory in a form that checks out.
//

import XCTest
@testable import ReticulumSwift

final class PathRequestRelayTests: XCTestCase {

    /// A connection of a chosen mode that keeps what is sent through it.
    private actor Link: NetworkInterface {
        let id: String
        let config: InterfaceConfig
        nonisolated var state: InterfaceState { .connected }
        private(set) var sent: [Data] = []

        init(_ id: String, mode: InterfaceMode) {
            self.id = id
            config = InterfaceConfig(id: id, name: id, type: .tcp, enabled: true,
                                     mode: mode, host: "127.0.0.1", port: 0)
        }

        func connect() async throws {}
        func disconnect() async {}
        func send(_ data: Data) async throws { sent.append(data) }
        func setDelegate(_ delegate: InterfaceDelegate) async {}
    }

    private let wanted = Data(repeating: 0xAA, count: 16)
    private let asker = Data(repeating: 0xBB, count: 16)
    private let relay = Data(repeating: 0xCC, count: 16)
    private let tag = Data(repeating: 0xDD, count: 16)
    private let stamp = Data([0xC1, 0x00]) + Data(repeating: 0xEE, count: 14)
    private let requestHash = Destination.plainHash(appName: "rnstransport", aspects: ["path", "request"])

    private func relayNode(asking mode: InterfaceMode, paths: PathTable = PathTable())
        async throws -> (ReticulumTransport, Link, Link) {
        let transport = ReticulumTransport(pathTable: paths)
        let near = Link("near", mode: mode), far = Link("far", mode: .full)
        try await transport.addInterface(near)
        try await transport.addInterface(far)
        await transport.setTransportEnabled(true, identity: Identity())
        await transport.setTransportIdentityHashForTest(relay)
        await transport.registerPathRequestHandler()
        return (transport, near, far)
    }

    private func ask(_ transport: ReticulumTransport, _ data: Data) async {
        let header = PacketHeader(headerType: .header1, hasContext: false, hasIFAC: false,
                                  transportType: .broadcast, destinationType: .plain,
                                  packetType: .data, hopCount: 0)
        await transport.receive(packet: Packet(header: header, destination: requestHash,
                                               transportAddress: nil, context: PacketContext.NONE,
                                               data: data), from: "near")
    }

    /// The questions sent on through a connection, waiting up to `seconds`.
    private func questions(on link: Link, within seconds: Double) async throws -> [Data] {
        let deadline = Date().addingTimeInterval(seconds)
        while true {
            let found = await link.sent.compactMap { try? Packet(from: $0) }
                .filter { $0.destination == requestHash }.map(\.data)
            if !found.isEmpty || Date() > deadline { return found }
            try await Task.sleep(nanoseconds: 20_000_000)
        }
    }

    func testAStampedQuestionIsPassedOnWithItsStamp() async throws {
        let (transport, _, far) = try await relayNode(asking: .gateway)
        await ask(transport, wanted + asker + tag + stamp)
        let sent = try await questions(on: far, within: 10)
        XCTAssertEqual(sent, [wanted + relay + tag + stamp],
                       "the relay puts its own address in and leaves the tag and stamp alone")
    }

    func testAnUnstampedQuestionIsPassedOnAsItCame() async throws {
        let (transport, _, far) = try await relayNode(asking: .gateway)
        await ask(transport, wanted + asker + tag)
        let sent = try await questions(on: far, within: 10)
        XCTAssertEqual(sent, [wanted + relay + tag])
    }

    func testAQuestionFromAFullConnectionIsNotPassedOn() async throws {
        let (transport, _, far) = try await relayNode(asking: .full)
        await ask(transport, wanted + asker + tag + stamp)
        let sent = try await questions(on: far, within: 0.5)
        XCTAssertEqual(sent, [])
    }

    /// The flag says whether a ratchet key is in the announcement. Said wrongly,
    /// the asker reads the fields in the wrong places and drops the answer.
    func testAnAnswerFromMemorySaysWhetherARatchetIsInside() async throws {
        for ratchet in [Data(repeating: 0x11, count: 32), nil] {
            let destination = Destination(identity: Identity(), appName: "lxmf", aspects: ["delivery"])
            let announce = try Announce(destination: destination, ratchet: ratchet).buildPacket()
            let paths = PathTable()
            await paths.record(entry: PathEntry(
                destinationHash: destination.hash, publicKeys: Data(), interfaceId: "far",
                hopCount: 1, randomBlob: Data(repeating: 0x22, count: 10), ratchet: ratchet,
                nextHop: Data(repeating: 0x33, count: 16), announceData: announce.data))
            let (transport, near, _) = try await relayNode(asking: .gateway, paths: paths)
            await transport.startRetransmissionLoop()
            await ask(transport, destination.hash + asker + tag + stamp)

            let deadline = Date().addingTimeInterval(20)
            var answer: Packet?
            while answer == nil, Date() < deadline {
                try await Task.sleep(nanoseconds: 50_000_000)
                answer = await near.sent.compactMap { try? Packet(from: $0) }
                    .first { $0.destination == destination.hash }
            }
            let held = try XCTUnwrap(answer, "no answer was sent")
            XCTAssertEqual(held.header.hasContext, ratchet != nil)
            XCTAssertEqual(held.data, announce.data)
        }
    }
}
