//
//  PathRequestAccessCodeTests.swift
//  ReticulumSwiftTests
//
//  On an interface with an access code (IFAC), every packet has to carry it.
//  Path requests, their answers and packets routed by path went out without.
//

import XCTest
@testable import ReticulumSwift

final class PathRequestAccessCodeTests: XCTestCase {

    private func privateInterface(_ id: String, mode: InterfaceMode = .full) -> RecordingIFACInterface {
        RecordingIFACInterface(config: InterfaceConfig(
            id: id, name: id, type: .tcp, enabled: true, mode: mode, host: "127.0.0.1", port: 0,
            ifacSize: 16, ifacKey: Data((0..<64).map { UInt8($0) })))
    }

    /// The packets sent on `interface`, each checked and stripped of its
    /// access code the way a peer on the same private network would.
    private func accepted(on interface: RecordingIFACInterface, by transport: ReticulumTransport,
                          count: Int = 1, file: StaticString = #filePath, line: UInt = #line) async throws -> [Packet] {
        var sent: [Data] = []
        for _ in 0..<100 where sent.count < count {
            sent += await interface.drainSentPackets()
            if sent.count < count { try await Task.sleep(nanoseconds: 20_000_000) }
        }
        XCTAssertEqual(sent.count, count, "packets sent", file: file, line: line)
        var packets: [Packet] = []
        for raw in sent {
            XCTAssertEqual(raw[raw.startIndex] & 0x80, 0x80, "sent without the access code", file: file, line: line)
            let plain = await transport.validateIFAC(raw: raw, interfaceId: interface.id)
            packets.append(try Packet(from: try XCTUnwrap(plain, "a peer would drop this", file: file, line: line)))
        }
        return packets
    }

    private func pathRequest(for destination: Data) -> Packet {
        Packet(header: PacketHeader(headerType: .header1, hasContext: false, hasIFAC: false,
                                    transportType: .broadcast, destinationType: .plain,
                                    packetType: .data, hopCount: 0),
               destination: Destination.plainHash(appName: "rnstransport", aspects: ["path", "request"]),
               transportAddress: nil, context: 0x00,
               data: destination + Data(repeating: 0x33, count: 16) + Data(repeating: 0x44, count: 16))
    }

    func testAPathRequestCarriesTheAccessCode() async throws {
        let iface = privateInterface("private")
        let transport = ReticulumTransport()
        try await transport.addInterface(iface)
        let wanted = Data(repeating: 0xA1, count: 16)

        await transport.requestPath(for: wanted)

        let packets = try await accepted(on: iface, by: transport)
        XCTAssertEqual(packets.first?.data.prefix(16), wanted)
    }

    func testTheAnswerToAPathRequestCarriesTheAccessCode() async throws {
        let iface = privateInterface("private")
        let transport = ReticulumTransport()
        try await transport.addInterface(iface)
        let ours = Destination(identity: Identity(), appName: "test", aspects: ["answer"])
        await transport.registerDestination(ours)
        await transport.registerPathRequestHandler()

        await transport.receive(packet: pathRequest(for: ours.hash), from: iface.id)

        let packets = try await accepted(on: iface, by: transport)
        XCTAssertEqual(packets.first?.header.packetType, .announce)
        XCTAssertEqual(packets.first?.destination, ours.hash)
    }

    /// The interface the request came in on is gone, so the answer goes to
    /// every other one.
    func testAnAnswerSentEverywhereCarriesTheAccessCode() async throws {
        let iface = privateInterface("private")
        let transport = ReticulumTransport()
        try await transport.addInterface(iface)
        let ours = Destination(identity: Identity(), appName: "test", aspects: ["answer"])
        await transport.registerDestination(ours)
        await transport.registerPathRequestHandler()

        await transport.receive(packet: pathRequest(for: ours.hash), from: "gone")

        let packets = try await accepted(on: iface, by: transport)
        XCTAssertEqual(packets.first?.destination, ours.hash)
    }

    func testAForwardedPathRequestCarriesTheAccessCode() async throws {
        let from = privateInterface("from", mode: .gateway)
        let onward = privateInterface("onward")
        let transport = ReticulumTransport()
        try await transport.addInterface(from)
        try await transport.addInterface(onward)
        await transport.setTransportEnabled(true, identity: Identity())
        await transport.registerPathRequestHandler()
        let wanted = Data(repeating: 0xA2, count: 16)

        await transport.receive(packet: pathRequest(for: wanted), from: from.id)

        let packets = try await accepted(on: onward, by: transport)
        XCTAssertEqual(packets.first?.data.prefix(16), wanted)
        await transport.setTransportEnabled(false)
    }

    func testAPacketRoutedByPathCarriesTheAccessCode() async throws {
        let iface = privateInterface("private")
        let table = PathTable()
        let transport = ReticulumTransport(pathTable: table)
        try await transport.addInterface(iface)
        let far = Data(repeating: 0xA3, count: 16)
        let hop = Data(repeating: 0xB3, count: 16)
        await table.record(entry: PathEntry(
            destinationHash: far, publicKeys: Data(repeating: 1, count: 64), interfaceId: iface.id,
            hopCount: 2, randomBlob: Data(repeating: 2, count: 10), nextHop: hop))

        try await transport.send(packet: Packet(
            header: PacketHeader(headerType: .header2, hasContext: false, hasIFAC: false,
                                 transportType: .transport, destinationType: .single,
                                 packetType: .data, hopCount: 0),
            destination: far, transportAddress: hop, context: 0x00, data: Data("routed".utf8)))

        let packets = try await accepted(on: iface, by: transport)
        XCTAssertEqual(packets.first?.data, Data("routed".utf8))
    }

    /// Without an access code configured, nothing changes on the wire.
    func testAnOpenInterfaceIsUnchanged() async throws {
        let iface = MockInterface(id: "open")
        let transport = ReticulumTransport()
        try await transport.addInterface(iface)
        await transport.requestPath(for: Data(repeating: 0xA4, count: 16))
        let sent = await iface.drainSentPackets()
        XCTAssertEqual(sent.count, 1)
        XCTAssertEqual(try XCTUnwrap(sent.first).first.map { $0 & 0x80 }, 0)
    }
}
