// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

import XCTest
@testable import ReticulumSwift

final class TunnelSynthesisTests: XCTestCase {

    /// `RNS.Destination.hash(None, "rnstransport", "tunnel", "synthesize")`.
    func testDestinationMatchesPython() {
        XCTAssertEqual(TunnelSynthesis.destinationHash.hexString, "91bf0910267b59b0e864e0d4c91602ca")
    }

    /// 1.5.5 and earlier drop any other length.
    func testPacketIsTheLengthEveryNodeAccepts() throws {
        let identity = Identity()
        let packet = try TunnelSynthesis.packet(identity: identity, interfaceName: "TCPInterface[a:1]")
        XCTAssertEqual(packet.data.count, 64 + 32 + 16 + 64)
        XCTAssertEqual(packet.data.prefix(64), identity.publicKeys)
        XCTAssertTrue(identity.verify(signature: Data(packet.data.suffix(64)), for: Data(packet.data.dropLast(64))))
    }

    /// The node finds the tunnel by the key and the interface hash, so those
    /// must repeat; the rest must not.
    func testTheTunnelIsTheSameOnEveryConnectionAndTheSignatureIsNot() throws {
        let identity = Identity()
        let first = try TunnelSynthesis.packet(identity: identity, interfaceName: "TCPInterface[a:1]").data
        let second = try TunnelSynthesis.packet(identity: identity, interfaceName: "TCPInterface[a:1]").data
        let other = try TunnelSynthesis.packet(identity: identity, interfaceName: "TCPInterface[b:1]").data
        XCTAssertEqual(first.prefix(96), second.prefix(96))
        XCTAssertNotEqual(first.suffix(64), second.suffix(64))
        XCTAssertNotEqual(first.prefix(96), other.prefix(96))
    }

    func testAnnounceLeavesOutExcludedInterfaces() async throws {
        let transport = ReticulumTransport(pathTable: PathTable())
        let packet = Packet(header: PacketHeader(headerType: .header1, hasContext: false,
                                                 transportType: .broadcast, destinationType: .single,
                                                 packetType: .announce, hopCount: 0),
                            destination: Data(repeating: 0x07, count: 16), context: 0x00,
                            data: Data(repeating: 0xCC, count: 171))
        let radio = Recorder(id: "radio"), server = Recorder(id: "server")
        try await transport.addInterface(radio)
        try await transport.addInterface(server)

        let report = try await transport.sendAnnounce(packet, excluding: ["server"])

        XCTAssertEqual(report.outcomes, ["radio": .sent, "server": .excluded])
        let onRadio = await radio.sent, onServer = await server.sent
        XCTAssertEqual(onRadio.count, 1)
        XCTAssertEqual(onServer.count, 0)
    }

    private actor Recorder: NetworkInterface {
        let id: String
        let config: InterfaceConfig
        nonisolated let state = InterfaceState.connected
        var sent: [Data] = []

        init(id: String) {
            self.id = id
            config = InterfaceConfig(id: id, name: id, type: .tcp, enabled: true,
                                     mode: .full, host: "127.0.0.1", port: 0)
        }

        func connect() async throws {}
        func disconnect() async {}
        func send(_ data: Data) async throws { sent.append(data) }
        func setDelegate(_ delegate: InterfaceDelegate) async {}
    }
}
