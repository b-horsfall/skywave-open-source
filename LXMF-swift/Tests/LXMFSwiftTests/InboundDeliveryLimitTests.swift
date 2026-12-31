// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  InboundDeliveryLimitTests.swift
//  LXMFSwiftTests
//
//  A link to a delivery destination is held to the router's size limit.
//

import XCTest
import CryptoKit
@testable import LXMFSwift
@testable import ReticulumSwift

private extension LXMRouter {
    func use(_ budget: InboundTransferBudget) { inboundTransferBudget = budget }
}

private actor LinkSink: NetworkInterface {
    nonisolated let id = "sink"
    nonisolated let config = InterfaceConfig(id: "sink", name: "sink", type: .tcp, enabled: true, mode: .full,
                                             host: "", port: 0)
    nonisolated var state: InterfaceState { .connected }
    func connect() async throws {}
    func disconnect() async {}
    func send(_ data: Data) async throws {}
    func setDelegate(_ delegate: InterfaceDelegate) async {}
}

final class InboundDeliveryLimitTests: XCTestCase {

    func testADeliveryLinkRefusesAMessagePastTheLimit() async throws {
        let path = FileManager.default.temporaryDirectory.appendingPathComponent("limit-\(UUID().uuidString).db").path
        addTeardownBlock { try? FileManager.default.removeItem(atPath: path) }
        let identity = Identity()
        let router = try await LXMRouter(identity: identity, databasePath: path)
        let budget = InboundTransferBudget(maxTransferBytes: 1_000_000, maxTotalBytes: 2_000_000)
        await router.use(budget)
        let transport = ReticulumTransport()
        try await transport.addInterface(LinkSink())
        await router.setTransport(transport)
        let destination = Destination(identity: identity, appName: "lxmf", aspects: ["delivery"])
        try await router.registerDeliveryDestination(destination)

        var request = Data()
        request.append(Curve25519.KeyAgreement.PrivateKey().publicKey.rawRepresentation)
        request.append(Curve25519.Signing.PrivateKey().publicKey.rawRepresentation)
        request.append(IncomingLinkRequest.encodeSignaling(mtu: 262_144, mode: LinkConstants.MODE_DEFAULT))
        let header = PacketHeader(headerType: .header1, hasContext: false, transportType: .broadcast,
                                  destinationType: .single, packetType: .linkRequest, hopCount: 0)
        let packet = Packet(header: header, destination: destination.hash, context: 0x00, data: request)
        await transport.receive(packet: packet, from: "sink")
        let linkId = try IncomingLinkRequest(data: request, packet: packet).linkId
        let found = await transport.getLink(linkId: linkId)
        let link = try XCTUnwrap(found)

        for (size, held) in [(1_000_001, 0), (1_000_000, 1_000_000)] {
            let hash = Data(repeating: UInt8(size % 251), count: 32)
            await link.handleResourcePacket(
                context: ResourcePacketContext.resourceAdvertisement,
                data: try ResourceAdvertisement(
                    transferSize: size + 64, dataSize: size, numParts: 4, hash: hash,
                    randomHash: Data([1, 2, 3, 4]), originalHash: hash, segmentIndex: 1, totalSegments: 1,
                    requestId: nil, flags: ResourceFlags(encrypted: true, compressed: false, split: false),
                    hashmapChunk: Data(repeating: 0, count: 16)).pack())
            XCTAssertEqual(budget.totalHeld, held, "\(size) bytes")
        }
    }

    /// Every message the Hail Network mailbox takes (25 MB) has to fit too.
    func testTheLimitClearsWhatHailSends() {
        XCTAssertGreaterThan(LXMRouter.maxDeliveryBytes, 25_000_000)
        let shared = LXMRouter.sharedInboundTransferBudget
        XCTAssertEqual(shared.maxTransferBytes, LXMRouter.maxDeliveryBytes)
        XCTAssertGreaterThanOrEqual(shared.maxTotalBytes, 2 * shared.maxTransferBytes)
    }
}
