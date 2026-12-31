// Copyright (c) 2026 Horsfall Labs LLC All rights reserved.
// Written by Blake Horsfall.

import XCTest
@testable import ReticulumSwift

/// Numbers in resource packets come from the other end of a link, so any
/// value has to be refused or ignored without stopping the app.
final class ResourceNumberRangeTests: XCTestCase {
    private func advertisement(flags: MessagePackValue) -> Data {
        packMsgPack(.map([
            .string("t"): .uint(100), .string("d"): .uint(100), .string("n"): .uint(1),
            .string("h"): .binary(Data(count: 32)), .string("r"): .binary(Data(count: 4)),
            .string("o"): .binary(Data(count: 32)), .string("i"): .uint(1), .string("l"): .uint(1),
            .string("f"): flags, .string("m"): .binary(Data(count: 4)),
        ]))
    }

    func testFlagsOutsideOneByteAreRefused() throws {
        for flags in [MessagePackValue.uint(256), .uint(.max), .int(-1), .int(.min)] {
            XCTAssertThrowsError(try ResourceAdvertisement.unpack(advertisement(flags: flags)))
        }
        XCTAssertEqual(try ResourceAdvertisement.unpack(advertisement(flags: .uint(255))).flags.rawValue, 255)
    }

    func testHashmapUpdateWithImpossibleSegmentIsIgnored() async throws {
        let link = try inboundLink()
        await link._setStateForTesting(.active)
        await link.setResourceStrategy(.acceptAll)
        // A resource the updates match, so they reach the segment arithmetic.
        await link.handleResourcePacket(context: ResourcePacketContext.resourceAdvertisement,
                                        data: advertisement(flags: .uint(1)))
        for segment in [MessagePackValue.uint(.max), .uint(1 << 62), .int(.max), .int(.min), .int(-1), .uint(0)] {
            await link.handleResourcePacket(
                context: ResourcePacketContext.resourceHMU,
                data: Data(count: 32) + packMsgPack(.array([segment, .binary(Data(count: 4))])))
        }
        let state = await link.state
        XCTAssertEqual(state, .active)
    }

    private func inboundLink() throws -> Link {
        let identity = Identity()
        let destination = Destination(identity: identity, appName: "test", aspects: ["range"])
        let request = Identity().publicKeys
            + IncomingLinkRequest.encodeSignaling(mtu: 500, mode: LinkConstants.MODE_DEFAULT)
        let packet = Packet(
            header: PacketHeader(headerType: .header1, hasContext: false, transportType: .broadcast,
                                 destinationType: .single, packetType: .linkRequest, hopCount: 0),
            destination: destination.hash, context: 0x00, data: request)
        return Link(incomingRequest: try IncomingLinkRequest(data: request, packet: packet),
                    destination: destination, identity: identity)
    }
}
