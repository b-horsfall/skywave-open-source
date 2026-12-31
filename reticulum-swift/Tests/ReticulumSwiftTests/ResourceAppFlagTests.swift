// Copyright (c) 2026 Skywave. RNS 1.6 Resource `app_flag` (bit 6), Resource.py:186/262/796/1343.

import XCTest
import CryptoKit
@testable import ReticulumSwift

final class ResourceAppFlagTests: XCTestCase {

    private func makeLink() throws -> Link {
        let identity = Identity()
        let dest = Destination(identity: identity, appName: "test", aspects: ["resource-appflag"])
        var requestData = Data()
        requestData.append(Curve25519.KeyAgreement.PrivateKey().publicKey.rawRepresentation)
        requestData.append(Curve25519.Signing.PrivateKey().publicKey.rawRepresentation)
        requestData.append(IncomingLinkRequest.encodeSignaling(mtu: 500, mode: LinkConstants.MODE_DEFAULT))
        let header = PacketHeader(headerType: .header1, hasContext: false, transportType: .broadcast,
                                  destinationType: .single, packetType: .linkRequest, hopCount: 0)
        let packet = Packet(header: header, destination: dest.hash, context: 0x00, data: requestData)
        return Link(incomingRequest: try IncomingLinkRequest(data: requestData, packet: packet),
                    destination: dest, identity: identity)
    }

    /// Python packs `f = a<<6 | x<<5 | p<<4 | u<<3 | s<<2 | c<<1 | e`: an unsplit app-flagged
    /// resource is 0x41, each segment of a split one 0x45. The receiver reads the bit back.
    func testAppFlagIsAdvertisedOnEverySegmentAndReadBack() async throws {
        let link = try makeLink()
        let small = Resource(data: Data(repeating: 7, count: 1000), link: link, appFlag: true)
        try await small.prepare(partSize: 431, linkEncrypt: { $0 }, autoCompress: false)
        let smallAd = try await small.getAdvertisement(segment: 1, linkMDU: 431)
        XCTAssertEqual(smallAd.flags.rawValue, 0x41)

        let data = Data(repeating: 9, count: ResourceConstants.MAX_EFFICIENT_SIZE + 10)
        for index in 1...2 {
            let segment = Resource(data: data, link: link, segmentIndex: index, appFlag: true)
            try await segment.prepare(partSize: 431, linkEncrypt: { $0 }, autoCompress: false)
            let ad = try await segment.getAdvertisement(segment: 1, linkMDU: 431)
            XCTAssertEqual(ad.flags.rawValue, 0x45, "segment \(index)")
            let received = Resource(advertisement: try ResourceAdvertisement.unpack(try ad.pack()), link: link)
            let flag = await received.appFlag
            XCTAssertTrue(flag)
        }

        let plain = Resource(data: Data(repeating: 7, count: 1000), link: link)
        try await plain.prepare(partSize: 431, linkEncrypt: { $0 }, autoCompress: false)
        let plainAd = try await plain.getAdvertisement(segment: 1, linkMDU: 431)
        XCTAssertEqual(plainAd.flags.rawValue, 0x01)
    }
}
