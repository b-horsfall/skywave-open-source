import XCTest
import CryptoKit
@testable import ReticulumSwift

/// RNS 1.6 (Resource.py HASHMAP_IS_EMPTY): a sender whose advertisement would not fit the link
/// MDU sends `m` empty. The receiver must ask for the first segment with 0xFE and no part hashes;
/// a 0xFF carrying a zero `last_map_hash` is what makes a 1.6 sender cancel ("sequencing error").
final class ResourceEmptyHashmapTests: XCTestCase {

    private actor Sent {
        var packets: [Data] = []
        func note(_ d: Data) { packets.append(d) }
        var requests: [Data] { packets.filter { $0.first == ResourcePacketContext.resourceRequest } }
    }

    private func makeLink() throws -> Link {
        let identity = Identity()
        let dest = Destination(identity: identity, appName: "test", aspects: ["empty-hashmap"])
        var data = Curve25519.KeyAgreement.PrivateKey().publicKey.rawRepresentation
        data.append(Curve25519.Signing.PrivateKey().publicKey.rawRepresentation)
        data.append(IncomingLinkRequest.encodeSignaling(mtu: 500, mode: LinkConstants.MODE_DEFAULT))
        let header = PacketHeader(headerType: .header1, hasContext: false, transportType: .broadcast,
                                  destinationType: .single, packetType: .linkRequest, hopCount: 0)
        let lr = Packet(header: header, destination: dest.hash, context: 0x00, data: data)
        return Link(incomingRequest: try IncomingLinkRequest(data: data, packet: lr), destination: dest, identity: identity)
    }

    func testEmptyAdvertisedHashmapIsAskedForWith0xFE() async throws {
        let link = try makeLink()
        let partSize = 256
        let randomHash = Data([0x11, 0x22, 0x33, 0x44])
        let plaintext = Data((0..<2_000).map { UInt8($0 % 251) })
        let stream = randomHash + plaintext
        let numParts = (stream.count + partSize - 1) / partSize
        let hashmap = ResourceHashmap.generateHashmap(data: stream, partSize: partSize, randomHash: randomHash)

        let adv = ResourceAdvertisement(
            transferSize: stream.count, dataSize: stream.count, numParts: numParts,
            hash: Hashing.fullHash(plaintext + randomHash), randomHash: randomHash,
            originalHash: Data(repeating: 0, count: 32), segmentIndex: 1, totalSegments: 1,
            requestId: nil, flags: ResourceFlags(encrypted: true, compressed: false, split: false),
            hashmapChunk: Data())   // the 1.6 "HMU-less" advertisement

        let resource = Resource(advertisement: adv, link: link)
        let sent = Sent()
        await resource.setSendCallback { await sent.note($0) }
        try await resource.accept()

        let firstRequests = await sent.requests
        let first = try XCTUnwrap(firstRequests.first, "accepting must send a request")
        XCTAssertEqual(first[first.startIndex + 1], 0xFE, "empty hashmap is requested with HASHMAP_IS_EMPTY")
        XCTAssertEqual(first.count, 1 + 1 + 32, "context + flag + resource hash, no part hashes, no last_map_hash")

        // The first segment arrives as an ordinary hashmap update; requests then proceed normally.
        await resource.appendHashmapSegment(hashmap, wireSegment: 0)
        let all = await sent.requests
        XCTAssertGreaterThan(all.count, 1, "a real part request must follow the hashmap update")
        XCTAssertEqual(all.last![all.last!.startIndex + 1], 0x00)
    }
}
