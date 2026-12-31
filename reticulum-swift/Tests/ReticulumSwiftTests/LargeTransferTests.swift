// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  LargeTransferTests.swift
//  ReticulumSwiftTests
//
//  What receiving a large transfer relies on: finding each part's place in the
//  hashmap, the cipher, and parsing data that is a slice of something larger.
//

import XCTest
import CryptoKit
@testable import ReticulumSwift

final class LargeTransferTests: XCTestCase {

    /// The same bytes as a slice whose indices don't start at zero.
    private func slice(_ data: Data) -> Data {
        let sliced = (Data(repeating: 0xEE, count: 7) + data + Data(repeating: 0xEE, count: 5))
            .dropFirst(7).dropLast(5)
        XCTAssertEqual(sliced.startIndex, 7)
        return sliced
    }

    // MARK: - Parts

    private let randomHash = Data([1, 2, 3, 4])

    private func inbound(_ parts: [Data], hash: Data) -> Resource {
        Resource(advertisement: ResourceAdvertisement(
            transferSize: parts.reduce(0) { $0 + $1.count }, dataSize: parts.reduce(0) { $0 + $1.count } - 4,
            numParts: parts.count, hash: hash, randomHash: randomHash, originalHash: hash,
            segmentIndex: 1, totalSegments: 1, requestId: nil,
            flags: ResourceFlags(encrypted: false, compressed: false, split: false),
            hashmapChunk: parts.reduce(into: Data()) { $0 += ResourceHashmap.partHash($1, randomHash: randomHash) }),
            link: Link(destination: Destination(identity: Identity(), appName: "test", aspects: ["parts"]),
                       identity: Identity()))
    }

    private func accepted(_ resource: Resource) async throws -> Resource {
        await resource.setSendCallback { _ in }
        try await resource.accept()
        return resource
    }

    func testPartsArrivingOutOfOrderAndTwiceAssemble() async throws {
        let payload = Data((0..<4000).map { UInt8(truncatingIfNeeded: $0 &* 31 ^ ($0 >> 8)) })
        let stream = randomHash + payload
        let parts = stride(from: 0, to: stream.count, by: 100).map { Data(stream[$0..<min($0 + 100, stream.count)]) }
        let resource = try await accepted(inbound(parts, hash: Hashing.fullHash(payload + randomHash)))

        let order = Array(parts.indices.reversed())
        for (step, index) in order.enumerated() {
            let complete = try await resource.handlePartPacket(parts[index])
            XCTAssertEqual(complete, step == order.count - 1)
            guard !complete else { break }
            let repeated = try await resource.handlePartPacket(parts[index])
            XCTAssertFalse(repeated)
            let received = await resource.receivedCount
            XCTAssertEqual(received, step + 1, "a repeat is not counted")
        }
        let assembled = try await resource.assemble()
        XCTAssertEqual(assembled, payload)
    }

    /// Two parts whose 4-byte hashes are equal, which chance allows. The second
    /// used to be taken for a repeat of the first, so it never counted and the
    /// transfer never finished. Equal bytes stand in for a collision.
    func testAPartWithAnEarlierPartsHashIsNotTakenForARepeat() async throws {
        let twin = Data(repeating: 9, count: 100)
        let parts = [randomHash + Data(repeating: 1, count: 96), twin, Data(repeating: 2, count: 100), twin]
        let payload = Data(parts.reduce(Data(), +).dropFirst(4))
        let resource = try await accepted(inbound(parts, hash: Hashing.fullHash(payload + randomHash)))

        var complete = false
        for part in parts { complete = try await resource.handlePartPacket(part) }
        XCTAssertTrue(complete)
        let assembled = try await resource.assemble()
        XCTAssertEqual(assembled, payload)
    }

    func testAPartThatIsNotInTheHashmapIsRefused() async throws {
        let resource = try await accepted(inbound([Data(repeating: 1, count: 50)], hash: Data(count: 32)))
        do {
            _ = try await resource.handlePartPacket(Data(repeating: 2, count: 50))
            XCTFail("accepted")
        } catch {}
        let received = await resource.receivedCount
        XCTAssertEqual(received, 0)
    }

    func testFindPartIndexStaysInRangeAndReadsASlice() {
        let map = slice(Data([0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 1, 9, 9]))
        let one = slice(Data([0, 0, 0, 1]))
        XCTAssertEqual(ResourceHashmap.findPartIndex(for: one, in: map), 0)
        XCTAssertEqual(ResourceHashmap.findPartIndex(for: one, in: map, within: 1..<99), 2)
        XCTAssertNil(ResourceHashmap.findPartIndex(for: one, in: map, within: 50..<99))
        XCTAssertNil(ResourceHashmap.findPartIndex(for: one, in: map, within: 0..<3) { $0 == 1 })
        XCTAssertNil(ResourceHashmap.findPartIndex(for: Data([9, 9]), in: map))
        XCTAssertNil(ResourceHashmap.findPartIndex(for: one, in: Data()))
        XCTAssertEqual(ResourceHashmap.getPartHash(from: map, at: 1), Data([0, 0, 0, 2]))
        XCTAssertEqual(ResourceHashmap.getHashmapSegment(hashmap: map, segment: 1, maxLength: 2), Data([0, 0, 0, 1]))
    }

    // MARK: - Whole transfer

    /// Two segments of over two thousand parts each at the smallest MTU, so the
    /// hashmap comes in pieces and the window does its work.
    func testASplitTransferArrivesOverASmallMTU() async throws {
        let pair = try await TransferPair()
        defer { pair.stop() }

        // Random, so that it doesn't compress.
        let payload = Data((0..<(ResourceConstants.MAX_EFFICIENT_SIZE + 900_000)).map { _ in UInt8.random(in: 0...255) })
        let received = try await pair.send(payload)
        XCTAssertEqual(received, payload)
    }

    // MARK: - Cipher

    /// From Python RNS 1.6.2's `Token`: key 0...63, IV 100...115.
    private let vectors: [(plain: String, token: String)] = [
        ("", "6465666768696a6b6c6d6e6f7071727320b625e304dc65e1392896d370e40d435465bf09040665ac8669bbf62543409e3b0eec573920477827d946c27c33de0f"),
        ("48656c6c6f2c205265746963756c756d21", "6465666768696a6b6c6d6e6f70717273d0a9868dfe9afccfea8fa41bcf33660e2f68fe82bdbc1bbc7e339dd4da535d0ea2e4e628a1dafd518606eddc7aa43113468ff226ba6077780e3752466e5f9d6d"),
        ("000102030405060708090a0b0c0d0e0f", "6465666768696a6b6c6d6e6f70717273900d27c0344c5264df42fddb15088eb9052ed9f8b3b87875e04697c4ab232ddc2fd5415ec6254bf77289bd1965bc2f3088733b51a2d0104c1911b57977c463d6"),
        ("000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e", "6465666768696a6b6c6d6e6f70717273900d27c0344c5264df42fddb15088eb9e16f29ada0be00b4ee70656370eed2df36d332f6d2630cd344dc6d8562f17718c91f019c9f0b29d41c0016eab60f81ca"),
    ]

    private func bytes(_ hex: String) -> Data {
        var data = Data(), rest = hex[...]
        while !rest.isEmpty { data.append(UInt8(rest.prefix(2), radix: 16)!); rest = rest.dropFirst(2) }
        return data
    }

    func testTokenMatchesPython() throws {
        let token = try Token(derivedKey: Data(0..<64))
        for vector in vectors {
            let plain = bytes(vector.plain), expected = bytes(vector.token)
            XCTAssertEqual(try token.encrypt(plain, iv: Data(100..<116)), expected)
            XCTAssertEqual(try token.encrypt(slice(plain), iv: slice(Data(100..<116))), expected)
            XCTAssertEqual(try token.decrypt(expected), plain)
            XCTAssertEqual(try token.decrypt(slice(expected)), plain)
        }
    }

    func testTokenRoundTripsAWholeSegment() throws {
        let token = try Token(derivedKey: Data(0..<64))
        let plain = Data((0..<ResourceConstants.MAX_EFFICIENT_SIZE).map { UInt8(truncatingIfNeeded: $0 &* 7) })
        XCTAssertEqual(try token.decrypt(token.encrypt(plain)), plain)
    }

    /// Signed correctly and still not a token: the padding, or a part block.
    func testABadlyPaddedTokenIsRefused() throws {
        let token = try Token(derivedKey: Data(0..<64))
        func signed(_ body: Data) -> Data {
            body + Data(HMAC<SHA256>.authenticationCode(for: body, using: SymmetricKey(data: Data(0..<32))))
        }
        // Flipping a bit of the IV flips it in the first block, which for an
        // empty message is sixteen bytes of 16.
        var iv = Data(100..<116)
        iv[15] ^= 0x20
        let block = bytes(vectors[0].token)[16..<32]
        XCTAssertThrowsError(try token.decrypt(signed(iv + block))) {
            XCTAssertEqual($0 as? TokenError, .decryptionFailed)
        }
        XCTAssertThrowsError(try token.decrypt(signed(iv + block + Data([0])))) {
            XCTAssertEqual($0 as? TokenError, .decryptionFailed)
        }
    }

    // MARK: - Slices

    func testALinkRequestParsesFromASlice() throws {
        let keys = Curve25519.KeyAgreement.PrivateKey().publicKey.rawRepresentation
            + Curve25519.Signing.PrivateKey().publicKey.rawRepresentation
        let data = keys + IncomingLinkRequest.encodeSignaling(mtu: 8192, mode: 1)
        let packet = Packet(
            header: PacketHeader(headerType: .header1, hasContext: false, transportType: .broadcast,
                                 destinationType: .single, packetType: .linkRequest, hopCount: 0),
            destination: Data(count: 16), context: 0, data: data)
        let request = try IncomingLinkRequest(data: slice(data), packet: packet)
        XCTAssertEqual(request.peerEncryptionPublicKeyBytes + request.peerSigningPublicKeyBytes, keys)
        XCTAssertEqual(request.mtu, 8192)
        XCTAssertEqual(IncomingLinkRequest.decodeSignaling(slice(Data(data.suffix(3)))).mtu, 8192)
    }

    func testALinkProofParsesFromASlice() throws {
        let key = Curve25519.KeyAgreement.PrivateKey().publicKey.rawRepresentation
        let data = Data(repeating: 5, count: 64) + key + Data([1, 2, 3])
        let proof = try LinkProof(from: slice(data))
        XCTAssertEqual(proof.data, data)
    }

    func testCompressionIsRecognizedInASlice() {
        XCTAssertTrue(ResourceCompression.isBZ2Compressed(slice(Data([0x42, 0x5A, 0x68, 0x39]))))
        XCTAssertFalse(ResourceCompression.isBZ2Compressed(slice(Data([0x42, 0x5A]))))
    }
}
