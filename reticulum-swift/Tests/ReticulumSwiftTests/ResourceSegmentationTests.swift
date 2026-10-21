// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  ResourceSegmentationTests.swift
//  ReticulumSwift
//
//  Split-Resource transfer: segment arithmetic, advertisement fields, and
//  segment-aware assembly.
//
//  RNS caps one Resource segment at MAX_EFFICIENT_SIZE (1 MiB - 1) and splits
//  anything larger into several segments, each advertised, transferred and
//  proven in turn, sharing one `original_hash` (Resource.py:285-323/441-448).
//
//  Note on what these tests can and cannot show. They pin the arithmetic, the
//  advertisement fields and the assembly check — everything reachable without a
//  peer. They deliberately do NOT stand in for cross-implementation proof: a
//  Swift-to-Swift transfer passed before any of this was fixed, because both
//  ends made the same wrong assumption (a single oversized segment advertised
//  as l=1, and a receiver that ignored `i`/`l` entirely). The end-to-end claim
//  rests on the reticulum-conformance wire suite run against Python RNS in both
//  directions; these are the fast regression net underneath it.
//

import XCTest
import CryptoKit
@testable import ReticulumSwift

final class ResourceSegmentationTests: XCTestCase {

    private let maxEfficient = ResourceConstants.MAX_EFFICIENT_SIZE  // 1048575

    // MARK: - Helpers

    /// A Link object sufficient to own a Resource. No handshake is performed,
    /// so it has no encryption token — enough for construction and inbound
    /// assembly, not for `prepare()`.
    private func makeLink() throws -> Link {
        let identity = Identity()
        let dest = Destination(
            identity: identity, appName: "test", aspects: ["resource-segmentation"]
        )
        let encKey = Curve25519.KeyAgreement.PrivateKey().publicKey.rawRepresentation
        let sigKey = Curve25519.Signing.PrivateKey().publicKey.rawRepresentation
        let signaling = IncomingLinkRequest.encodeSignaling(
            mtu: 500, mode: LinkConstants.MODE_DEFAULT
        )
        var requestData = Data()
        requestData.append(encKey)
        requestData.append(sigKey)
        requestData.append(signaling)
        let header = PacketHeader(
            headerType: .header1,
            hasContext: false,
            transportType: .broadcast,
            destinationType: .single,
            packetType: .linkRequest,
            hopCount: 0
        )
        let lrPacket = Packet(
            header: header, destination: dest.hash, context: 0x00, data: requestData
        )
        let incoming = try IncomingLinkRequest(data: requestData, packet: lrPacket)
        return Link(incomingRequest: incoming, destination: dest, identity: identity)
    }

    // MARK: - Segment count arithmetic

    /// The boundary is inclusive: `total_size <= MAX_EFFICIENT_SIZE` stays one
    /// segment (Resource.py:285) and only the next byte splits
    /// (Resource.py:299). An off-by-one here is invisible until a transfer of
    /// exactly 1 MiB - 1 splits when the reference peer says it should not.
    func testSegmentCountBoundaryIsInclusive() {
        XCTAssertEqual(Resource.segmentCount(forTotalSize: 0), 1)
        XCTAssertEqual(Resource.segmentCount(forTotalSize: 1), 1)
        XCTAssertEqual(Resource.segmentCount(forTotalSize: maxEfficient - 1), 1)
        XCTAssertEqual(Resource.segmentCount(forTotalSize: maxEfficient), 1)
        XCTAssertEqual(Resource.segmentCount(forTotalSize: maxEfficient + 1), 2)
    }

    func testSegmentCountMatchesPythonFormula() {
        // Python: ((total_size - 1) // MAX_EFFICIENT_SIZE) + 1
        for total in [maxEfficient + 1, maxEfficient * 2, maxEfficient * 2 + 1,
                      maxEfficient * 3, 2 * maxEfficient + 128 * 1024] {
            let expected = ((total - 1) / maxEfficient) + 1
            XCTAssertEqual(
                Resource.segmentCount(forTotalSize: total), expected,
                "segmentCount(\(total))"
            )
        }
    }

    // MARK: - Outbound segment slicing

    /// Each segment must carry its own slice of the payload while advertising
    /// the whole transfer's size. Conflating the two is the send-side half of
    /// the defect: a >1 MiB payload was advertised as one oversized segment.
    func testOutboundSegmentsSlicePayloadAndReportWholeSize() async throws {
        let link = try makeLink()
        let total = maxEfficient + 64 * 1024
        let payload = Data(repeating: 0xAB, count: total)

        let first = Resource(data: payload, link: link, segmentIndex: 1)
        let second = Resource(data: payload, link: link, segmentIndex: 2)

        await XCTAssertEqualAsync(await first.totalSegments, 2)
        await XCTAssertEqualAsync(await second.totalSegments, 2)
        await XCTAssertEqualAsync(await first.segmentIndex, 1)
        await XCTAssertEqualAsync(await second.segmentIndex, 2)

        // Segment 1 is a full segment; segment 2 is the remainder.
        await XCTAssertEqualAsync(await first.segmentSize, maxEfficient)
        await XCTAssertEqualAsync(await second.segmentSize, total - maxEfficient)

        // Both advertise the whole transfer size (`d`).
        await XCTAssertEqualAsync(await first.originalSize, total)
        await XCTAssertEqualAsync(await second.originalSize, total)
    }

    func testSubThresholdPayloadIsASingleWholeSegment() async throws {
        let link = try makeLink()
        let payload = Data(repeating: 0x11, count: 16384)
        let resource = Resource(data: payload, link: link)

        await XCTAssertEqualAsync(await resource.totalSegments, 1)
        await XCTAssertEqualAsync(await resource.segmentIndex, 1)
        await XCTAssertEqualAsync(await resource.segmentSize, payload.count)
        await XCTAssertEqualAsync(await resource.originalSize, payload.count)
    }

    /// Segment slices must tile the payload exactly — no gap, no overlap.
    func testSegmentSlicesCoverPayloadExactly() async throws {
        let link = try makeLink()
        let total = 2 * maxEfficient + 4096
        var payload = Data(count: total)
        for i in stride(from: 0, to: total, by: 7919) { payload[i] = UInt8(i % 251) }

        let segmentCount = Resource.segmentCount(forTotalSize: total)
        XCTAssertEqual(segmentCount, 3)

        var reassembled = Data()
        for index in 1...segmentCount {
            let resource = Resource(data: payload, link: link, segmentIndex: index)
            let size = await resource.segmentSize
            let start = (index - 1) * maxEfficient
            reassembled.append(payload[start ..< start + size])
        }
        XCTAssertEqual(reassembled, payload)
    }

    // MARK: - Advertisement fields

    /// `i`, `l`, `o` and the split flag are what the receiver groups segments
    /// by. They were previously hardcoded to a single unsplit segment.
    func testAdvertisementCarriesSegmentIdentity() throws {
        let resourceHash = Data((0..<32).map { UInt8($0) })
        let originalHash = Data((32..<64).map { UInt8($0) })
        let randomHash = Data([0xDE, 0xAD, 0xBE, 0xEF])
        let hashmap = Data((0..<(90 * 4)).map { UInt8($0 % 256) })  // 90 parts

        let adv = ResourceAdvertisement.create(
            transferSize: 1024,
            dataSize: 3_000_000,
            numParts: 90,
            resourceHash: resourceHash,
            randomHash: randomHash,
            originalHash: originalHash,
            hashmap: hashmap,
            segment: 2,
            totalSegments: 3,
            requestId: nil,
            flags: ResourceFlags(encrypted: true, compressed: false, split: true),
            linkMDU: LinkConstants.LINK_MDU
        )

        XCTAssertEqual(adv.segmentIndex, 2)
        XCTAssertEqual(adv.totalSegments, 3)
        XCTAssertEqual(adv.originalHash, originalHash)
        XCTAssertEqual(adv.hash, resourceHash)
        XCTAssertEqual(adv.dataSize, 3_000_000, "`d` is the whole transfer size")
        XCTAssertTrue(adv.flags.isSplit)
    }

    /// An advertisement always carries hashmap chunk 0 of its own segment,
    /// whatever segment index it is. Deriving the chunk from the segment index
    /// made segment 2 advertise chunk 1, omitting the hashes for its own first
    /// parts.
    func testAdvertisementAlwaysCarriesHashmapChunkZero() throws {
        let maxLength = ResourceHashmap.hashmapMaxLength(linkMDU: LinkConstants.LINK_MDU)
        XCTAssertEqual(maxLength, 74, "matches Python ResourceAdvertisement.HASHMAP_MAX_LEN")

        let numParts = 90
        let hashmap = Data((0..<(numParts * 4)).map { UInt8($0 % 256) })
        let expectedChunk = hashmap.prefix(maxLength * ResourceConstants.MAPHASH_LEN)

        for segment in 1...3 {
            let adv = ResourceAdvertisement.create(
                transferSize: 1024,
                dataSize: 3_000_000,
                numParts: numParts,
                resourceHash: Data(repeating: 0x01, count: 32),
                randomHash: Data([1, 2, 3, 4]),
                originalHash: Data(repeating: 0x02, count: 32),
                hashmap: hashmap,
                segment: segment,
                totalSegments: 3,
                requestId: nil,
                flags: ResourceFlags(encrypted: true, compressed: false, split: true),
                linkMDU: LinkConstants.LINK_MDU
            )
            XCTAssertEqual(
                Data(adv.hashmapChunk), Data(expectedChunk),
                "segment \(segment) must advertise hashmap chunk 0"
            )
        }
    }

    func testSegmentFieldsSurviveAdvertisementRoundTrip() throws {
        let adv = ResourceAdvertisement(
            transferSize: 1_048_575,
            dataSize: 3_000_000,
            numParts: 129,
            hash: Data(repeating: 0xAA, count: 32),
            randomHash: Data([9, 8, 7, 6]),
            originalHash: Data(repeating: 0xBB, count: 32),
            segmentIndex: 3,
            totalSegments: 3,
            requestId: nil,
            flags: ResourceFlags(encrypted: true, compressed: false, split: true),
            hashmapChunk: Data(repeating: 0xCC, count: 296)
        )

        let decoded = try ResourceAdvertisement.unpack(try adv.pack())

        XCTAssertEqual(decoded.segmentIndex, 3)
        XCTAssertEqual(decoded.totalSegments, 3)
        XCTAssertEqual(decoded.originalHash, adv.originalHash)
        XCTAssertEqual(decoded.dataSize, 3_000_000)
        XCTAssertEqual(decoded.transferSize, 1_048_575)
        XCTAssertTrue(decoded.flags.isSplit)
    }

    /// `t` is the *encrypted* segment size: a full first segment of a split
    /// transfer carries MAX_EFFICIENT_SIZE of stream plus the 4-byte random
    /// prefix and token overhead — 1,048,640 B in the reference's own run. A
    /// bound of MAX_EFFICIENT_SIZE on `t` refused every split transfer at its
    /// first segment, from Python and from this port alike. Python bounds it at
    /// MAX_EFFICIENT_SIZE * 3 (Resource.py:1374).
    func testFullSplitSegmentAdvertisementReachesTheAcceptDecision() async throws {
        let link = try makeLink()
        final class Collector: ResourceCallbacks, @unchecked Sendable {
            let lock = NSLock()
            var advertised = 0
            func resourceAdvertised(_ resource: Resource) async -> Bool {
                lock.lock(); advertised += 1; lock.unlock()
                return false
            }
        }
        let collector = Collector()
        await link.setResourceCallbacks(collector)
        await link.setResourceStrategy(.acceptApp)

        let transferSize = 1_048_640
        let partSize = await link.resourcePartSize
        let adv = ResourceAdvertisement(
            transferSize: transferSize,
            dataSize: 1_114_111,
            numParts: (transferSize + partSize - 1) / partSize,
            hash: Data(repeating: 0xAA, count: 32),
            randomHash: Data([9, 8, 7, 6]),
            originalHash: Data(repeating: 0xAA, count: 32),
            segmentIndex: 1,
            totalSegments: 2,
            requestId: nil,
            flags: ResourceFlags(encrypted: true, compressed: false, split: true),
            hashmapChunk: Data(repeating: 0xCC, count: 296)
        )
        await link.handleResourcePacket(
            context: ResourcePacketContext.resourceAdvertisement, data: try adv.pack())
        XCTAssertEqual(collector.advertised, 1, "a genuine full segment was refused before the accept decision")

        // The reference's own ceiling still holds against a crafted `t`.
        let crafted = try ResourceAdvertisement(
            transferSize: ResourceConstants.MAX_EFFICIENT_SIZE * 3 + 1, dataSize: adv.dataSize,
            numParts: adv.numParts, hash: adv.hash, randomHash: adv.randomHash,
            originalHash: adv.originalHash, segmentIndex: 1, totalSegments: 2, requestId: nil,
            flags: adv.flags, hashmapChunk: adv.hashmapChunk
        ).pack()
        XCTAssertThrowsError(try ResourceAdvertisement.unpack(crafted))
    }

    /// The inbound Resource used to parse `i`/`l`/`o` and throw them away, so
    /// nothing downstream could tell one segment from a whole transfer.
    func testInboundResourceRetainsSegmentIdentity() async throws {
        let link = try makeLink()
        let originalHash = Data(repeating: 0x5A, count: 32)
        let adv = ResourceAdvertisement(
            transferSize: 512,
            dataSize: 3_000_000,
            numParts: 2,
            hash: Data(repeating: 0xAA, count: 32),
            randomHash: Data([1, 1, 2, 3]),
            originalHash: originalHash,
            segmentIndex: 2,
            totalSegments: 3,
            requestId: nil,
            flags: ResourceFlags(encrypted: true, compressed: false, split: true),
            hashmapChunk: Data(repeating: 0x00, count: 8)
        )

        let resource = Resource(advertisement: adv, link: link)
        await XCTAssertEqualAsync(await resource.segmentIndex, 2)
        await XCTAssertEqualAsync(await resource.totalSegments, 3)
        await XCTAssertEqualAsync(await resource.originalHash, originalHash)
    }

    // MARK: - Metadata

    private func inbound(flags: ResourceFlags, segmentIndex: Int = 1) throws -> Resource {
        Resource(advertisement: ResourceAdvertisement(
            transferSize: 512, dataSize: 512, numParts: 1,
            hash: Data(repeating: 0xAA, count: 32), randomHash: Data([1, 1, 2, 3]),
            originalHash: Data(repeating: 0x5A, count: 32),
            segmentIndex: segmentIndex, totalSegments: 2, requestId: nil,
            flags: flags, hashmapChunk: Data(repeating: 0x00, count: 4)
        ), link: try makeLink())
    }

    /// A file response: three bytes of big-endian length, that many bytes of
    /// msgpack, then the file (Resource.py:709-717). The bytes here are what
    /// Python packs for `{"name": b"a.webp"}`.
    func testMetadataIsSplitOffTheFirstSegment() async throws {
        let packed = Data([0x81, 0xA4, 0x6E, 0x61, 0x6D, 0x65, 0xC4, 0x06]) + Data("a.webp".utf8)
        let file = Data("RIFF....WEBP".utf8)
        let resource = try inbound(flags: [.encrypted, .hasMetadata])
        await resource.setReassembledData(Data([0x00, 0x00, UInt8(packed.count)]) + packed + file)

        let payload = try await resource.takeMetadata()
        XCTAssertEqual(payload, file)
        await XCTAssertEqualAsync(await resource.metadata, packed)
        await XCTAssertEqualAsync(await resource.assembledData, file)
    }

    /// Later segments of the same transfer carry the flag and no metadata
    /// (Resource.py:272, :709), and a resource without the flag is untouched.
    func testOnlyTheFirstFlaggedSegmentIsStripped() async throws {
        let bytes = Data([0x00, 0x00, 0x01, 0xC0, 0x41, 0x42])

        let second = try inbound(flags: [.encrypted, .hasMetadata], segmentIndex: 2)
        await second.setReassembledData(bytes)
        let secondPayload = try await second.takeMetadata()
        XCTAssertEqual(secondPayload, bytes)

        let plain = try inbound(flags: [.encrypted])
        await plain.setReassembledData(bytes)
        let plainPayload = try await plain.takeMetadata()
        XCTAssertEqual(plainPayload, bytes)
        await XCTAssertEqualAsync(await plain.metadata, nil)
    }

    /// A length that runs past the segment is an error, not a crash.
    func testAMetadataLengthPastTheSegmentIsRefused() async throws {
        let resource = try inbound(flags: [.encrypted, .hasMetadata])
        await resource.setReassembledData(Data([0xFF, 0xFF, 0xFF, 0x01]))
        do {
            _ = try await resource.takeMetadata()
            XCTFail("a 16 MB metadata length in a 4-byte segment must throw")
        } catch {}
    }

    // MARK: - Assembly

    /// The receive-side defect, directly.
    ///
    /// A segment of a split transfer assembles to its own length, while the
    /// advertisement's `d` is the whole transfer. `assemble()` compared the two
    /// and threw, `Link.handleResourceData` swallowed the error into a log, and
    /// the receiver went silent holding every part — the sender then waited for
    /// a proof that was never sent. Assembly must validate the segment against
    /// the advertised hash instead (Resource.py:698).
    func testAssembleValidatesSegmentHashNotWholeTransferSize() async throws {
        let link = try makeLink()

        let segmentPlaintext = Data((0..<600).map { UInt8($0 % 256) })
        let randomPrefix = Data([0x01, 0x02, 0x03, 0x04])
        let randomHash = Data([0xA1, 0xB2, 0xC3, 0xD4])

        // What the sender puts on the wire for this segment: 4-byte random
        // prefix + payload. No decrypt callback is set, so assembly treats the
        // parts as already-plaintext.
        var stream = Data()
        stream.append(randomPrefix)
        stream.append(segmentPlaintext)

        let partSize = 256
        let numParts = (stream.count + partSize - 1) / partSize
        let hashmap = ResourceHashmap.generateHashmap(
            data: stream, partSize: partSize, randomHash: randomHash
        )

        // Python: self.hash = full_hash(segment_plaintext + random_hash)
        var hashInput = segmentPlaintext
        hashInput.append(randomHash)
        let segmentHash = Hashing.fullHash(hashInput)

        let adv = ResourceAdvertisement(
            transferSize: stream.count,
            dataSize: 5_000_000,          // `d`: whole transfer, far larger
            numParts: numParts,
            hash: segmentHash,
            randomHash: randomHash,
            originalHash: Data(repeating: 0x77, count: 32),
            segmentIndex: 1,
            totalSegments: 5,
            requestId: nil,
            flags: ResourceFlags(encrypted: true, compressed: false, split: true),
            hashmapChunk: hashmap
        )

        let resource = Resource(advertisement: adv, link: link)
        await resource.setSendCallback { _ in }   // requests are discarded
        try await resource.accept()

        for index in 0..<numParts {
            let start = index * partSize
            let end = min(start + partSize, stream.count)
            _ = try await resource.handlePartPacket(stream[start..<end])
        }

        let assembled = try await resource.assemble()
        XCTAssertEqual(
            assembled, segmentPlaintext,
            "a segment must assemble to its own bytes even though `d` is larger"
        )
    }

    /// An inbound, unsplit resource whose advertisement claims `advertised`
    /// bytes and whose parts carry `plaintext`, correctly hashed.
    private func inboundSegment(carrying plaintext: Data, advertised: Int,
                                compressed: Bool, totalSegments: Int = 1) async throws -> Resource {
        let randomHash = Data([0xA1, 0xB2, 0xC3, 0xD4])
        var stream = Data([0x01, 0x02, 0x03, 0x04])
        stream.append(compressed ? try ResourceCompression.bz2Compress(plaintext) : plaintext)

        let partSize = 256
        let numParts = (stream.count + partSize - 1) / partSize
        var hashInput = plaintext
        hashInput.append(randomHash)

        let adv = ResourceAdvertisement(
            transferSize: stream.count,
            dataSize: advertised,
            numParts: numParts,
            hash: Hashing.fullHash(hashInput),
            randomHash: randomHash,
            originalHash: Data(repeating: 0x77, count: 32),
            segmentIndex: 1,
            totalSegments: totalSegments,
            requestId: nil,
            flags: ResourceFlags(encrypted: true, compressed: compressed, split: totalSegments > 1),
            hashmapChunk: ResourceHashmap.generateHashmap(
                data: stream, partSize: partSize, randomHash: randomHash)
        )
        let resource = Resource(advertisement: adv, link: try makeLink())
        await resource.setSendCallback { _ in }
        try await resource.accept()
        for index in 0..<numParts {
            let start = index * partSize
            _ = try await resource.handlePartPacket(stream[start..<min(start + partSize, stream.count)])
        }
        return resource
    }

    /// A segment that turns out larger than its advertisement said is refused.
    ///
    /// The application accepts a transfer on the size it is told. Compression
    /// lets a sender say 100 bytes and deliver megabytes from a few hundred on
    /// the wire, with a hash that matches because the sender chose it too.
    func testASegmentLargerThanAdvertisedIsRefused() async throws {
        for compressed in [true, false] {
            // Few enough parts to fit the advertisement's own hashmap.
            let plaintext = Data(repeating: 0x00, count: compressed ? 200_000 : 600)
            let honest = try await inboundSegment(
                carrying: plaintext, advertised: plaintext.count, compressed: compressed)
            let assembled = try await honest.assemble()
            XCTAssertEqual(assembled, plaintext)

            let liar = try await inboundSegment(carrying: plaintext, advertised: 100, compressed: compressed)
            do {
                _ = try await liar.assemble()
                XCTFail("\(plaintext.count) bytes delivered against an advertisement of 100 must throw")
            } catch {
                // A compressed one is stopped inside the decompressor, at the
                // advertised size, not measured after all of it was produced.
                guard compressed else { continue }
                guard case ResourceError.decompressionFailed = error else {
                    XCTFail("the bomb was decompressed in full before being refused: \(error)")
                    continue
                }
            }
        }
    }

    /// One segment of a split transfer holds at most `MAX_EFFICIENT_SIZE`,
    /// however large the whole transfer is said to be.
    func testASplitSegmentLargerThanASegmentCanBeIsRefused() async throws {
        let whole = 50 * 1024 * 1024
        let full = Data(repeating: 0x00, count: ResourceConstants.MAX_EFFICIENT_SIZE)
        let honest = try await inboundSegment(carrying: full, advertised: whole,
                                              compressed: true, totalSegments: 51)
        let assembled = try await honest.assemble()
        XCTAssertEqual(assembled.count, full.count)

        let bomb = Data(repeating: 0x00, count: ResourceConstants.MAX_EFFICIENT_SIZE + 1)
        let liar = try await inboundSegment(carrying: bomb, advertised: whole,
                                            compressed: true, totalSegments: 51)
        do {
            _ = try await liar.assemble()
            XCTFail("a segment of a split transfer larger than MAX_EFFICIENT_SIZE must throw")
        } catch {}
    }

    // MARK: - Identification

    /// An identification that arrives before the packet that establishes the
    /// link is kept, as Python keeps it (Link.py:931, :963).
    ///
    /// A sender identifies the moment its own side is active, so the two
    /// packets travel together and are handled on separate tasks. Dropping
    /// the one that won left the peer anonymous for the life of the link:
    /// measured against `rncp`, about one file in ten from an allowed sender
    /// was turned down as coming from nobody.
    func testAnIdentificationIsKeptOnALinkThatIsNotYetEstablished() async throws {
        let link = try makeLink()
        let established = await link.state.isEstablished
        XCTAssertFalse(established, "the point is a link still in its handshake")

        let peer = Identity()
        var signed = await link.linkId
        signed.append(peer.publicKeys)
        var proof = peer.publicKeys
        proof.append(try peer.sign(signed))

        try await link.handleIdentifyPacket(proof)
        let remote = await link.getRemoteIdentity()
        XCTAssertEqual(remote?.hash, peer.hash)

        // A closed link takes nothing.
        let closed = try makeLink()
        await closed.close(reason: .timeout)
        do {
            try await closed.handleIdentifyPacket(proof)
            XCTFail("a closed link must refuse an identification")
        } catch {}

        // And a proof signed for another link is still refused.
        let other = try makeLink()
        do {
            try await other.handleIdentifyPacket(proof)
            XCTFail("a proof signed over a different link id must be refused")
        } catch {}
    }

    /// A reject names the resource it turns down.
    ///
    /// Python matches the hash in a reject against what it has advertised
    /// (Link.py:1118) and ignores one that carries none, so a bare reject left
    /// a Python sender waiting out its advertisement retries.
    func testARejectNamesItsResource() async throws {
        let hash = Data(repeating: 0x5A, count: 32)
        let adv = ResourceAdvertisement(
            transferSize: 100, dataSize: 100, numParts: 1, hash: hash,
            randomHash: Data([1, 2, 3, 4]), originalHash: hash,
            segmentIndex: 1, totalSegments: 1, requestId: nil,
            flags: ResourceFlags(encrypted: true, compressed: false, split: false),
            hashmapChunk: Data(repeating: 0, count: 4)
        )
        let resource = Resource(advertisement: adv, link: try makeLink())
        let sent = SentPackets()
        await resource.setSendCallback { await sent.append($0) }
        try await resource.reject()

        var expected = Data([ResourcePacketContext.resourceReject])
        expected.append(hash)
        let packets = await sent.packets
        XCTAssertEqual(packets, [expected])
    }

    /// A link that turns an advertisement down says so on the wire.
    ///
    /// The reject used to be asked of a resource with no send callback, so it
    /// threw, the throw was logged as a parse failure, and nothing was sent.
    func testALinkThatRejectsAnAdvertisementSendsTheReject() async throws {
        let link = try makeLink()
        try await link.deriveResponderKeys()
        await link._setStateForTesting(.active)
        let sent = SentPackets()
        await link.setSendCallback { await sent.append($0) }

        let hash = Data(repeating: 0x5A, count: 32)
        let adv = ResourceAdvertisement(
            transferSize: 100, dataSize: 100, numParts: 1, hash: hash,
            randomHash: Data([1, 2, 3, 4]), originalHash: hash,
            segmentIndex: 1, totalSegments: 1, requestId: nil,
            flags: ResourceFlags(encrypted: true, compressed: false, split: false),
            hashmapChunk: Data(repeating: 0, count: 4)
        )
        // The link's strategy is to accept nothing until it is told otherwise,
        // and a link that accepts nothing says nothing: Python does `pass`
        // there (Link.py:1058). The same for an application strategy with no
        // application behind it (Link.py:1060).
        await link.handleResourcePacket(
            context: ResourcePacketContext.resourceAdvertisement, data: try adv.pack())
        await link.setResourceStrategy(.acceptApp)
        await link.handleResourcePacket(
            context: ResourcePacketContext.resourceAdvertisement, data: try adv.pack())
        let unasked = await sent.packets
        XCTAssertTrue(unasked.isEmpty, "a reject was sent for a resource no application was asked about")

        // An application that is asked and says no is what sends the reject
        // (Link.py:1064-1065).
        final class Refuser: ResourceCallbacks, @unchecked Sendable {
            func resourceAdvertised(_ resource: Resource) async -> Bool { false }
        }
        let refuser = Refuser()
        await link.setResourceCallbacks(refuser)
        await link.handleResourcePacket(
            context: ResourcePacketContext.resourceAdvertisement, data: try adv.pack())

        let packets = await sent.packets
        XCTAssertEqual(packets.count, 1)
        let packet = try Packet(from: try XCTUnwrap(packets.first))
        XCTAssertEqual(packet.context, ResourcePacketContext.resourceReject)
        let named = try await link.decrypt(packet.data)
        XCTAssertEqual(named, hash)
    }

    /// The hash check is a real check, not a formality: corrupt content of the
    /// right length must still be rejected.
    func testAssembleRejectsSegmentThatFailsHashCheck() async throws {
        let link = try makeLink()

        let segmentPlaintext = Data(repeating: 0x42, count: 600)
        let randomHash = Data([0x0F, 0x1E, 0x2D, 0x3C])
        var stream = Data([0x09, 0x09, 0x09, 0x09])
        stream.append(segmentPlaintext)

        let partSize = 256
        let numParts = (stream.count + partSize - 1) / partSize
        let hashmap = ResourceHashmap.generateHashmap(
            data: stream, partSize: partSize, randomHash: randomHash
        )

        let adv = ResourceAdvertisement(
            transferSize: stream.count,
            dataSize: 5_000_000,
            numParts: numParts,
            // A hash that does not correspond to the payload at all.
            hash: Data(repeating: 0xEE, count: 32),
            randomHash: randomHash,
            originalHash: Data(repeating: 0x77, count: 32),
            segmentIndex: 1,
            totalSegments: 5,
            requestId: nil,
            flags: ResourceFlags(encrypted: true, compressed: false, split: true),
            hashmapChunk: hashmap
        )

        let resource = Resource(advertisement: adv, link: link)
        await resource.setSendCallback { _ in }
        try await resource.accept()
        for index in 0..<numParts {
            let start = index * partSize
            let end = min(start + partSize, stream.count)
            _ = try await resource.handlePartPacket(stream[start..<end])
        }

        do {
            _ = try await resource.assemble()
            XCTFail("assemble() must reject a segment whose hash does not match")
        } catch {
            // expected
        }
    }

    // MARK: - Resource part sizing

    /// Resource parts are sized by Python's Resource SDU formula, not the
    /// link's encrypted-packet MDU. The two differ, and when the sender's part
    /// count disagreed with what the receiver derived, the first hashmap update
    /// past the advertisement ran off the end of the receiver's array and the
    /// transfer stalled with no error reported anywhere.
    func testResourcePartSizeMatchesPythonSduFormula() async throws {
        let link = try makeLink()

        // Default MTU 500: Python sdu = 500 - 35 - 1 = 464, while link MDU is 431.
        await XCTAssertEqualAsync(await link.resourcePartSize, 464)
        await XCTAssertNotEqualAsync(await link.resourcePartSize, LinkConstants.LINK_MDU)
    }

    // MARK: - Segments are assembled strictly in order

    /// A sender that completes segment 1 and advertises it again, for ever,
    /// used to append a megabyte per round to a transfer whose size was only
    /// checked on a last segment that never had to arrive.
    func testOnlyTheNextSegmentIsAppended() {
        var assembly = Link.InboundSegmentAssembly(data: Data(), received: 0, totalSegments: 3)
        XCTAssertEqual(assembly.step(forSegment: 1, of: 3), .append)
        XCTAssertEqual(assembly.step(forSegment: 2, of: 3), .outOfOrder, "a gap ends the chain")

        assembly.received = 1
        XCTAssertEqual(assembly.step(forSegment: 1, of: 3), .repeatOfHeld, "a replay adds nothing")
        XCTAssertEqual(assembly.step(forSegment: 2, of: 3), .append)
        XCTAssertEqual(assembly.step(forSegment: 3, of: 3), .outOfOrder)
        XCTAssertEqual(assembly.step(forSegment: 2, of: 9), .outOfOrder, "the count cannot change mid-transfer")
        XCTAssertEqual(assembly.step(forSegment: 0, of: 3), .outOfOrder)
    }
}

// MARK: - Async assertion helpers

private func XCTAssertEqualAsync<T: Equatable>(
    _ actual: @autoclosure () async throws -> T,
    _ expected: T,
    _ message: String = "",
    file: StaticString = #filePath,
    line: UInt = #line
) async rethrows {
    let value = try await actual()
    XCTAssertEqual(value, expected, message, file: file, line: line)
}

private func XCTAssertNotEqualAsync<T: Equatable>(
    _ actual: @autoclosure () async throws -> T,
    _ expected: T,
    _ message: String = "",
    file: StaticString = #filePath,
    line: UInt = #line
) async rethrows {
    let value = try await actual()
    XCTAssertNotEqual(value, expected, message, file: file, line: line)
}

private actor SentPackets {
    private(set) var packets: [Data] = []
    func append(_ packet: Data) { packets.append(packet) }
}
