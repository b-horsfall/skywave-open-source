// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  ResourceMetadataSendTests.swift
//  ReticulumSwiftTests
//
//  Sending a Resource with metadata — Resource.py:261-338.
//
//  The expectations are written from the file's side, the way Python reads
//  it: the first segment takes `MAX_EFFICIENT_SIZE - metadata_size` bytes of
//  the data and puts the metadata ahead of them, and each later segment takes
//  a full stride from `first_read_size + (i-2) * MAX_EFFICIENT_SIZE`. The
//  implementation slices one run of prefix-then-data instead. The two have
//  to agree byte for byte, and a slip in either shows up here.
//

import XCTest
import CryptoKit
@testable import ReticulumSwift

final class ResourceMetadataSendTests: XCTestCase {

    private let maxEfficient = ResourceConstants.MAX_EFFICIENT_SIZE

    private func makeLink() throws -> Link {
        let identity = Identity()
        let dest = Destination(identity: identity, appName: "test", aspects: ["resource-metadata"])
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

    /// Data that differs at every offset, so a slice taken from the wrong
    /// place cannot equal the right one.
    private func pattern(_ count: Int) -> Data {
        var data = Data(count: count)
        data.withUnsafeMutableBytes { raw in
            let bytes = raw.bindMemory(to: UInt8.self)
            var state: UInt32 = 0x9E3779B9
            for i in 0..<count {
                state = state &* 1664525 &+ 1013904223
                bytes[i] = UInt8(truncatingIfNeeded: state >> 24)
            }
        }
        return data
    }

    /// `{"name": b"big.bin"}`, as a file response names its file.
    private let packedName = packMsgPack(.map([.string("name"): .binary(Data("big.bin".utf8))]))

    /// What Python reads for segment `index` (1-based) — Resource.py:297-321.
    private func pythonSegment(_ index: Int, data: Data, prefix: Data) -> Data {
        let totalSize = data.count + prefix.count
        if totalSize <= maxEfficient { return prefix + data }
        let firstReadSize = maxEfficient - prefix.count
        if index == 1 { return prefix + data.prefix(firstReadSize) }
        let seek = firstReadSize + (index - 2) * maxEfficient
        return Data(data.dropFirst(seek).prefix(maxEfficient))
    }

    // MARK: - The prefix

    /// `struct.pack(">I", metadata_size)[1:] + packed_metadata`. The expected
    /// bytes are what RNS 1.5.4 produced for `{"name": b"big.bin"}`.
    func testThePrefixIsWhatPythonPacks() throws {
        let prefix = try Resource.metadataPrefix(packed: packedName)
        XCTAssertEqual(prefix.map { String(format: "%02x", $0) }.joined(),
                       "00000f81a46e616d65c4076269672e62696e")
    }

    /// The length is three bytes, most significant first. 309 is 0x000135.
    func testThePrefixLengthIsBigEndianAcrossBytes() throws {
        let packed = Data(repeating: 0xC0, count: 309)
        let prefix = try Resource.metadataPrefix(packed: packed)
        XCTAssertEqual(Array(prefix.prefix(3)), [0x00, 0x01, 0x35])
        XCTAssertEqual(prefix.count, 312)
        XCTAssertEqual(prefix.dropFirst(3), packed)
    }

    func testMetadataPastThreeBytesOfLengthIsRefused() {
        XCTAssertNoThrow(try Resource.metadataPrefix(packed: Data(count: Resource.metadataMaxSize)))
        XCTAssertThrowsError(try Resource.metadataPrefix(packed: Data(count: Resource.metadataMaxSize + 1)))
    }

    // MARK: - Segments

    /// One segment: the prefix, then the data. `d` counts both.
    func testASmallTransferIsPrefixThenData() async throws {
        let link = try makeLink()
        let prefix = try Resource.metadataPrefix(packed: packedName)
        let data = pattern(60_000)
        let resource = Resource(data: data, link: link, metadataPrefix: prefix)

        let plaintext = await resource.segmentPlaintext
        XCTAssertEqual(plaintext, prefix + data)
        let total = await resource.originalSize
        XCTAssertEqual(total, data.count + prefix.count)
        let segments = await resource.totalSegments
        XCTAssertEqual(segments, 1)
    }

    /// The boundary counts the metadata. Data that alone fits one segment
    /// splits once its prefix takes it past `MAX_EFFICIENT_SIZE`
    /// (Resource.py:297-299), and the second segment is then exactly the
    /// bytes the first had no room for.
    func testTheSegmentBoundaryCountsTheMetadata() async throws {
        let link = try makeLink()
        let prefix = try Resource.metadataPrefix(packed: packedName)

        for (dataSize, expectedSegments) in [
            (maxEfficient - prefix.count - 1, 1),
            (maxEfficient - prefix.count, 1),
            (maxEfficient - prefix.count + 1, 2),
            (maxEfficient - 1, 2),
            (maxEfficient, 2),
            (maxEfficient + 1, 2),
            (2 * maxEfficient - prefix.count, 2),
            (2 * maxEfficient - prefix.count + 1, 3),
        ] {
            let data = pattern(dataSize)
            var rebuilt = Data()
            for index in 1...expectedSegments {
                let segment = Resource(data: data, link: link, segmentIndex: index, metadataPrefix: prefix)
                let segments = await segment.totalSegments
                XCTAssertEqual(segments, expectedSegments, "segments for \(dataSize) bytes of data")
                let total = await segment.originalSize
                XCTAssertEqual(total, dataSize + prefix.count, "d for \(dataSize)")
                let plaintext = await segment.segmentPlaintext
                XCTAssertEqual(plaintext, pythonSegment(index, data: data, prefix: prefix),
                               "segment \(index) of \(expectedSegments) for \(dataSize) bytes of data")
                let size = await segment.segmentSize
                XCTAssertEqual(size, plaintext?.count)
                rebuilt.append(plaintext ?? Data())
            }
            XCTAssertEqual(rebuilt, prefix + data, "segments must tile prefix-then-data for \(dataSize)")
        }
    }

    /// The first segment is full to the byte, metadata included, and the
    /// second begins where the first's share of the data ended.
    func testTheFirstSegmentGivesUpRoomForTheMetadata() async throws {
        let link = try makeLink()
        let prefix = try Resource.metadataPrefix(packed: packedName)
        let data = pattern(maxEfficient + 4096)

        let first = Resource(data: data, link: link, segmentIndex: 1, metadataPrefix: prefix)
        let second = Resource(data: data, link: link, segmentIndex: 2, metadataPrefix: prefix)

        let firstSize = await first.segmentSize
        XCTAssertEqual(firstSize, maxEfficient)
        let firstPlain = await first.segmentPlaintext
        XCTAssertEqual(firstPlain?.prefix(prefix.count), prefix)
        XCTAssertEqual(firstPlain?.dropFirst(prefix.count), data.prefix(maxEfficient - prefix.count))

        let secondPlain = await second.segmentPlaintext
        XCTAssertEqual(secondPlain, data.dropFirst(maxEfficient - prefix.count))
        XCTAssertEqual(secondPlain?.count, 4096 + prefix.count)
    }

    /// A slice of a larger buffer has a start index that is not zero, which
    /// is where index arithmetic on `Data` goes wrong.
    func testASliceOfALargerBufferIsReadFromItsOwnStart() async throws {
        let link = try makeLink()
        let prefix = try Resource.metadataPrefix(packed: packedName)
        let whole = pattern(maxEfficient + 9000)
        let data = whole[777...]

        let second = Resource(data: data, link: link, segmentIndex: 2, metadataPrefix: prefix)
        let plaintext = await second.segmentPlaintext
        XCTAssertEqual(plaintext, pythonSegment(2, data: Data(data), prefix: prefix))
    }

    // MARK: - Without metadata

    /// Nothing about a transfer without metadata may move.
    func testATransferWithoutMetadataIsUnchanged() async throws {
        let link = try makeLink()
        let data = pattern(maxEfficient + 4096)

        let first = Resource(data: data, link: link, segmentIndex: 1)
        let second = Resource(data: data, link: link, segmentIndex: 2)
        let firstPlain = await first.segmentPlaintext
        let secondPlain = await second.segmentPlaintext
        XCTAssertEqual(firstPlain, data.prefix(maxEfficient))
        XCTAssertEqual(secondPlain, data.dropFirst(maxEfficient))
        let total = await first.originalSize
        XCTAssertEqual(total, data.count)
        let flagged = await first.hasMetadata
        XCTAssertFalse(flagged)

        try await first.prepare(partSize: 431, linkEncrypt: { $0 }, autoCompress: false)
        let advertisement = try await first.getAdvertisement(segment: 1, linkMDU: 431)
        XCTAssertFalse(advertisement.flags.contains(.hasMetadata))
        XCTAssertEqual(advertisement.flags, [.encrypted, .split])
    }

    // MARK: - The advertisement

    /// `x` on every segment, `d` the data and metadata together, and the
    /// response fields a file response is recognised by (Link.py:899-903).
    func testEverySegmentAdvertisesTheMetadataFlag() async throws {
        let link = try makeLink()
        let prefix = try Resource.metadataPrefix(packed: packedName)
        let data = pattern(maxEfficient + 4096)
        let requestID = Data(repeating: 0x42, count: 16)

        for index in 1...2 {
            let segment = Resource(data: data, link: link, requestId: requestID, isResponse: true,
                                   segmentIndex: index, metadataPrefix: prefix)
            try await segment.prepare(partSize: 431, linkEncrypt: { $0 }, autoCompress: false)
            let advertisement = try await segment.getAdvertisement(segment: 1, linkMDU: 431)
            XCTAssertEqual(advertisement.flags, [.encrypted, .split, .isResponse, .hasMetadata],
                           "segment \(index)")
            XCTAssertEqual(advertisement.dataSize, data.count + prefix.count)
            XCTAssertEqual(advertisement.requestId, requestID)
            XCTAssertEqual(advertisement.segmentIndex, index)
            XCTAssertEqual(advertisement.totalSegments, 2)
        }
    }

    // MARK: - Read back by this port's own receiver

    /// What the sender builds, the receiver takes apart: metadata off the
    /// first segment, nothing off the second, and the data whole.
    func testTheReceiverRecoversTheMetadataAndTheData() async throws {
        let link = try makeLink()
        let prefix = try Resource.metadataPrefix(packed: packedName)
        let data = pattern(maxEfficient + 4096)

        var received = Data()
        var metadata: Data?
        for index in 1...2 {
            let outbound = Resource(data: data, link: link, segmentIndex: index, metadataPrefix: prefix)
            let sent = await outbound.segmentPlaintext
            let plaintext = try XCTUnwrap(sent)
            let inbound = Resource(advertisement: ResourceAdvertisement(
                transferSize: plaintext.count, dataSize: data.count + prefix.count, numParts: 1,
                hash: Data(repeating: 0xAA, count: 32), randomHash: Data([1, 2, 3, 4]),
                originalHash: Data(repeating: 0x5A, count: 32),
                segmentIndex: index, totalSegments: 2, requestId: nil,
                flags: [.encrypted, .split, .hasMetadata], hashmapChunk: Data(repeating: 0, count: 4)
            ), link: link)
            await inbound.setReassembledData(plaintext)
            received.append(try await inbound.takeMetadata())
            if index == 1 { metadata = await inbound.metadata }
        }
        XCTAssertEqual(received, data)
        XCTAssertEqual(metadata, packedName)
    }

    // MARK: - Answering with a file

    func testAHandlerMayAnswerWithAFile() async {
        let registry = RequestHandlerRegistry()
        let file = RequestResponse.file(Data([1, 2, 3]),
                                        metadata: .map([.string("name"): .binary(Data("a.bin".utf8))]))
        await registry.registerAnswerer(path: "/file/a.bin", policy: .all) { _ in file }
        let handler = await registry.handler(
            forPathHash: RequestHandlerRegistry.pathHash("/file/a.bin"), remoteIdentityHash: nil)
        let request = IncomingRequest(path: "/file/a.bin", data: Data(), requestID: Data(),
                                      linkID: Data(), remoteIdentityHash: nil, requestedAt: Date())
        let answer = await handler?.answer(request)
        XCTAssertEqual(answer, file)
    }

    /// A handler registered the old way still answers with its value.
    func testAValueHandlerStillAnswersWithItsValue() async {
        let registry = RequestHandlerRegistry()
        await registry.register(path: "/get", policy: .all) { _ in .binary(Data([0x01])) }
        let handler = await registry.handler(
            forPathHash: RequestHandlerRegistry.pathHash("/get"), remoteIdentityHash: nil)
        let request = IncomingRequest(path: "/get", data: Data(), requestID: Data(),
                                      linkID: Data(), remoteIdentityHash: nil, requestedAt: Date())
        let answer = await handler?.answer(request)
        XCTAssertEqual(answer, .value(.binary(Data([0x01]))))
    }
}
