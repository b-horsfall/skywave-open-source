// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  ResourceAssembledTests.swift
//  ReticulumSwiftTests
//
//  The last proof of a transfer waits for the application to say it has it.
//

import XCTest
import CryptoKit
@testable import ReticulumSwift

final class ResourceAssembledTests: XCTestCase {

    /// Records, in order, what the application was told and what went out.
    private actor Log {
        var events: [String] = []
        var proofs: [Data] = []
        var payload: Data?
        func note(_ event: String) { events.append(event) }
        func took(_ data: Data?) { payload = data; events.append("assembled") }
        func sent(_ frame: Data) {
            guard frame.first == ResourcePacketContext.resourceProof else { return }
            proofs.append(frame)
            events.append("proof")
        }
    }

    private final class App: ResourceCallbacks, @unchecked Sendable {
        let log: Log
        let keeps: Bool
        init(log: Log, keeps: Bool) { self.log = log; self.keeps = keeps }
        func resourceAssembled(_ resource: Resource) async -> Bool {
            await log.took(await resource.assembledData)
            return keeps
        }
        func resourceConcluded(_ resource: Resource) async { await log.note("concluded") }
    }

    private func makeLink() throws -> Link {
        let identity = Identity()
        let dest = Destination(identity: identity, appName: "test", aspects: ["assembled"])
        let requestData = Curve25519.KeyAgreement.PrivateKey().publicKey.rawRepresentation
            + Curve25519.Signing.PrivateKey().publicKey.rawRepresentation
            + IncomingLinkRequest.encodeSignaling(mtu: 500, mode: LinkConstants.MODE_DEFAULT)
        let header = PacketHeader(headerType: .header1, hasContext: false,
                                  transportType: .broadcast, destinationType: .single,
                                  packetType: .linkRequest, hopCount: 0)
        let packet = Packet(header: header, destination: dest.hash, context: 0x00, data: requestData)
        return Link(incomingRequest: try IncomingLinkRequest(data: requestData, packet: packet),
                    destination: dest, identity: identity)
    }

    /// Receive one segment, sent as a single part. Returns the proof it is due.
    private func receive(_ bytes: Data, segment: Int, of total: Int, whole: Int,
                         on link: Link, log: Log) async throws -> Data {
        let randomHash = Data([0xA1, 0xB2, 0xC3, UInt8(segment)])
        let stream = Data([1, 2, 3, 4]) + bytes
        let hash = Hashing.fullHash(bytes + randomHash)
        let adv = ResourceAdvertisement(
            transferSize: stream.count, dataSize: whole, numParts: 1, hash: hash,
            randomHash: randomHash, originalHash: Data(repeating: 0x77, count: 32),
            segmentIndex: segment, totalSegments: total, requestId: nil,
            flags: ResourceFlags(encrypted: true, compressed: false, split: total > 1),
            hashmapChunk: ResourceHashmap.generateHashmap(
                data: stream, partSize: stream.count, randomHash: randomHash))
        let resource = Resource(advertisement: adv, link: link)
        await resource.setSendCallback { await log.sent($0) }
        try await resource.accept()
        await link.registerInboundResourceForTesting(resource)
        await link.handleResourcePacket(context: ResourcePacketContext.resource, data: stream)
        return Data([ResourcePacketContext.resourceProof]) + hash + Hashing.fullHash(bytes + hash)
    }

    func testTheProofFollowsTheApplication() async throws {
        let log = Log()
        let app = App(log: log, keeps: true)
        let link = try makeLink()
        await link.setResourceCallbacks(app)
        let bytes = Data("kept".utf8)
        let due = try await receive(bytes, segment: 1, of: 1, whole: bytes.count, on: link, log: log)
        let (events, proofs, payload) = await (log.events, log.proofs, log.payload)
        XCTAssertEqual(events, ["assembled", "proof", "concluded"])
        XCTAssertEqual(proofs, [due])
        XCTAssertEqual(payload, bytes)
    }

    func testATransferTheApplicationCouldNotKeepIsNotProven() async throws {
        let log = Log()
        let app = App(log: log, keeps: false)
        let link = try makeLink()
        await link.setResourceCallbacks(app)
        _ = try await receive(Data("lost".utf8), segment: 1, of: 1, whole: 4, on: link, log: log)
        let events = await log.events
        XCTAssertEqual(events, ["assembled", "concluded"])
    }

    func testWithNoApplicationATransferIsStillProven() async throws {
        let log = Log()
        let link = try makeLink()
        let due = try await receive(Data("nobody".utf8), segment: 1, of: 1, whole: 6, on: link, log: log)
        let proofs = await log.proofs
        XCTAssertEqual(proofs, [due])
    }

    /// Earlier segments are proven at once, or the sender never sends the
    /// next. The last proof covers its own segment, not the whole transfer.
    func testOnlyTheLastSegmentWaits() async throws {
        for keeps in [true, false] {
            let log = Log()
            let app = App(log: log, keeps: keeps)
            let link = try makeLink()
            await link.setResourceCallbacks(app)
            let (a, b) = (Data("first half, ".utf8), Data("second half".utf8))
            let dueA = try await receive(a, segment: 1, of: 2, whole: a.count + b.count, on: link, log: log)
            let dueB = try await receive(b, segment: 2, of: 2, whole: a.count + b.count, on: link, log: log)
            let (events, proofs, payload) = await (log.events, log.proofs, log.payload)
            XCTAssertEqual(events, keeps ? ["proof", "assembled", "proof", "concluded"]
                                         : ["proof", "assembled", "concluded"])
            XCTAssertEqual(proofs, keeps ? [dueA, dueB] : [dueA])
            XCTAssertEqual(payload, a + b)
        }
    }

    /// Parts are handled concurrently, so a late copy from an earlier segment
    /// can be turned down while this one, all here, is being put together.
    /// That used to end the transfer.
    func testAStrayPartDoesNotEndASegmentBeingAssembled() async throws {
        let bytes = Data(repeating: 0x5A, count: 1_000_000)
        let randomHash = Data([0xA1, 0xB2, 0xC3, 0xD4])
        let stream = Data([1, 2, 3, 4]) + bytes
        let hash = Hashing.fullHash(bytes + randomHash)
        let hashmap = ResourceHashmap.generateHashmap(data: stream, partSize: stream.count, randomHash: randomHash)
        for round in 0..<100 {
            let log = Log()
            let link = try makeLink()
            await link.setResourceCallbacks(App(log: log, keeps: true))
            let resource = Resource(advertisement: ResourceAdvertisement(
                transferSize: stream.count, dataSize: bytes.count, numParts: 1, hash: hash,
                randomHash: randomHash, originalHash: hash, segmentIndex: 1, totalSegments: 1, requestId: nil,
                flags: ResourceFlags(encrypted: true, compressed: false, split: false), hashmapChunk: hashmap), link: link)
            await resource.setSendCallback { await log.sent($0) }
            try await resource.accept()
            await link.registerInboundResourceForTesting(resource)
            await withTaskGroup(of: Void.self) { group in
                for index in 0..<40 {
                    let part = index == 20 ? stream : Data(repeating: UInt8(index), count: 400)
                    group.addTask { await link.handleResourcePacket(context: ResourcePacketContext.resource, data: part) }
                }
            }
            let events = await log.events
            XCTAssertEqual(events, ["assembled", "proof", "concluded"], "round \(round)")
            if events.count != 3 { return }
        }
    }
}
