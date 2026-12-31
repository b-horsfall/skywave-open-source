// Copyright (c) 2026 Torlando Tech LLC.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  SaveFailureTests.swift
//  LXMFSwiftTests
//
//  A message that could not be saved must not be confirmed, on any of the
//  three ways one arrives (single packet, link packet, resource) nor to a
//  mailbox, and must be taken when it comes again.
//

#if DEBUG  // Uses ReticulumSwift's `_setStateForTesting` (DEBUG-only).
import XCTest
import CryptoKit
import SQLite3
@testable import LXMFSwift
@testable import ReticulumSwift

final class SaveFailureTests: XCTestCase {

    // MARK: - Fixture

    private struct Fixture {
        let me: Identity
        let sender: Identity
        let router: LXMRouter
        let transport: ReticulumTransport
        let interface: RecordingInterface
        let destination: Destination
        let path: String
    }

    private func makeFixture() async throws -> Fixture {
        let path = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-save-failure-\(UUID().uuidString).db").path
        addTeardownBlock { try? FileManager.default.removeItem(atPath: path) }
        let me = Identity()
        let sender = Identity()
        let router = try await LXMRouter(identity: me, databasePath: path)
        await router.registerIdentity(sender)
        let transport = ReticulumTransport(pathTable: PathTable())
        let interface = RecordingInterface()
        try await transport.addInterface(interface)
        await router.setTransport(transport)
        let destination = Destination(identity: me, appName: "lxmf", aspects: ["delivery"])
        try await router.registerDeliveryDestination(destination)
        return Fixture(me: me, sender: sender, router: router, transport: transport,
                       interface: interface, destination: destination, path: path)
    }

    private func execute(_ sql: String, on path: String) throws {
        var db: OpaquePointer?
        defer { sqlite3_close(db) }
        XCTAssertEqual(sqlite3_open(path, &db), SQLITE_OK)
        sqlite3_busy_timeout(db, 5_000)
        guard sqlite3_exec(db, sql, nil, nil, nil) == SQLITE_OK else {
            throw NSError(domain: "SaveFailureTests", code: 1, userInfo: [
                NSLocalizedDescriptionKey: String(cString: sqlite3_errmsg(db))])
        }
    }

    /// Saving a message fails until `repairStorage`, for a reason that is not
    /// the message's own, as on a full phone.
    private func breakStorage(_ f: Fixture) throws {
        try execute("""
            CREATE TRIGGER broken BEFORE INSERT ON messages
            BEGIN INSERT INTO nowhere VALUES (1); END
            """, on: f.path)
    }

    private func repairStorage(_ f: Fixture) throws {
        try execute("DROP TRIGGER broken", on: f.path)
    }

    private func message(_ text: String, _ f: Fixture,
                         method: LXDeliveryMethod) throws -> (packed: Data, hash: Data) {
        var message = LXMessage(destinationHash: f.destination.hash, sourceIdentity: f.sender,
                                content: Data(text.utf8), title: Data(), fields: nil,
                                desiredMethod: method)
        return (try message.pack(), message.hash)
    }

    private func isStored(_ hash: Data, _ f: Fixture) async throws -> Bool {
        try await f.router.database.hasMessage(id: hash)
    }

    private func isRemembered(_ hash: Data, _ f: Fixture) async -> Bool {
        await f.router.deliveredTransientIDs[hash] != nil
    }

    /// Wait for work started by a callback that is not awaited.
    private func eventually(_ condition: () async throws -> Bool) async throws -> Bool {
        for _ in 0..<250 {
            if try await condition() { return true }
            try await Task.sleep(nanoseconds: 20_000_000)
        }
        return false
    }

    /// Long enough for a proof that should not be sent to have been sent.
    private func settle() async throws { try await Task.sleep(nanoseconds: 500_000_000) }

    // MARK: - Single packet

    /// The packet the way the transport sees it arrive: encrypted afresh each
    /// time, as a sender's retry is.
    private func opportunisticPacket(_ packed: Data, _ f: Fixture) throws -> Packet {
        let header = PacketHeader(headerType: .header1, hasContext: false, hasIFAC: false,
                                  transportType: .broadcast, destinationType: .single,
                                  packetType: .data, hopCount: 0)
        let encrypted = try f.me.encryptTo(Data(packed.dropFirst(16)), identityHash: f.me.hash)
        return Packet(header: header, destination: f.destination.hash, data: encrypted)
    }

    func testASinglePacketMessageThatWasNotSavedIsNotConfirmed() async throws {
        let f = try await makeFixture()
        let (packed, hash) = try message("one packet", f, method: .opportunistic)

        try breakStorage(f)
        await f.transport.receive(packet: try opportunisticPacket(packed, f), from: f.interface.id)
        try await settle()
        let whileBroken = await f.interface.proofs()
        XCTAssertEqual(whileBroken.count, 0, "a message that was not saved was confirmed")
        let remembered = await isRemembered(hash, f)
        XCTAssertFalse(remembered, "remembered as delivered, so the retry would be dropped")

        // The sender tries again once there is room.
        try repairStorage(f)
        await f.transport.receive(packet: try opportunisticPacket(packed, f), from: f.interface.id)
        let confirmed = try await eventually { await !f.interface.proofs().isEmpty }
        XCTAssertTrue(confirmed, "a saved message must be confirmed")
        let stored = try await isStored(hash, f)
        XCTAssertTrue(stored)

        // And a copy of one already held is confirmed too, or its sender
        // would go on retrying.
        let before = await f.interface.proofs().count
        await f.transport.receive(packet: try opportunisticPacket(packed, f), from: f.interface.id)
        let again = try await eventually { await f.interface.proofs().count > before }
        XCTAssertTrue(again, "a duplicate must still be confirmed")
    }

    // MARK: - Link packet

    private func makeLink(_ f: Fixture) async throws -> (Link, RecordingInterface) {
        let requestData = Curve25519.KeyAgreement.PrivateKey().publicKey.rawRepresentation
            + Curve25519.Signing.PrivateKey().publicKey.rawRepresentation
            + IncomingLinkRequest.encodeSignaling(mtu: 500, mode: LinkConstants.MODE_DEFAULT)
        let header = PacketHeader(headerType: .header1, hasContext: false,
                                  transportType: .broadcast, destinationType: .single,
                                  packetType: .linkRequest, hopCount: 0)
        let request = Packet(header: header, destination: f.destination.hash,
                             context: 0x00, data: requestData)
        let link = Link(incomingRequest: try IncomingLinkRequest(data: requestData, packet: request),
                        destination: f.destination, identity: f.me)
        let sent = RecordingInterface()
        try await link.deriveResponderKeys()
        await link.setSendCallback { try await sent.send($0) }
        await link._setStateForTesting(.active)
        await f.transport.registerLink(link)
        return (link, sent)
    }

    func testALinkPacketMessageThatWasNotSavedIsNotConfirmed() async throws {
        let f = try await makeFixture()
        let (link, sent) = try await makeLink(f)
        let (packed, hash) = try message("over a link", f, method: .direct)
        let header = PacketHeader(headerType: .header1, hasContext: false,
                                  transportType: .broadcast, destinationType: .link,
                                  packetType: .data, hopCount: 0)
        let packet = Packet(header: header, destination: await link.linkId,
                            context: 0x00, data: Data("ciphertext-stand-in".utf8))

        try breakStorage(f)
        await f.router.deliveryPacket(packed, packet)
        let whileBroken = await sent.proofs()
        XCTAssertEqual(whileBroken.count, 0, "a message that was not saved was confirmed")
        let remembered = await isRemembered(hash, f)
        XCTAssertFalse(remembered)

        try repairStorage(f)
        await f.router.deliveryPacket(packed, packet)
        let after = await sent.proofs()
        XCTAssertEqual(after.count, 1)
        let stored = try await isStored(hash, f)
        XCTAssertTrue(stored)
    }

    // MARK: - Resource

    /// Carry `payload` over `link` as a one-part resource. Returns how many
    /// proofs of it were sent.
    private func transfer(_ payload: Data, over link: Link, salt: UInt8) async throws -> Int {
        let randomHash = Data([0xA1, 0xB2, 0xC3, salt])
        let stream = Data([1, 2, 3, 4]) + payload
        let hash = Hashing.fullHash(payload + randomHash)
        let adv = ResourceAdvertisement(
            transferSize: stream.count, dataSize: payload.count, numParts: 1,
            hash: hash, randomHash: randomHash, originalHash: hash,
            segmentIndex: 1, totalSegments: 1, requestId: nil,
            flags: ResourceFlags(encrypted: true, compressed: false, split: false),
            hashmapChunk: ResourceHashmap.generateHashmap(
                data: stream, partSize: stream.count, randomHash: randomHash))
        let resource = Resource(advertisement: adv, link: link)
        let sent = Frames()
        await resource.setSendCallback { await sent.append($0) }
        try await resource.accept()
        await link.registerInboundResourceForTesting(resource)
        await link.handleResourcePacket(context: ResourcePacketContext.resource, data: stream)
        return await sent.frames.filter { $0.first == ResourcePacketContext.resourceProof }.count
    }

    func testAResourceMessageThatWasNotSavedIsNotConfirmed() async throws {
        let f = try await makeFixture()
        let (link, _) = try await makeLink(f)
        await link.setResourceCallbacks(LXMFResourceHandler(router: f.router))
        let (packed, hash) = try message(String(repeating: "a photo ", count: 200), f, method: .direct)

        try breakStorage(f)
        let whileBroken = try await transfer(packed, over: link, salt: 1)
        XCTAssertEqual(whileBroken, 0, "a message that was not saved was confirmed")
        let remembered = await isRemembered(hash, f)
        XCTAssertFalse(remembered)

        try repairStorage(f)
        let after = try await transfer(packed, over: link, salt: 2)
        XCTAssertEqual(after, 1)
        let stored = try await isStored(hash, f)
        XCTAssertTrue(stored)
    }

    // MARK: - Mailbox

    private func mailboxCopy(_ packed: Data, _ f: Fixture) throws -> Data {
        Data(packed.prefix(16)) + (try f.me.encryptTo(Data(packed.dropFirst(16)), identityHash: f.me.hash))
    }

    func testAMailboxMessageThatWasNotSavedIsWantedAgain() async throws {
        let f = try await makeFixture()
        let (packed, hash) = try message("from the mailbox", f, method: .propagated)
        let copy = try mailboxCopy(packed, f)
        let id = Hashing.fullHash(copy)

        try breakStorage(f)
        _ = await f.router.ingestPropagatedMessage(copy)
        let lists = await f.router.syncLists(offered: [id])
        XCTAssertEqual(lists.wants, [id], "the next sync must fetch it again")
        XCTAssertEqual(lists.haves, [], "anything named here is deleted by the mailbox")

        try repairStorage(f)
        let outcome = await f.router.ingestPropagatedMessage(copy)
        XCTAssertEqual(outcome?.accepted, true)
        let stored = try await isStored(hash, f)
        XCTAssertTrue(stored)
        let after = await f.router.syncLists(offered: [id])
        XCTAssertEqual(after.wants, [])
    }

    /// A paper message that was not saved can be read again.
    func testAPaperMessageThatWasNotSavedCanBeReadAgain() async throws {
        let f = try await makeFixture()
        let (packed, _) = try message("on paper", f, method: .paper)
        let uri = LXMRouter.paperURI(encoding: try mailboxCopy(packed, f))

        try breakStorage(f)
        let whileBroken = await f.router.ingestPaperURI(uri)
        XCTAssertEqual(whileBroken, .notSaved)

        try repairStorage(f)
        let after = await f.router.ingestPaperURI(uri)
        XCTAssertEqual(after, .delivered(from: Data(packed[16..<32])))
    }

    // MARK: - What still clears

    /// A message the database will never take is refused like any malformed
    /// one, or the mailbox would serve it on every sync for good.
    /// Something else writes for longer than one save waits.
    func testAMessageIsSavedOnceALongWriteIsOver() async throws {
        let f = try await makeFixture()
        var db: OpaquePointer?
        defer { sqlite3_close(db) }
        XCTAssertEqual(sqlite3_open(f.path, &db), SQLITE_OK)
        XCTAssertEqual(sqlite3_exec(db, "BEGIN IMMEDIATE", nil, nil, nil), SQLITE_OK)
        let (packed, hash) = try message("while busy", f, method: .direct)

        async let outcome = f.router.receiveDelivery(packed, method: .direct)
        try await Task.sleep(nanoseconds: 6_500_000_000)
        XCTAssertEqual(sqlite3_exec(db, "COMMIT", nil, nil, nil), SQLITE_OK)

        let result = await outcome
        XCTAssertEqual(result, .accepted)
        let stored = try await isStored(hash, f)
        XCTAssertTrue(stored)
    }

    func testAMessageTheDatabaseRefusesDoesNotComeBack() async throws {
        let f = try await makeFixture()
        try execute("""
            CREATE TRIGGER refuse BEFORE INSERT ON messages
            BEGIN SELECT RAISE(ABORT, 'refused'); END
            """, on: f.path)
        let copy = try mailboxCopy(try message("never fits", f, method: .propagated).packed, f)
        let outcome = await f.router.ingestPropagatedMessage(copy)
        XCTAssertEqual(outcome?.accepted, false)
        XCTAssertEqual(outcome?.saved, true, "nothing to gain from fetching it again")
        let lists = await f.router.syncLists(offered: [Hashing.fullHash(copy)])
        XCTAssertEqual(lists.wants, [])
    }

    /// The same for one with a bad signature and one already here.
    func testInvalidAndDuplicateMailIsStillCleared() async throws {
        let f = try await makeFixture()
        let (packed, _) = try message("twice", f, method: .propagated)
        var forged = packed
        forged[40] ^= 0xFF

        let first = await f.router.ingestPropagatedMessage(try mailboxCopy(packed, f))
        XCTAssertEqual(first?.accepted, true)
        for bytes in [packed, forged] {
            let copy = try mailboxCopy(bytes, f)
            let outcome = await f.router.ingestPropagatedMessage(copy)
            XCTAssertEqual(outcome?.accepted, false)
            XCTAssertEqual(outcome?.saved, true)
            let lists = await f.router.syncLists(offered: [Hashing.fullHash(copy)])
            XCTAssertEqual(lists.wants, [])
        }
    }

    // MARK: - Blocked, or short of a stamp (Hail #301)

    /// Kept, so that unblocking brings it back, and not confirmed: a proof is
    /// shown to its sender as Delivered.
    func testAMessageFromSomebodyBlockedIsKeptAndNotConfirmed() async throws {
        let f = try await makeFixture()
        let (link, onLink) = try await makeLink(f)
        await link.setResourceCallbacks(LXMFResourceHandler(router: f.router))
        let blocked = Destination.hash(identity: f.sender, appName: "lxmf", aspects: ["delivery"])
        await f.router.setBlockedSources([blocked])

        let one = try message("one packet", f, method: .opportunistic)
        // Twice: a repeat must not be confirmed either.
        for _ in 0..<2 {
            await f.transport.receive(packet: try opportunisticPacket(one.packed, f), from: f.interface.id)
        }
        let kept = try await eventually { try await isStored(one.hash, f) }
        XCTAssertTrue(kept)

        let header = PacketHeader(headerType: .header1, hasContext: false, transportType: .broadcast,
                                  destinationType: .link, packetType: .data, hopCount: 0)
        let packet = Packet(header: header, destination: await link.linkId, context: 0x00,
                            data: Data("ciphertext-stand-in".utf8))
        await f.router.deliveryPacket(try message("over a link", f, method: .direct).packed, packet)

        let big = try message(String(repeating: "a photo ", count: 200), f, method: .direct)
        let proofs = try await transfer(big.packed, over: link, salt: 1)
        XCTAssertEqual(proofs, 0)
        try await settle()
        let single = await f.interface.proofs().count, linked = await onLink.proofs().count
        XCTAssertEqual(single, 0)
        XCTAssertEqual(linked, 0)

        // Unblocked, the next copy is confirmed.
        await f.router.setBlockedSources([])
        await f.transport.receive(packet: try opportunisticPacket(one.packed, f), from: f.interface.id)
        let confirmed = try await eventually { await !f.interface.proofs().isEmpty }
        XCTAssertTrue(confirmed)
    }

    /// The mailbox is told it can let go of a blocked person's mail, or it
    /// would offer the same message at every sync.
    func testBlockedMailIsStillCleared() async throws {
        let f = try await makeFixture()
        await f.router.setBlockedSources(
            [Destination.hash(identity: f.sender, appName: "lxmf", aspects: ["delivery"])])
        let copy = try mailboxCopy(try message("by mail", f, method: .propagated).packed, f)
        let outcome = await f.router.ingestPropagatedMessage(copy)
        XCTAssertEqual(outcome?.saved, true)
        let lists = await f.router.syncLists(offered: [Hashing.fullHash(copy)])
        XCTAssertEqual(lists.wants, [])
    }

    /// The same for one the app won't show, such as a message to a group from
    /// somebody taken out of it. Others from the same person are confirmed.
    func testAMessageTheAppTurnsAwayIsNotConfirmed() async throws {
        let f = try await makeFixture()
        let (link, _) = try await makeLink(f)
        await link.setResourceCallbacks(LXMFResourceHandler(router: f.router))
        await f.router.setTurnsAway { String(decoding: $0.content, as: UTF8.self).hasPrefix("group") }

        let one = try message("group: hello", f, method: .opportunistic)
        for _ in 0..<2 {
            await f.transport.receive(packet: try opportunisticPacket(one.packed, f), from: f.interface.id)
        }
        let kept = try await eventually { try await isStored(one.hash, f) }
        XCTAssertTrue(kept)
        let big = try message("group: " + String(repeating: "a photo ", count: 200), f, method: .direct)
        let proofs = try await transfer(big.packed, over: link, salt: 1)
        XCTAssertEqual(proofs, 0)

        // A repeat is still not confirmed once the app would take a new one:
        // the app isn't given it again.
        await f.router.setTurnsAway { _ in false }
        await f.transport.receive(packet: try opportunisticPacket(one.packed, f), from: f.interface.id)
        try await settle()
        let single = await f.interface.proofs().count
        XCTAssertEqual(single, 0)

        let other = try message("just to you", f, method: .opportunistic)
        await f.transport.receive(packet: try opportunisticPacket(other.packed, f), from: f.interface.id)
        let confirmed = try await eventually { await !f.interface.proofs().isEmpty }
        XCTAssertTrue(confirmed)
    }

    /// And its copy in a mailbox is let go of.
    func testMailTheAppTurnsAwayIsStillCleared() async throws {
        let f = try await makeFixture()
        await f.router.setTurnsAway { _ in true }
        let copy = try mailboxCopy(try message("by mail", f, method: .propagated).packed, f)
        let outcome = await f.router.ingestPropagatedMessage(copy)
        XCTAssertEqual(outcome?.accepted, true)
        XCTAssertEqual(outcome?.saved, true)
        let lists = await f.router.syncLists(offered: [Hashing.fullHash(copy)])
        XCTAssertEqual(lists.wants, [])
    }

    func testAMessageDroppedForWantOfAStampIsNotConfirmed() async throws {
        let f = try await makeFixture()
        try await f.router.registerDeliveryDestination(f.destination, stampCost: 8)
        let (packed, hash) = try message("unpaid", f, method: .opportunistic)

        await f.router.setEnforceStamps(true)
        await f.transport.receive(packet: try opportunisticPacket(packed, f), from: f.interface.id)
        try await settle()
        let dropped = await f.interface.proofs().count
        XCTAssertEqual(dropped, 0, "dropped, and its sender was told it was delivered")

        // Not insisting, it is taken and confirmed.
        await f.router.setEnforceStamps(false)
        await f.transport.receive(packet: try opportunisticPacket(packed, f), from: f.interface.id)
        let confirmed = try await eventually { await !f.interface.proofs().isEmpty }
        XCTAssertTrue(confirmed)
        let stored = try await isStored(hash, f)
        XCTAssertTrue(stored)
    }

    // MARK: - Two copies at once

    func testCopiesArrivingTogetherAreDeliveredOnce() async throws {
        let f = try await makeFixture()
        let (packed, hash) = try message("by two routes", f, method: .direct)
        let outcomes = await withTaskGroup(of: LXMRouter.InboundOutcome.self) { group in
            for _ in 0..<8 { group.addTask { await f.router.receiveDelivery(packed, method: .direct) } }
            return await group.reduce(into: []) { $0.append($1) }
        }
        XCTAssertEqual(outcomes.filter { $0 == .accepted }.count, 1)
        XCTAssertEqual(outcomes.filter { $0 == .duplicate }.count, 7)
        let stored = try await isStored(hash, f)
        XCTAssertTrue(stored)
    }

    func testCopiesArrivingTogetherAllFailTogether() async throws {
        let f = try await makeFixture()
        let (packed, _) = try message("by two routes", f, method: .direct)
        try breakStorage(f)
        let outcomes = await withTaskGroup(of: LXMRouter.InboundOutcome.self) { group in
            for _ in 0..<8 { group.addTask { await f.router.receiveDelivery(packed, method: .direct) } }
            return await group.reduce(into: []) { $0.append($1) }
        }
        XCTAssertEqual(outcomes, Array(repeating: .notSaved, count: 8),
                       "none may be confirmed on the strength of another that was not saved")
    }
}

/// What a resource asked its link to send: a context byte, then the payload.
private actor Frames {
    var frames: [Data] = []
    func append(_ frame: Data) { frames.append(frame) }
}

/// A connection that keeps what it was asked to send.
private actor RecordingInterface: NetworkInterface {
    let id = "recorder"
    let config = InterfaceConfig(id: "recorder", name: "Recorder", type: .tcp, enabled: true,
                                 mode: .full, host: "127.0.0.1", port: 0)
    nonisolated var state: InterfaceState { .connected }
    private var sent: [Data] = []
    func connect() async throws {}
    func disconnect() async {}
    func send(_ data: Data) async throws { sent.append(data) }
    func setDelegate(_ delegate: InterfaceDelegate) async {}

    func proofs() -> [Packet] {
        sent.compactMap { try? Packet(from: $0) }.filter { $0.header.packetType == .proof }
    }
}
#endif
