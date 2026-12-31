// Copyright (c) 2026 Horsfall Labs LLC All rights reserved.
// Written by Blake Horsfall.

import Foundation
import XCTest
@testable import LXMFSwift
@testable import ReticulumSwift

/// A first message carries its writer's keys (`FIELD_SENDER_KEYS`), so it can
/// be checked and answered while the writer has closed the app.
final class SenderKeysTests: XCTestCase {
    private func makeRouter() async throws -> (LXMRouter, Destination) {
        let path = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-sender-keys-\(UUID().uuidString).db").path
        addTeardownBlock { try? FileManager.default.removeItem(atPath: path) }
        let me = Identity()
        let router = try await LXMRouter(identity: me, databasePath: path)
        await router.setTransport(ReticulumTransport(pathTable: PathTable()))
        let destination = Destination(identity: me, appName: "lxmf", aspects: ["delivery"])
        try await router.registerDeliveryDestination(destination)
        return (router, destination)
    }

    private func first(from sender: Identity, to destination: Destination, keys: Data?) throws -> (packed: Data, id: Data) {
        var message = LXMessage(destinationHash: destination.hash, sourceIdentity: sender,
                                content: Data("hello".utf8), title: Data(),
                                fields: keys.map { [LXMFConstants.FIELD_SENDER_KEYS: $0] },
                                desiredMethod: .propagated)
        return (try message.pack(), message.hash)
    }

    func testAStrangersFirstMessageCanBeCheckedAndAnswered() async throws {
        let (router, me) = try await makeRouter()
        let writer = Identity()
        let address = Destination.hash(identity: writer, appName: "lxmf", aspects: ["delivery"])
        let before = await router.hasMessage(from: address)
        XCTAssertFalse(before)

        let (packed, id) = try first(from: writer, to: me, keys: writer.publicKeys)
        _ = await router.lxmfDelivery(packed, method: .propagated)

        let known = await router.recipientIdentity(for: address)
        XCTAssertEqual(known?.publicKeys, writer.publicKeys, "An answer can be encrypted")
        let stored = try await router.database.getMessageRecord(id: id)
        XCTAssertEqual(stored?.signatureVerified, true)
        let after = await router.hasMessage(from: address)
        XCTAssertTrue(after)
    }

    /// Keys that aren't the sender's are worth nothing: the message is kept
    /// unverified, as one without any is.
    func testSomebodyElsesKeysAreNotTaken() async throws {
        for keys in [Identity().publicKeys, Data(count: 64), Data("short".utf8), nil] {
            let (router, me) = try await makeRouter()
            let writer = Identity()
            let address = Destination.hash(identity: writer, appName: "lxmf", aspects: ["delivery"])
            let (packed, id) = try first(from: writer, to: me, keys: keys)
            _ = await router.lxmfDelivery(packed, method: .propagated)
            let known = await router.recipientIdentity(for: address)
            XCTAssertNil(known)
            let stored = try await router.database.getMessageRecord(id: id)
            XCTAssertEqual(stored?.signatureVerified, false)
        }
    }

    /// Right keys, but another hand wrote the message.
    func testAForgedMessageIsNotVerified() async throws {
        let (router, me) = try await makeRouter()
        let writer = Identity()
        let address = Destination.hash(identity: writer, appName: "lxmf", aspects: ["delivery"])
        var (packed, _) = try first(from: writer, to: me, keys: writer.publicKeys)
        packed[40] ^= 0xFF                           // in the signature
        _ = await router.lxmfDelivery(packed, method: .propagated)
        let known = await router.recipientIdentity(for: address)
        XCTAssertNil(known)
    }
}
