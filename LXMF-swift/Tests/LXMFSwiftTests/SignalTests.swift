// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Horsfall Labs LLC

import XCTest
@testable import LXMFSwift
@testable import ReticulumSwift

/// Signals (read receipts, typing marks) go to the delegate and leave nothing
/// behind: no row, no conversation, no unread count, nothing queued. And the
/// `read_at` column they fill in.
final class SignalTests: XCTestCase {

    private actor Wire: NetworkInterface {
        let id = "wire"
        let config = InterfaceConfig(id: "wire", name: "wire", type: .tcp, enabled: true, mode: .full,
                                     host: "127.0.0.1", port: 0)
        nonisolated var state: InterfaceState { .connected }
        private(set) var sent: [Data] = []
        func connect() async throws {}
        func disconnect() async {}
        func send(_ data: Data) async throws { sent.append(data) }
        func setDelegate(_ delegate: any InterfaceDelegate) async {}
    }

    @MainActor
    private final class Listener: LXMRouterDelegate, @unchecked Sendable {
        var signals: [LXMessage] = []
        var messages: [LXMessage] = []
        nonisolated init() {}
        func router(_ router: LXMRouter, didReceiveSignal signal: LXMessage) { signals.append(signal) }
        func router(_ router: LXMRouter, didReceiveMessage message: LXMessage) { messages.append(message) }
    }

    private let me = Identity()
    private let peer = Identity()
    private var myAddress: Data { Destination.hash(identity: me, appName: "lxmf", aspects: ["delivery"]) }
    private var peerAddress: Data { Destination.hash(identity: peer, appName: "lxmf", aspects: ["delivery"]) }

    private func makeRouter(prefixes: [String] = ["hail.read/", "hail.typing/"],
                            knowsPeer: Bool = true) async throws -> (LXMRouter, Listener) {
        let path = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-signal-\(UUID().uuidString).db").path
        addTeardownBlock { try? FileManager.default.removeItem(atPath: path) }
        let router = try await LXMRouter(identity: me, databasePath: path)
        await router.setSignalPrefixes(prefixes)
        if knowsPeer { await router.registerIdentity(peer) }
        let listener = Listener()
        await router.setDelegate(listener)
        return (router, listener)
    }

    private func inbound(_ type: String?, content: String = "", at time: Double = 0) throws -> LXMessage {
        var message = LXMessage(destinationHash: myAddress, sourceIdentity: peer, content: Data(content.utf8),
                                title: Data(), fields: type.map { [LXMFConstants.FIELD_CUSTOM_TYPE: $0] },
                                desiredMethod: .opportunistic)
        message.timestamp = time
        _ = try message.pack()
        return message
    }

    /// Lets the delegate's main-actor tasks run.
    private func settle() async throws { try await Task.sleep(nanoseconds: 200_000_000) }

    // MARK: Inbound

    func testASignalReachesTheDelegateAndLeavesNothingBehind() async throws {
        let (router, listener) = try await makeRouter()
        let accepted = await router.lxmfDelivery(try XCTUnwrap(inbound("hail.typing/1").packed), method: .opportunistic)
        XCTAssertTrue(accepted)
        try await settle()
        let (signals, messages) = await MainActor.run { (listener.signals.count, listener.messages.count) }
        XCTAssertEqual(signals, 1)
        XCTAssertEqual(messages, 0)
        let conversations = try await router.database.getConversations()
        XCTAssertTrue(conversations.isEmpty)
    }

    /// A version this build has never heard of is still not a message.
    func testALaterVersionOfASignalIsNotShownAsAMessage() async throws {
        let (router, listener) = try await makeRouter()
        await router.lxmfDelivery(try XCTUnwrap(inbound("hail.read/7").packed), method: .direct)
        try await settle()
        let messages = await listener.messages.count
        XCTAssertEqual(messages, 0)
        let conversations = try await router.database.getConversations()
        XCTAssertTrue(conversations.isEmpty)
    }

    /// Words are never swallowed, and neither is anybody else's custom type.
    func testOnlyAnEmptyMessageOfAKnownTypeIsASignal() async throws {
        let (router, listener) = try await makeRouter()
        for message in [try inbound("hail.read/1", content: "words"), try inbound("hail/3", content: "hello"),
                        try inbound("someone.else/1"), try inbound(nil)] {
            await router.lxmfDelivery(try XCTUnwrap(message.packed), method: .direct)
        }
        try await settle()
        let (signals, messages) = await MainActor.run { (listener.signals.count, listener.messages.count) }
        XCTAssertEqual(signals, 0)
        XCTAssertEqual(messages, 4)
    }

    func testWithNoPrefixesSetEverythingIsAMessage() async throws {
        let (router, listener) = try await makeRouter(prefixes: [])
        await router.lxmfDelivery(try XCTUnwrap(inbound("hail.typing/1").packed), method: .direct)
        try await settle()
        let messages = await listener.messages.count
        XCTAssertEqual(messages, 1)
    }

    /// An ordinary message from somebody not heard from yet is kept, marked
    /// unverified. A signal has nowhere to be marked, so it is dropped.
    func testASignalWhoseSenderCannotBeCheckedIsDropped() async throws {
        let (router, listener) = try await makeRouter(knowsPeer: false)
        let accepted = await router.lxmfDelivery(try XCTUnwrap(inbound("hail.read/1").packed), method: .direct)
        XCTAssertFalse(accepted)
        try await settle()
        let signals = await listener.signals.count
        XCTAssertEqual(signals, 0)
        let conversations = try await router.database.getConversations()
        XCTAssertTrue(conversations.isEmpty)
    }

    func testARepeatedSignalIsHandedOverOnce() async throws {
        let (router, listener) = try await makeRouter()
        let packed = try XCTUnwrap(inbound("hail.read/1").packed)
        await router.lxmfDelivery(packed, method: .opportunistic)
        await router.lxmfDelivery(packed, method: .opportunistic)
        try await settle()
        let signals = await listener.signals.count
        XCTAssertEqual(signals, 1)
    }

    // MARK: Outbound

    private func connect(_ router: LXMRouter) async throws -> Wire {
        let transport = ReticulumTransport()
        let wire = Wire()
        try await transport.addInterface(wire)
        await router.setTransport(transport)
        return wire
    }

    func testASignalGoesAsOnePacketAndIsNotKept() async throws {
        let (router, _) = try await makeRouter()
        let wire = try await connect(router)
        // A receipt for as many messages as Hail ever puts in one.
        let receipt = LXMessage(destinationHash: peerAddress, sourceIdentity: me, content: Data(), title: Data(),
                                fields: [0xFB: "hail.read/1", 0xFC: Data(repeating: 7, count: 12 * 16)],
                                desiredMethod: .opportunistic)
        try await router.sendSignal(receipt)

        let sent = await wire.sent
        XCTAssertEqual(sent.count, 1)
        XCTAssertLessThanOrEqual(sent[0].count, 500, "Reticulum's MTU")
        let queued = await router.outboundPumpState.queued
        XCTAssertEqual(queued, 0)
        let conversations = try await router.database.getConversations()
        XCTAssertTrue(conversations.isEmpty)
    }

    func testASignalTooBigForOnePacketIsRefused() async throws {
        let (router, _) = try await makeRouter()
        let wire = try await connect(router)
        let big = LXMessage(destinationHash: peerAddress, sourceIdentity: me, content: Data(), title: Data(),
                            fields: [0xFB: "hail.read/1", 0xFC: Data(repeating: 7, count: 400)],
                            desiredMethod: .opportunistic)
        do {
            try await router.sendSignal(big)
            XCTFail("sent more than a packet holds")
        } catch {}
        let sent = await wire.sent.count
        XCTAssertEqual(sent, 0)
    }

    // MARK: read_at

    func testReadingAConversationReturnsEachMessageOnce() async throws {
        let (router, _) = try await makeRouter()
        let database = await router.database
        for index in 1 ... 3 {
            var message = try inbound(nil, content: "m\(index)", at: Double(index))
            message.incoming = true
            try await database.saveMessage(message)
        }
        let when = Date(timeIntervalSince1970: 1_000)
        let first = try await database.markIncomingRead(conversation: peerAddress, at: when, limit: 2)
        XCTAssertEqual(first.map(\.timestamp), [3, 2], "newest first, and no more than asked for")
        let again = try await database.markIncomingRead(conversation: peerAddress, at: when, limit: 2)
        XCTAssertTrue(again.isEmpty, "the one past the limit was marked too")
    }

    func testIdsWithAPrefixEndWhereTheNextPrefixStarts() {
        XCTAssertEqual(LXMFDatabase.end(ofPrefix: Data([1, 2])), Data([1, 3]))
        XCTAssertEqual(LXMFDatabase.end(ofPrefix: Data([1, 255])), Data([2]))
        let last = LXMFDatabase.end(ofPrefix: Data([255, 255]))
        XCTAssertTrue(Data(repeating: 255, count: 32).lexicographicallyPrecedes(last))
    }

    func testAReceiptMarksOnlyWhatWasSentToTheReader() async throws {
        let (router, _) = try await makeRouter()
        let database = await router.database
        func sent(to address: Data, _ words: String) async throws -> LXMessage {
            var message = LXMessage(destinationHash: address, sourceIdentity: me, content: Data(words.utf8),
                                    title: Data(), fields: nil, desiredMethod: .direct)
            _ = try message.pack()
            message.state = .sent
            try await database.saveMessage(message)
            return message
        }
        let theirs = try await sent(to: peerAddress, "to them")
        let another = try await sent(to: Data(repeating: 9, count: 16), "to somebody else")
        let when = Date(timeIntervalSince1970: 2_000)
        let names = [theirs, another].map { Data($0.hash.prefix(16)) } + [Data(repeating: 0, count: 16)]

        let changed = try await database.markOutgoingRead(prefixes: names, recipient: peerAddress, at: when)
        XCTAssertEqual(changed.map(\.messageId), [theirs.hash])
        let untouched = try await database.getMessageRecord(id: another.hash)
        XCTAssertNil(untouched?.readAt)

        // The first time it was read stands, and the router saving its own copy
        // of the message again does not forget it.
        let later = try await database.markOutgoingRead(prefixes: names, recipient: peerAddress, at: Date())
        XCTAssertTrue(later.isEmpty)
        try await database.saveMessage(theirs)
        let kept = try await database.getMessageRecord(id: theirs.hash)
        XCTAssertEqual(kept?.readAt, 2_000)
    }
}
