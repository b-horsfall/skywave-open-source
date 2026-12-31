// Copyright (c) 2026 Horsfall Labs LLC All rights reserved.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  DependableDeliveryTests.swift
//  LXMFSwiftTests
//
//  What is queued is sent, whatever else is in the queue: a row that cannot be
//  read (Hail #297), a proof the app closed on (#298), somebody who does not
//  answer (#299). And a mailbox's price is paid once (#300), and a message is
//  filed no later than it arrived (#302).
//

import XCTest
import SQLite3
@testable import LXMFSwift
@testable import ReticulumSwift

final class DependableDeliveryTests: XCTestCase {

    /// Accepts every packet and answers none, noting when each came.
    private actor SilentHub: NetworkInterface {
        let id = "hub"
        let config = InterfaceConfig(id: "hub", name: "hub", type: .tcp, enabled: true, mode: .full,
                                     host: "127.0.0.1", port: 0)
        nonisolated var state: InterfaceState { .connected }
        private(set) var packets: [(at: Date, packet: Packet)] = []
        /// Runs before a send returns, like an answer that beats it back.
        private var answer: (@Sendable () async -> Void)?
        func answer(with work: @escaping @Sendable () async -> Void) { answer = work }
        func connect() async throws {}
        func disconnect() async {}
        func send(_ data: Data) async throws {
            if let packet = try? Packet(from: data) { packets.append((Date(), packet)) }
            await answer?()
        }
        func setDelegate(_ delegate: any InterfaceDelegate) async {}
        func dials(to destination: Data? = nil) -> [Date] {
            packets.filter {
                $0.packet.header.packetType == .linkRequest
                    && (destination == nil || $0.packet.destination == destination)
            }.map(\.at)
        }
    }

    @MainActor
    private final class Inbox: LXMRouterDelegate, @unchecked Sendable {
        var received: [LXMessage] = []
        func router(_ router: LXMRouter, didReceiveMessage message: LXMessage) { received.append(message) }
    }

    private var dbPath: String!
    private let me = Identity()

    override func setUp() {
        super.setUp()
        dbPath = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-dependable-\(UUID().uuidString).db").path
    }

    override func tearDown() {
        try? FileManager.default.removeItem(atPath: dbPath)
        super.tearDown()
    }

    private func address(_ identity: Identity, aspect: String = "delivery") -> Data {
        Destination.hash(identity: identity, appName: "lxmf", aspects: [aspect])
    }

    private func makeRouter(carrier: Bool = true) async throws -> (LXMRouter, ReticulumTransport, SilentHub) {
        let router = try await LXMRouter(identity: me, databasePath: dbPath, carrierAvailable: carrier)
        let transport = ReticulumTransport()
        let hub = SilentHub()
        try await transport.addInterface(hub)
        await router.setTransport(transport)
        return (router, transport, hub)
    }

    private func remember(_ peer: Identity, on transport: ReticulumTransport) async {
        await transport.getPathTable().record(entry: PathEntry(
            destinationHash: address(peer), publicKeys: peer.publicKeys, interfaceId: "hub",
            hopCount: 1, randomBlob: Data((0..<10).map { _ in UInt8.random(in: 0...255) })))
    }

    private func message(_ body: String, to peer: Identity, age: TimeInterval = 0,
                         method: LXDeliveryMethod = .direct) -> LXMessage {
        var message = LXMessage(destinationHash: address(peer), sourceIdentity: me, content: Data(body.utf8),
                                title: Data(), fields: nil, desiredMethod: method)
        if age > 0 { message.timestamp = Date().timeIntervalSince1970 - age }
        return message
    }

    /// A message in the database as it stands after the app has closed.
    @discardableResult
    private func store(_ body: String, _ state: LXMessageState, age: TimeInterval = 0) async throws -> LXMessage {
        var message = message(body, to: Identity(), age: age)
        _ = try message.pack()
        message.state = state
        try await LXMFDatabase(path: dbPath).saveMessage(message)
        return message
    }

    private func execute(_ sql: String) throws {
        var db: OpaquePointer?
        defer { sqlite3_close(db) }
        XCTAssertEqual(sqlite3_open(dbPath, &db), SQLITE_OK)
        sqlite3_busy_timeout(db, 5_000)
        XCTAssertEqual(sqlite3_exec(db, sql, nil, nil, nil), SQLITE_OK, String(cString: sqlite3_errmsg(db)))
    }

    private func hex(_ data: Data) -> String { "x'" + data.map { String(format: "%02x", $0) }.joined() + "'" }

    private func eventually(within seconds: Double = 5, _ condition: () async throws -> Bool) async throws -> Bool {
        for _ in 0..<Int(seconds * 50) {
            if try await condition() { return true }
            try await Task.sleep(nanoseconds: 20_000_000)
        }
        return false
    }

    // MARK: - A row that cannot be read (#297)

    func testOneUnreadableMessageDoesNotEmptyTheQueue() async throws {
        for state in [LXMessageState.outbound, .failed] {
            let first = try await store("first", state, age: 30)
            let bad = try await store("bad", state, age: 20)
            let odd = try await store("odd", state, age: 15)
            let last = try await store("last", state, age: 10)
            try execute("UPDATE messages SET packed_lxmf = x'00' WHERE message_id = \(hex(bad.hash))")
            try execute("UPDATE messages SET timestamp = 'soon' WHERE message_id = \(hex(odd.hash))")

            let database = try LXMFDatabase(path: dbPath)
            let loaded = try await state == .outbound ? database.loadPendingOutbound() : database.loadFailedOutbound()
            XCTAssertEqual(Set(loaded.map(\.hash)), [first.hash, last.hash], "\(state)")
        }
        let (router, _, _) = try await makeRouter(carrier: false)
        let queued = await router.pendingOutbound.count
        XCTAssertEqual(queued, 2)
    }

    // MARK: - Closed after a send that failed

    /// What earlier builds left behind: a try that failed was stored as
    /// `.sending`, and after a relaunch nothing looked at it again.
    func testMessagesAlreadyStrandedAreSentOrFailed() async throws {
        let recent = try await store("this morning", .sending, age: 3600)
        let old = try await store("last week", .sending, age: 7 * 24 * 3600)
        let theirs = try await store("from them", .sending, age: 60)
        try execute("UPDATE messages SET incoming = 1 WHERE message_id = \(hex(theirs.hash))")
        try execute("UPDATE messages SET delivery_attempts = 99")

        let (router, _, _) = try await makeRouter(carrier: false)
        let queued = await router.pendingOutbound
        XCTAssertEqual(queued.map(\.hash), [recent.hash])
        XCTAssertEqual(queued.first?.deliveryAttempts, LXMRouter.MAX_DELIVERY_ATTEMPTS - 1, "it gets one more try")
        let states = try await [savedState(recent.hash), savedState(old.hash), savedState(theirs.hash)]
        XCTAssertEqual(states, [.outbound, .failed, .sending])
    }

    // MARK: - Closed before the proof came (#298)

    func testAMessageSentWithoutProofGoesAgainAfterARelaunch() async throws {
        let peer = Identity()
        var sent = message("did you get this?", to: peer, method: .opportunistic)
        do {
            let (router, transport, _) = try await makeRouter()
            await remember(peer, on: transport)
            try await router.handleOutbound(&sent)
            let hash = sent.hash
            let left = try await eventually { try await router.database.getMessage(id: hash)?.state == .sent }
            XCTAssertTrue(left)
            await router.shutdown()
        }
        let (relaunched, _, _) = try await makeRouter(carrier: false)
        let queued = await relaunched.pendingOutbound
        XCTAssertEqual(queued.map(\.hash), [sent.hash], "the same message, so a recipient who has it drops the copy")
        XCTAssertEqual(queued.first?.packed, sent.packed)
        XCTAssertEqual(queued.first?.deliveryAttempts, 1, "within the same budget")
        let state = try await relaunched.database.getMessage(id: sent.hash)?.state
        XCTAssertEqual(state, .outbound)
    }

    func testOnlyWhatIsOwedAProofGoesAgain() async throws {
        let database = try LXMFDatabase(path: dbPath)
        let owed = try await store("owed", .outbound, age: 60)
        let delivered = try await store("delivered", .outbound, age: 50)
        let mailed = try await store("in a mailbox", .outbound, age: 40)
        let old = try await store("two days ago", .outbound, age: 2 * 24 * 3600)
        try await store("sent by the other device", .sent, age: 30)
        for hash in [owed.hash, delivered.hash, mailed.hash, old.hash] {
            try await database.markAwaitingProof(id: hash, state: .sent, attempts: LXMRouter.MAX_DELIVERY_ATTEMPTS)
        }
        try await database.updateMessageState(id: delivered.hash, state: .delivered)
        try await database.markInMailbox(id: mailed.hash)
        // A send that finishes writing after its proof came does not undo it.
        try await database.markAwaitingProof(id: delivered.hash, state: .sent, attempts: 1)

        let (router, _, _) = try await makeRouter(carrier: false)
        let queued = await router.pendingOutbound
        XCTAssertEqual(queued.map(\.hash), [owed.hash])
        XCTAssertEqual(queued.first?.deliveryAttempts, LXMRouter.MAX_DELIVERY_ATTEMPTS - 1, "it gets one more try")
    }

    /// The same while the app stays open, for a message sent without a link.
    func testASinglePacketWithNoProofGoesAgainUntilItsProofComes() async throws {
        let peer = Identity()
        let (router, transport, _) = try await makeRouter()
        await remember(peer, on: transport)
        var sent = message("hello", to: peer, method: .opportunistic)
        try await router.handleOutbound(&sent)
        let hash = sent.hash
        let left = try await eventually { try await router.database.getMessage(id: hash)?.state == .sent }
        XCTAssertTrue(left)
        let token = await router.awaitingLinkProof[hash]?.token
        await router.linkPacketTimedOut(messageHash: hash, token: try XCTUnwrap(token, "nothing waits for its proof"))
        let queued = await router.pendingOutbound.map(\.hash)
        XCTAssertEqual(queued, [hash])

        // A proof that was only slow ends it.
        await router.handleDeliveryProofReceived(messageHash: hash)
        let gone = try await eventually { await router.pendingOutbound.isEmpty }
        XCTAssertTrue(gone)
        let state = try await router.database.getMessage(id: hash)?.state
        XCTAssertEqual(state, .delivered)
    }

    // MARK: - Delivered stays Delivered

    /// The row as the app reads it once it has been closed and opened again.
    private func savedState(_ hash: Data) async throws -> LXMessageState? {
        try await LXMFDatabase(path: dbPath).getMessage(id: hash)?.state
    }

    func testAProofThatBeatsTheSendIsNotOverwritten() async throws {
        let peer = Identity()
        let (router, transport, hub) = try await makeRouter()
        await remember(peer, on: transport)
        var sent = message("hello", to: peer, method: .opportunistic)
        _ = try sent.pack()
        let hash = sent.hash
        await hub.answer { await router.handleDeliveryProofReceived(messageHash: hash) }
        try await router.handleOutbound(&sent)
        let left = try await eventually {
            let queued = await router.pendingOutbound.count, packets = await hub.packets.count
            return queued == 0 && packets > 0
        }
        XCTAssertTrue(left)
        try await Task.sleep(nanoseconds: 300_000_000)   // the write that follows the send
        let state = try await savedState(hash)
        XCTAssertEqual(state, .delivered)
        await router.shutdown()
    }

    func testAMailboxTakingAMessageAlreadyDeliveredDoesNotMakeItSent() async throws {
        let one = try await store("hello", .outbound)
        let (router, _, _) = try await makeRouter(carrier: false)
        await router.handleDeliveryProofReceived(messageHash: one.hash)
        await router.handlePropagationAccepted(messageHash: one.hash)
        let state = try await savedState(one.hash)
        XCTAssertEqual(state, .delivered)
        await router.shutdown()
    }

    func testNoLaterWriteUndoesDelivered() async throws {
        for later in [LXMessageState.outbound, .sending, .sent, .failed, .cancelled, .rejected] {
            var one = try await store("\(later)", .delivered)
            let database = try LXMFDatabase(path: dbPath)
            try await database.updateMessageState(id: one.hash, state: later)
            var state = try await savedState(one.hash)
            XCTAssertEqual(state, .delivered, "a state write, \(later)")
            one.state = later
            try await database.saveMessage(one)
            state = try await savedState(one.hash)
            XCTAssertEqual(state, .delivered, "a full save, \(later)")
        }
        // Everything short of Delivered still moves, and forward to it.
        let moving = try await store("moving", .outbound)
        for next in [LXMessageState.sent, .outbound, .failed, .delivered] {
            try await LXMFDatabase(path: dbPath).updateMessageState(id: moving.hash, state: next)
            let state = try await savedState(moving.hash)
            XCTAssertEqual(state, next)
        }
    }

    // MARK: - Somebody who does not answer (#299)

    func testSomebodyWhoDoesNotAnswerHoldsUpNobodyElse() async throws {
        let silent = Identity(), other = Identity(), later = Identity()
        let (router, transport, hub) = try await makeRouter(carrier: false)
        for peer in [silent, other, later] { await remember(peer, on: transport) }
        var first = message("anyone there?", to: silent), second = message("hello", to: other)
        try await router.handleOutbound(&first)
        try await router.handleOutbound(&second)
        await router.setCarrierAvailable(true)

        // Each dial waits about 12 s for an answer that does not come.
        let both = try await eventually { await hub.dials().count == 2 }
        XCTAssertTrue(both, "the second waited for the first to give up")

        // Written while both are waiting.
        var third = message("just now", to: later)
        try await router.handleOutbound(&third)
        let prompt = try await eventually(within: 3) { await hub.dials(to: address(later)).count == 1 }
        XCTAssertTrue(prompt, "a new message waited for somebody else")
        await router.shutdown()
    }

    func testOnlyAFewAreTriedAtOnce() async throws {
        let peers = (0..<(LXMRouter.MAX_PARALLEL_PEERS + 2)).map { _ in Identity() }
        let (router, transport, hub) = try await makeRouter(carrier: false)
        for peer in peers {
            await remember(peer, on: transport)
            var one = message("a", to: peer), two = message("b", to: peer)
            try await router.handleOutbound(&one)
            try await router.handleOutbound(&two)
        }
        await router.setCarrierAvailable(true)
        _ = try await eventually { await hub.dials().count >= LXMRouter.MAX_PARALLEL_PEERS }
        try await Task.sleep(nanoseconds: 2_500_000_000)   // long enough for two more passes
        let dials = await hub.dials().count
        XCTAssertEqual(dials, LXMRouter.MAX_PARALLEL_PEERS)
        for peer in peers {
            let toOne = await hub.dials(to: address(peer)).count
            XCTAssertLessThanOrEqual(toOne, 1, "two dials to one person at once")
        }
        await router.shutdown()
    }

    // MARK: - A mailbox's price (#300)

    /// Each try used to encrypt and stamp the message again, so a mailbox that
    /// did not answer was paid eight times over.
    func testARetryToAMailboxDoesNotPayAgain() async throws {
        let node = Identity(), peer = Identity()
        let (router, transport, _) = try await makeRouter()
        // No path to the mailbox, so each try ends right after the stamp.
        await remember(peer, on: transport)
        await router.setOutboundPropagationNode(address(node, aspect: "propagation"))
        await router.setPropagationStampCost(4)
        var mail = message("by mail", to: peer, method: .propagated)
        _ = try mail.pack()

        do { try await router.sendPropagated(&mail); XCTFail("nothing answers") } catch {}
        let first = await router.mailboxCopies.map(\.data)
        XCTAssertEqual(first.count, 1)
        do { try await router.sendPropagated(&mail); XCTFail("nothing answers") } catch {}
        let second = await router.mailboxCopies.map(\.data)
        XCTAssertEqual(second, first)

        await router.handlePropagationAccepted(messageHash: mail.hash)
        let after = await router.mailboxCopies.count
        XCTAssertEqual(after, 0)
    }

    // MARK: - Dates (#302)

    private func deliver(_ body: String, from sender: Identity, dated: Double, to router: LXMRouter) async throws -> Data {
        var message = LXMessage(destinationHash: address(me), sourceIdentity: sender, content: Data(body.utf8),
                                title: Data(), fields: nil, desiredMethod: .direct)
        message.timestamp = dated
        let packed = try message.pack()
        let accepted = await router.lxmfDelivery(packed, method: .direct)
        XCTAssertTrue(accepted, body)
        return message.hash
    }

    func testAMessageIsFiledNoLaterThanItArrived() async throws {
        let sender = Identity()
        let (router, _, _) = try await makeRouter()
        await router.registerIdentity(sender)
        let inbox = await Inbox()
        await router.setDelegate(inbox)
        let start = Date().timeIntervalSince1970

        let past = try await deliver("yesterday", from: sender, dated: start - 86_400, to: router)
        for dated in [start + 10 * 365 * 86_400, .infinity, -.infinity, .nan, -5] {
            let hash = try await deliver("dated \(dated)", from: sender, dated: dated, to: router)
            let record = try await router.database.getMessageRecord(id: hash)
            let filed = try XCTUnwrap(record?.timestamp)
            XCTAssertTrue(filed >= start && filed <= Date().timeIntervalSince1970, "\(dated) filed at \(filed)")
            let loaded = try await router.database.getMessage(id: hash)
            XCTAssertEqual(loaded?.timestamp, filed)
            XCTAssertEqual(loaded?.hash, hash, "the hash is over what the sender wrote")
        }
        let last = try await deliver("the newest", from: sender, dated: Date().timeIntervalSince1970, to: router)

        let order = try await router.database.getMessageRecords(forConversation: address(sender)).map(\.messageId)
        XCTAssertEqual(order.first, last, "newest first")
        XCTAssertEqual(order.last, past, "an honest date is kept")
        let summary = try await router.database.getConversations().first
        XCTAssertEqual(summary?.lastMessagePreview, "the newest")
        let told = try await eventually { await inbox.received.count == 7 }
        XCTAssertTrue(told)
        let latest = await inbox.received.map(\.timestamp).max() ?? .infinity
        XCTAssertLessThanOrEqual(latest, Date().timeIntervalSince1970, "the app is handed the same date")
    }

    /// Messages already stuck from an earlier build come unstuck.
    func testMessagesAlreadyFiledInTheFutureAreCorrected() async throws {
        let sender = Identity()
        let future = try await {
            let (router, _, _) = try await makeRouter()
            await router.registerIdentity(sender)
            let future = try await deliver("from the future", from: sender, dated: 1_700_000_000, to: router)
            _ = try await deliver("today", from: sender, dated: Date().timeIntervalSince1970, to: router)
            await router.shutdown()
            return future
        }()
        try execute("UPDATE messages SET timestamp = 9e9 WHERE message_id = \(hex(future))")
        try execute("UPDATE conversations SET last_message_timestamp = 9e9, last_message_preview = 'from the future'")
        try execute("DELETE FROM grdb_migrations WHERE identifier = 'v12_received_dates_not_in_future'")

        let database = try LXMFDatabase(path: dbPath)
        let order = try await database.getMessageRecords(forConversation: address(sender))
        XCTAssertEqual(order.last?.messageId, future)
        XCTAssertEqual(order.last?.timestamp, order.last?.createdAt)
        let summary = try await database.getConversations().first
        XCTAssertEqual(summary?.lastMessagePreview, "today")
        XCTAssertEqual(summary?.lastMessageTimestamp, order.first?.timestamp)
    }
}
