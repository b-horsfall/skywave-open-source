// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  UnansweredOfferTests.swift
//  LXMFSwiftTests
//
//  A recipient with no room for a transfer says nothing, and the sender keeps
//  the message waiting. See port-deviations.md, "An offer nobody answers is
//  not an attempt".
//

import XCTest
@testable import LXMFSwift
@testable import ReticulumSwift

private extension LXMRouter {
    func use(_ budget: InboundTransferBudget) { inboundTransferBudget = budget }
    /// Stand in for a transfer under way: out of the queue, with its row saved.
    func beginTransfer(_ resource: Data, of hash: Data, attempts: Int) async throws {
        guard var message = pendingOutbound.first(where: { $0.hash == hash }) else { return XCTFail("Not queued") }
        message.deliveryAttempts = attempts
        try await database.saveMessage(message)
        pendingOutbound.removeAll { $0.hash == hash }
        pendingResourceDeliveries[resource] = hash
    }
}

/// One end of a wire between two transports in this process.
private actor WireEnd: NetworkInterface {
    nonisolated let id: String
    nonisolated let config: InterfaceConfig
    nonisolated var state: InterfaceState { .connected }
    private var far: (ReticulumTransport, String)?
    init(_ id: String) {
        self.id = id
        config = InterfaceConfig(id: id, name: id, type: .tcp, enabled: true, mode: .full, host: "", port: 0)
    }
    func join(_ transport: ReticulumTransport, _ name: String) { far = (transport, name) }
    func connect() async throws {}
    func disconnect() async {}
    func setDelegate(_ delegate: any InterfaceDelegate) async {}
    func send(_ data: Data) async throws {
        guard let far, let packet = try? Packet(from: data) else { return }
        Task { await far.0.receive(packet: packet, from: far.1) }
    }
}

final class UnansweredOfferTests: XCTestCase {

    @MainActor
    private final class Reports: LXMRouterDelegate, @unchecked Sendable {
        var waits: [TimeInterval] = []
        var handedOver = 0
        var failed: [Data] = []
        var received: [Data] = []
        func router(_ router: LXMRouter, didDeferDelivery message: LXMessage, attempt: Int,
                    of maxAttempts: Int, retryIn: TimeInterval, reason: String) {
            if reason == LXMRouter.WAITING_FOR_ANSWER { waits.append(retryIn) }
            if reason == LXMRouter.HANDED_TO_PROPAGATION { handedOver += 1 }
        }
        func router(_ router: LXMRouter, didFailMessage message: LXMessage, reason: LXMFError) {
            failed.append(message.hash)
        }
        func router(_ router: LXMRouter, didReceiveMessage message: LXMessage) { received.append(message.hash) }
    }

    private let me = Identity()
    private let peer = Identity()
    private var address: Data { Destination.hash(identity: peer, appName: "lxmf", aspects: ["delivery"]) }

    private func makeRouter(_ identity: Identity, carrier: Bool) async throws -> (LXMRouter, Reports) {
        let path = FileManager.default.temporaryDirectory.appendingPathComponent("offer-\(UUID().uuidString).db").path
        addTeardownBlock { try? FileManager.default.removeItem(atPath: path) }
        let router = try await LXMRouter(identity: identity, databasePath: path, carrierAvailable: carrier)
        let reports = await Reports()
        await router.setDelegate(reports)
        return (router, reports)
    }

    private func queue(_ size: Int, on router: LXMRouter) async throws -> LXMessage {
        var message = LXMessage(destinationHash: address, sourceIdentity: me,
                                content: Data((0..<size).map { _ in UInt8.random(in: 0...255) }),
                                title: Data(), fields: nil, desiredMethod: .direct)
        try await router.handleOutbound(&message)
        return message
    }

    private func offer(_ message: LXMessage, on router: LXMRouter, attempts: Int,
                       ends state: ResourceState = .failed, unanswered: Bool = true,
                       neverOffered: Bool = false) async throws {
        let resource = Data((0..<32).map { _ in UInt8.random(in: 0...255) })
        try await router.beginTransfer(resource, of: message.hash, attempts: attempts)
        await router.handleOutboundResourceFailed(resourceHash: resource, resourceState: state,
                                                  unanswered: unanswered, neverOffered: neverOffered)
    }

    /// Twenty offers, past the eight attempts that used to fail the message.
    func testSilenceSpendsNoAttemptAndTheWaitGrowsToItsCeiling() async throws {
        let (router, reports) = try await makeRouter(me, carrier: false)
        let message = try await queue(2_000, on: router)
        for _ in 0..<20 { try await offer(message, on: router, attempts: LXMRouter.MAX_DELIVERY_ATTEMPTS) }

        let pending = await router.pendingOutbound
        XCTAssertEqual(pending.map(\.hash), [message.hash])
        XCTAssertEqual(pending.first?.deliveryAttempts, LXMRouter.MAX_DELIVERY_ATTEMPTS - 1)
        let stored = try await router.database.getMessage(id: message.hash)
        XCTAssertEqual(stored?.deliveryAttempts, LXMRouter.MAX_DELIVERY_ATTEMPTS - 1, "A relaunch has the same budget left")
        try await Task.sleep(nanoseconds: 200_000_000)
        let waits = await reports.waits, failed = await reports.failed
        XCTAssertEqual(Array(waits.prefix(6)), [15, 30, 60, 120, 240, 300])
        XCTAssertEqual(waits.last, LXMRouter.MAX_OFFER_WAIT)
        XCTAssertEqual(failed, [])

        // A new connection ends the wait and starts the doubling over.
        await router.connectionCameUp()
        let due = await router.pendingOutbound.first?.nextDeliveryAttempt
        XCTAssertNil(due)
        let left = await router.offerWaits
        XCTAssertTrue(left.isEmpty)
    }

    /// A transfer that started and then died is an attempt, as before.
    func testATransferThatStartedStillCounts() async throws {
        let (router, _) = try await makeRouter(me, carrier: false)
        let message = try await queue(2_000, on: router)
        try await offer(message, on: router, attempts: 3, unanswered: false)
        let attempts = await router.pendingOutbound.first?.deliveryAttempts
        XCTAssertEqual(attempts, 3)
    }

    /// One that was still waiting for its turn on the link when it closed.
    func testATransferThatWasNeverOfferedDoesNotCount() async throws {
        let (router, reports) = try await makeRouter(me, carrier: false)
        let message = try await queue(2_000, on: router)
        for _ in 0..<12 {
            try await offer(message, on: router, attempts: LXMRouter.MAX_DELIVERY_ATTEMPTS,
                            unanswered: false, neverOffered: true)
        }
        let pending = await router.pendingOutbound
        XCTAssertEqual(pending.map(\.hash), [message.hash])
        XCTAssertEqual(pending.first?.deliveryAttempts, LXMRouter.MAX_DELIVERY_ATTEMPTS - 1)
        try await Task.sleep(nanoseconds: 200_000_000)
        let failed = await reports.failed
        XCTAssertEqual(failed, [])
    }

    func testARefusalStillEndsTheMessage() async throws {
        let (router, reports) = try await makeRouter(me, carrier: false)
        let message = try await queue(2_000, on: router)
        try await offer(message, on: router, attempts: 1)
        try await offer(message, on: router, attempts: 1, ends: .rejected, unanswered: false)
        let pending = await router.pendingOutbound, waits = await router.offerWaits
        XCTAssertTrue(pending.isEmpty)
        XCTAssertTrue(waits.isEmpty)
        try await Task.sleep(nanoseconds: 200_000_000)
        let failed = await reports.failed
        XCTAssertEqual(failed, [message.hash])
    }

    /// One that fits the mailbox goes there after the second silence. It used
    /// to go once its attempts were spent, which no longer happens.
    func testAMessageTheMailboxTakesIsHandedOverAfterTheSecondSilence() async throws {
        let (router, reports) = try await makeRouter(me, carrier: false)
        await router.setOutboundPropagationNode(Data(repeating: 0xAB, count: 16))
        await router.setPropagationFallback(true)
        let message = try await queue(2_000, on: router)
        try await offer(message, on: router, attempts: 1)
        var method = await router.pendingOutbound.first?.method
        XCTAssertEqual(method, .direct)
        try await offer(message, on: router, attempts: 1)
        method = await router.pendingOutbound.first?.method
        XCTAssertEqual(method, .propagated)
        try await Task.sleep(nanoseconds: 200_000_000)
        let handed = await reports.handedOver
        XCTAssertEqual(handed, 1)
    }

    /// The whole path, over a real link: the recipient is in the background
    /// and stays quiet, then the app is opened and the next offer arrives.
    func testAMessageTooBigForTheBackgroundArrivesOnceTheAppIsOpened() async throws {
        let (sender, sent) = try await makeRouter(me, carrier: true)
        let (receiver, got) = try await makeRouter(peer, carrier: true)
        let budget = InboundTransferBudget(maxTransferBytes: 1_000_000, maxTotalBytes: 2_000_000,
                                           maxBackgroundBytes: 50_000)
        budget.setForeground(false)
        await receiver.use(budget)
        let a = ReticulumTransport(), b = ReticulumTransport()
        let left = WireEnd("left"), right = WireEnd("right")
        await left.join(b, "right"); await right.join(a, "left")
        try await a.addInterface(left); try await b.addInterface(right)
        await sender.setTransport(a); await receiver.setTransport(b)
        try await receiver.registerDeliveryDestination(
            Destination(identity: peer, appName: "lxmf", aspects: ["delivery"]))
        await a.getPathTable().record(entry: PathEntry(
            destinationHash: address, publicKeys: peer.publicKeys, interfaceId: "left", hopCount: 1,
            randomBlob: Data(repeating: 1, count: 10)))

        let message = try await queue(120_000, on: sender)
        for _ in 0..<600 where await sent.waits.isEmpty { try await Task.sleep(nanoseconds: 100_000_000) }
        let waits = await sent.waits, early = await got.received
        XCTAssertEqual(waits, [LXMRouter.PATH_REQUEST_WAIT], "Offered, and nobody answered")
        XCTAssertEqual(early, [])

        budget.setForeground(true)
        for _ in 0..<1200 where await got.received.isEmpty { try await Task.sleep(nanoseconds: 100_000_000) }
        let arrived = await got.received
        XCTAssertEqual(arrived, [message.hash])
        for _ in 0..<50 where await !sender.offerWaits.isEmpty { try await Task.sleep(nanoseconds: 100_000_000) }
        let state = try await sender.database.getMessage(id: message.hash)?.state
        XCTAssertEqual(state, .delivered)
        let left2 = await sender.offerWaits
        XCTAssertTrue(left2.isEmpty)
        await sender.shutdown(); await receiver.shutdown()
    }
}
