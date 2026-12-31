// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  StaleRouteTests.swift
//  LXMFSwiftTests
//
//  Two departures from Python's delivery pass, both about a route that is
//  remembered and no longer works. See port-deviations.md, "A link that fails
//  is evidence the route is stale" and "An opportunistic message is sent
//  without a path".
//

import XCTest
@testable import LXMFSwift
@testable import ReticulumSwift

final class StaleRouteTests: XCTestCase {

    /// Accepts every packet and answers none, keeping what it was sent.
    private actor SilentHub: NetworkInterface {
        let id: String
        let config: InterfaceConfig
        nonisolated var state: InterfaceState { .connected }
        private(set) var sent: [Data] = []
        init(id: String = "hub") {
            self.id = id
            self.config = InterfaceConfig(id: id, name: id, type: .tcp, enabled: true, mode: .full,
                                          host: "127.0.0.1", port: 0)
        }
        func linkRequests() -> Int {
            sent.filter { (try? Packet(from: $0))?.header.packetType == .linkRequest }.count
        }
        func connect() async throws {}
        func disconnect() async {}
        func send(_ data: Data) async throws { sent.append(data) }
        func setDelegate(_ delegate: any InterfaceDelegate) async {}
    }

    @MainActor
    private final class Reports: LXMRouterDelegate, @unchecked Sendable {
        var deferrals: [(reason: String, retryIn: TimeInterval)] = []
        var failed: [Data] = []
        func router(_ router: LXMRouter, didDeferDelivery message: LXMessage, attempt: Int,
                    of maxAttempts: Int, retryIn: TimeInterval, reason: String) {
            deferrals.append((reason, retryIn))
        }
        func router(_ router: LXMRouter, didFailMessage message: LXMessage, reason: LXMFError) {
            failed.append(message.hash)
        }
    }

    private var dbPath: String!
    private let me = Identity()
    private let peer = Identity()
    private var announced: UInt8 = 0
    private var address: Data { Destination.hash(identity: peer, appName: "lxmf", aspects: ["delivery"]) }

    override func setUp() {
        super.setUp()
        dbPath = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-stale-route-\(UUID().uuidString).db").path
    }

    override func tearDown() {
        try? FileManager.default.removeItem(atPath: dbPath)
        super.tearDown()
    }

    private func makeRouter(carrier: Bool = true) async throws -> (LXMRouter, ReticulumTransport, SilentHub, Reports) {
        let router = try await LXMRouter(identity: me, databasePath: dbPath, carrierAvailable: carrier)
        let transport = ReticulumTransport()
        let hub = SilentHub()
        try await transport.addInterface(hub)
        await router.setTransport(transport)
        let reports = await Reports()
        await router.setDelegate(reports)
        return (router, transport, hub, reports)
    }

    /// Each announcement is newer than the last. The table refuses an older
    /// one, even in place of an expired route (#328).
    private func remember(on transport: ReticulumTransport) async {
        announced += 1
        let blob = Data((0..<5).map { _ in UInt8.random(in: 0...255) }) + Data([0, 0, 0, 0, announced])
        await transport.getPathTable().record(entry: PathEntry(
            destinationHash: address, publicKeys: peer.publicKeys, interfaceId: "hub", hopCount: 1,
            randomBlob: blob))
    }

    // MARK: A link that never comes up

    /// The case behind the bug: the route is remembered, the hub still answers
    /// path requests for it from its own table, and the peer is off. Every
    /// cycle ends in a link that never comes up. Seven attempts spent already;
    /// one more dial is the eighth, which used to fail the message.
    func testADialThatNeverConnectsIsNotAnAttemptAndTheMessageKeepsWaiting() async throws {
        let (router, transport, _, reports) = try await makeRouter(carrier: false)
        var message = LXMessage(destinationHash: address, sourceIdentity: me, content: Data("hi".utf8),
                                title: Data(), fields: nil, desiredMethod: .direct)
        try await router.handleOutbound(&message)
        await router.setAttemptsForTesting(LXMRouter.MAX_DELIVERY_ATTEMPTS - 1)
        await remember(on: transport)
        await router.setCarrierAvailable(true)
        await router.makeEverythingDueForTesting()

        await router.processOutboundWhenIdle()          // one real dial, about 12 s, nothing answers

        var pending = await router.pendingOutbound
        XCTAssertEqual(pending.map(\.hash), [message.hash], "Still waiting, not failed")
        XCTAssertEqual(pending.first?.deliveryAttempts, LXMRouter.MAX_DELIVERY_ATTEMPTS - 1,
                       "A dial that never connected says the route is stale; it did not test the peer")
        let waits = await reports.deferrals.filter { $0.reason == LXMRouter.WAITING_FOR_ROUTE }
        XCTAssertEqual(waits.first?.retryIn, LXMRouter.PATH_REQUEST_WAIT,
                       "And it is reported as waiting for a route, as the person would expect")

        // The next look is not an attempt either, whatever the hub answers.
        await remember(on: transport)
        await router.makeEverythingDueForTesting()
        await router.processOutboundWhenIdle()
        pending = await router.pendingOutbound
        XCTAssertEqual(pending.map(\.hash), [message.hash])
        let failed = await reports.failed
        XCTAssertEqual(failed, [], "It is the age limit that ends a wait, not eight dials")
    }

    // MARK: Handing off to the mailbox

    /// A direct message that asked for it goes to the propagation node once
    /// the first path request has found nothing (Day and iPad mini, 14 Dec).
    func testADirectMessageWithNoRouteIsHandedToThePropagationNode() async throws {
        let (router, _, _, reports) = try await makeRouter()
        await router.setOutboundPropagationNode(Data(repeating: 0xAB, count: 16))
        var message = LXMessage(destinationHash: address, sourceIdentity: me, content: Data("hi".utf8),
                                title: Data(), fields: nil, desiredMethod: .direct)
        message.tryPropagationOnFail = true
        try await router.handleOutbound(&message)

        await router.processOutboundWhenIdle()          // no path: asks for one and waits
        var pending = await router.pendingOutbound
        XCTAssertEqual(pending.first?.method, .direct, "The first path request gets its wait")

        // Still no path: handed off. A scheduled pass can be running at the
        // same moment and skip ours, so look a few times.
        for _ in 0..<20 where pending.first?.method != .propagated {
            await router.makeEverythingDueForTesting()
            await router.processOutboundWhenIdle()
            pending = await router.pendingOutbound
            try await Task.sleep(nanoseconds: 100_000_000)
        }
        XCTAssertEqual(pending.first?.method, .propagated)
        let handed = await reports.deferrals.filter { $0.reason == LXMRouter.HANDED_TO_PROPAGATION }
        XCTAssertEqual(handed.count, 1)
    }

    /// Without the flag (the person chose Direct) it keeps waiting direct.
    func testADirectOnlyMessageIsNotHandedOff() async throws {
        let (router, _, _, _) = try await makeRouter()
        await router.setOutboundPropagationNode(Data(repeating: 0xAB, count: 16))
        var message = LXMessage(destinationHash: address, sourceIdentity: me, content: Data("hi".utf8),
                                title: Data(), fields: nil, desiredMethod: .direct)
        try await router.handleOutbound(&message)
        await router.processOutboundWhenIdle()
        await router.makeEverythingDueForTesting()
        await router.processOutboundWhenIdle()
        let pending = await router.pendingOutbound
        XCTAssertEqual(pending.first?.method, .direct)
    }

    /// The review's case: a hub that keeps answering the path request for a dead
    /// peer, with several messages queued to it. A path must not end the wait,
    /// and the siblings must not dial in its place.
    func testAPathTheHubKeepsAnsweringWithDoesNotEndTheWaitAndSiblingsDoNotDial() async throws {
        let (router, transport, hub, reports) = try await makeRouter(carrier: false)
        var hashes: [Data] = []
        for body in ["a", "b", "c"] {
            var message = LXMessage(destinationHash: address, sourceIdentity: me, content: Data(body.utf8),
                                    title: Data(), fields: nil, desiredMethod: .direct)
            try await router.handleOutbound(&message)
            hashes.append(message.hash)
        }
        await remember(on: transport)
        await router.setCarrierAvailable(true)
        await router.processOutboundWhenIdle()          // one dial of about 12 s; the siblings are held

        var dials = await hub.linkRequests()
        XCTAssertEqual(dials, 1, "One dial for three messages to one peer")

        // The hub answers the path request, again and again.
        for _ in 0..<3 {
            await remember(on: transport)
            await router.processOutboundWhenIdle()
            // The pump's own pass may have had them in hand already.
            try await Task.sleep(nanoseconds: 100_000_000)
        }
        dials = await hub.linkRequests()
        XCTAssertEqual(dials, 1, "A path the hub hands back is not a reason to dial again before the wait is up")
        let pending = await router.pendingOutbound
        XCTAssertEqual(pending.count, 3)
        XCTAssertTrue(pending.allSatisfy { !$0.awaitingPath }, "Only the clock ends a stale-route wait")
        for message in pending {
            let due = await router.shouldAttemptDelivery(message)
            XCTAssertFalse(due, "with a path in the table")
        }
        let first = await reports.deferrals.first { $0.reason == LXMRouter.WAITING_FOR_ROUTE }
        XCTAssertEqual(first?.retryIn, LXMRouter.PATH_REQUEST_WAIT)
        let failed = await reports.failed
        XCTAssertEqual(failed, [])

        // A connection coming up is a new chance and ends the wait at once.
        await router.connectionCameUp()
        let after = await router.pendingOutbound
        XCTAssertTrue(after.allSatisfy { $0.nextDeliveryAttempt == nil })
        let waits = await router.staleRouteWaits
        XCTAssertTrue(waits.isEmpty, "And the doubling starts over")
    }

    /// Nothing left to send to the peer: the next message starts at 15 s.
    func testTheWaitIsForgottenWhenTheLastMessageToThePeerLeaves() async throws {
        let (router, transport, _, _) = try await makeRouter(carrier: false)
        var message = LXMessage(destinationHash: address, sourceIdentity: me, content: Data("a".utf8),
                                title: Data(), fields: nil, desiredMethod: .direct)
        try await router.handleOutbound(&message)
        await remember(on: transport)
        await router.setCarrierAvailable(true)
        await router.processOutboundWhenIdle()
        var waits = await router.staleRouteWaits
        XCTAssertEqual(waits[address], LXMRouter.PATH_REQUEST_WAIT)

        await router.cancelPending(message.hash)
        await router.processOutboundWhenIdle()
        waits = await router.staleRouteWaits
        XCTAssertTrue(waits.isEmpty)
    }

    // MARK: Opportunistic with no path

    /// Python takes the recipient's key from its recalled identity and lets the
    /// transport broadcast when there is no path. A path that has expired is
    /// not a forgotten key.
    func testAnOpportunisticMessageWithAnExpiredPathIsBroadcast() async throws {
        let (router, transport, hub, _) = try await makeRouter()
        await remember(on: transport)
        await transport.getPathTable().expirePath(destinationHash: address)
        let hasPath = await transport.getPathTable().hasPath(for: address)
        XCTAssertFalse(hasPath, "Precondition: there is no usable path")

        var message = LXMessage(destinationHash: address, sourceIdentity: me, content: Data("hi".utf8),
                                title: Data(), fields: nil, desiredMethod: .opportunistic)
        _ = try message.pack()
        try await router.sendOpportunistic(&message)

        let sent = await hub.sent
        XCTAssertEqual(sent.count, 1, "On every interface, as Python does")
        XCTAssertEqual(message.state, .sent)
    }

    /// Every interface gets it, as Python's broadcast does.
    func testTheBroadcastGoesOutOnEveryInterface() async throws {
        let (router, transport, hub, _) = try await makeRouter()
        let second = SilentHub(id: "second")
        try await transport.addInterface(second)
        await remember(on: transport)
        await transport.getPathTable().expirePath(destinationHash: address)
        var message = LXMessage(destinationHash: address, sourceIdentity: me, content: Data("hi".utf8),
                                title: Data(), fields: nil, desiredMethod: .opportunistic)
        _ = try message.pack()
        try await router.sendOpportunistic(&message)
        let one = await hub.sent.count
        let two = await second.sent.count
        XCTAssertEqual([one, two], [1, 1])
    }

    /// Nothing is known about the recipient at all: there is no key to encrypt
    /// to, in Python as here (`Identity.recall` returns None and no message can
    /// be built).
    func testAnOpportunisticMessageToAnUnknownRecipientStillThrows() async throws {
        let (router, _, hub, _) = try await makeRouter()
        var message = LXMessage(destinationHash: address, sourceIdentity: me, content: Data("hi".utf8),
                                title: Data(), fields: nil, desiredMethod: .opportunistic)
        _ = try message.pack()
        do {
            try await router.sendOpportunistic(&message)
            XCTFail("no key to encrypt to")
        } catch {
            guard case .noPath? = error as? LXMFError else { return XCTFail("\(error)") }
        }
        let sent = await hub.sent
        XCTAssertEqual(sent.count, 0)
    }
}

extension LXMRouter {
    func setAttemptsForTesting(_ attempts: Int) {
        for index in pendingOutbound.indices { pendingOutbound[index].deliveryAttempts = attempts }
    }
}
