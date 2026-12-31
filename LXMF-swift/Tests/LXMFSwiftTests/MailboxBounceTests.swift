// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  MailboxBounceTests.swift
//  LXMFSwiftTests
//
//  A mailbox with no path, and a recipient who keeps announcing and can't be
//  linked to (#387). See port-deviations.md, "A message handed to a mailbox
//  nobody can reach rests before it goes direct again".
//

import XCTest
@testable import LXMFSwift
@testable import ReticulumSwift

final class MailboxBounceTests: XCTestCase {

    /// Reads connected. Takes every packet and answers none, or takes nothing.
    private actor Wire: NetworkInterface {
        let id: String
        let config: InterfaceConfig
        nonisolated var state: InterfaceState { .connected }
        private let dead: Bool
        private(set) var linkRequests = 0
        init(id: String, dead: Bool) {
            self.id = id
            self.dead = dead
            config = InterfaceConfig(id: id, name: id, type: .tcp, enabled: true, mode: .full,
                                     host: "127.0.0.1", port: 0)
        }
        func connect() async throws {}
        func disconnect() async {}
        func setDelegate(_ delegate: any InterfaceDelegate) async {}
        func send(_ data: Data) async throws {
            if (try? Packet(from: data))?.header.packetType == .linkRequest { linkRequests += 1 }
            if dead { throw InterfaceError.sendFailed(underlying: "peers are not connected") }
        }
    }

    @MainActor
    private final class Reports: LXMRouterDelegate, @unchecked Sendable {
        let start = Date()
        var deferrals: [(at: TimeInterval, reason: String, retryIn: TimeInterval)] = []
        func router(_ router: LXMRouter, didDeferDelivery message: LXMessage, attempt: Int,
                    of maxAttempts: Int, retryIn: TimeInterval, reason: String) {
            deferrals.append((Date().timeIntervalSince(start), reason, retryIn))
        }
        func handOffs() -> [TimeInterval] {
            deferrals.filter { $0.reason == LXMRouter.HANDED_TO_PROPAGATION }.map(\.at)
        }
    }

    private let mailbox = Identity()
    private let peer = Identity()
    private var announced: UInt8 = 0
    private var address: Data { Destination.hash(identity: peer, appName: "lxmf", aspects: ["delivery"]) }
    private var node: Data { Destination.hash(identity: mailbox, appName: "lxmf", aspects: ["propagation"]) }

    private func announce(_ destination: Data, _ identity: Identity, over wire: String,
                          on transport: ReticulumTransport) async {
        announced += 1
        let blob = Data((0..<5).map { _ in UInt8.random(in: 0...255) }) + Data([0, 0, 0, 0, announced])
        await transport.getPathTable().record(entry: PathEntry(
            destinationHash: destination, publicKeys: identity.publicKeys, interfaceId: wire, hopCount: 1,
            randomBlob: blob))
    }

    /// A message that may use the mailbox, no path to the mailbox, and a
    /// recipient whose route goes over the first of two connections.
    private func makeRouter(dead: Bool) async throws -> (LXMRouter, ReticulumTransport, Wire, Reports, Data) {
        let dbPath = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-bounce-\(UUID().uuidString).db").path
        addTeardownBlock { try? FileManager.default.removeItem(atPath: dbPath) }
        let router = try await LXMRouter(identity: Identity(), databasePath: dbPath)
        let transport = ReticulumTransport()
        let first = Wire(id: "first", dead: dead)
        try await transport.addInterface(first)
        try await transport.addInterface(Wire(id: "second", dead: false))
        await router.setTransport(transport)
        let reports = await Reports()
        await router.setDelegate(reports)
        await router.setOutboundPropagationNode(node)
        await router.setPropagationFallback(true)
        await announce(address, peer, over: "first", on: transport)
        var message = LXMessage(destinationHash: address, sourceIdentity: Identity(), content: Data("hi".utf8),
                                title: Data(), fields: nil, desiredMethod: .direct)
        try await router.handleOutbound(&message)
        return (router, transport, first, reports, message.hash)
    }

    /// Announcements keep coming, as they did on the iPad, for `seconds`.
    private func run(_ seconds: Double, dead: Bool) async throws -> (handOffs: [TimeInterval], log: [String]) {
        let (router, transport, wire, reports, hash) = try await makeRouter(dead: dead)
        let end = Date().addingTimeInterval(seconds)
        while Date() < end {
            await announce(address, peer, over: "first", on: transport)
            try await Task.sleep(nanoseconds: 1_000_000_000)
        }
        let queued = await router.pendingOutbound.map(\.hash)
        XCTAssertEqual(queued, [hash], "Still waiting, not failed")
        let log = await reports.deferrals.map { String(format: "%5.1f  %@ (%.0f s)", $0.at, $0.reason, $0.retryIn) }
        print("BOUNCE dead=\(dead) dials=\(await wire.linkRequests)\n" + log.joined(separator: "\n"))
        return (await reports.handOffs(), log)
    }

    func testTheWaitGrowsWhenTheConnectionRefuses() async throws {
        let handOffs = try await run(40, dead: true).handOffs
        XCTAssertEqual(handOffs.count, 2, "At about 1 and 16 s, and next at 46. Every 15 s would be three")
    }

    func testTheWaitGrowsWhenNobodyAnswers() async throws {
        let log = try await run(20, dead: false).log
        XCTAssertFalse(log.contains { $0.contains("failed moments ago") },
                       "It rests as mailbox mail, not as a direct message looked at every 15 s")
    }

    /// Two refusals and the message is handed over; it is now resting.
    private func resting() async throws -> (LXMRouter, ReticulumTransport, Data) {
        let (router, transport, _, _, hash) = try await makeRouter(dead: true)
        let rests = await eventually(40) {
            await announce(address, peer, over: "first", on: transport)
            return await router.directRests[hash] != nil
        }
        XCTAssertTrue(rests)
        let method = await router.pendingOutbound.first?.method
        XCTAssertEqual(method, .propagated)
        return (router, transport, hash)
    }

    private func eventually(_ seconds: Double, _ check: () async -> Bool) async -> Bool {
        let end = Date().addingTimeInterval(seconds)
        while Date() < end {
            if await check() { return true }
            try? await Task.sleep(nanoseconds: 100_000_000)
        }
        return await check()
    }

    /// #387: named after it has had 15 s to answer, and not before.
    func testASilentMailboxIsNamedAfterItsWait() async throws {
        let (router, _, _, reports, _) = try await makeRouter(dead: true)
        let named = await eventually(70) {
            await reports.deferrals.contains { $0.reason == LXMRouter.WAITING_FOR_MAILBOX }
        }
        XCTAssertTrue(named)
        let said = await reports.deferrals
        let handed = said.first { $0.reason == LXMRouter.HANDED_TO_PROPAGATION }?.at ?? 0
        let at = said.first { $0.reason == LXMRouter.WAITING_FOR_MAILBOX }?.at ?? 0
        XCTAssertGreaterThanOrEqual(at - handed, LXMRouter.PATH_REQUEST_WAIT - 1)
        await router.connectionCameUp()
        await router.processOutbound()
        try await Task.sleep(nanoseconds: 500_000_000)
        let last = await reports.deferrals.last?.reason
        XCTAssertNotEqual(last, LXMRouter.WAITING_FOR_MAILBOX, "A new connection: it may answer over that")
    }

    func testItGoesToTheMailboxAsSoonAsThatHasAPath() async throws {
        let (router, transport, hash) = try await resting()
        await announce(node, mailbox, over: "second", on: transport)
        let dialled = await eventually(5) { await router.propagationLinks[node] != nil }
        XCTAssertTrue(dialled, "Without waiting for the rest to end")
        let message = await router.pendingOutbound.first { $0.hash == hash }
        XCTAssertEqual(message?.method, .propagated)
    }

    func testANewConnectionAllowsOneTryAndTheWaitGoesOnGrowing() async throws {
        let (router, transport, hash) = try await resting()
        let first = await router.directRests[hash]?.wait
        XCTAssertEqual(first, LXMRouter.PATH_REQUEST_WAIT)
        await router.connectionCameUp()
        let grew = await eventually(25) {
            await announce(address, peer, over: "first", on: transport)
            return await router.directRests[hash]?.wait == LXMRouter.PATH_REQUEST_WAIT * 2
        }
        XCTAssertTrue(grew)
    }

    /// Something else reached them: go now, and start over.
    func testAnythingDeliveredToThemEndsTheRest() async throws {
        let (router, _, hash) = try await resting()
        await router.peerProvedReachable(address)
        let rest = await router.directRests[hash]
        XCTAssertNil(rest)
    }

    func testItsOwnReceiptForgetsTheRest() async throws {
        let (router, _, hash) = try await resting()
        await router.handleDeliveryProofReceived(messageHash: hash)
        let rest = await router.directRests[hash]
        XCTAssertNil(rest)
    }
}
