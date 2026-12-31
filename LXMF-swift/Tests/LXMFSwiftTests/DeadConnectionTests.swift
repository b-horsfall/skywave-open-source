// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  DeadConnectionTests.swift
//  LXMFSwiftTests
//
//  A route whose own connection takes nothing, while another connection works.
//  See port-deviations.md, "A route whose interface will not send is dropped".
//

import XCTest
@testable import LXMFSwift
@testable import ReticulumSwift

final class DeadConnectionTests: XCTestCase {

    /// Every answer to a path request is an announcement, and stamping one keeps
    /// every core busy for minutes in a debug build.
    override func setUp() {
        super.setUp()
        Stamps.stampAnnounces = false
    }
    override func tearDown() {
        Stamps.stampAnnounces = true
        super.tearDown()
    }

    /// One end of a cable between two transports. Cut, it still reads
    /// connected and every send throws, as a Multipeer peer iOS has lost does.
    private actor Cable: NetworkInterface {
        let id: String
        let config: InterfaceConfig
        nonisolated var state: InterfaceState { .connected }
        private var cut = false
        private var far: ReticulumTransport?
        private var silent = false
        private var delay = 0.0
        private(set) var tried = 0
        private(set) var carried: [PacketType] = []

        init(id: String, bitrate: Int = 0) {
            self.id = id
            config = InterfaceConfig(id: id, name: id, type: .tcp, enabled: true, mode: .full,
                                     host: "127.0.0.1", port: 0, bitrate: bitrate)
        }
        func plug(into transport: ReticulumTransport?) { far = transport }
        func setCut(_ value: Bool) { cut = value }
        /// Takes every packet and delivers none, as a Multipeer peer that went
        /// to sleep does.
        func setSilent(_ value: Bool) { silent = value }
        func setDelay(_ seconds: Double) { delay = seconds }
        func connect() async throws {}
        func disconnect() async {}
        func setDelegate(_ delegate: any InterfaceDelegate) async {}
        func send(_ data: Data) async throws {
            tried += 1
            if cut { throw InterfaceError.sendFailed(underlying: "peers are not connected") }
            let packet = try Packet(from: data)
            carried.append(packet.header.packetType)
            guard let far, !silent else { return }
            let id = self.id, delay = self.delay
            Task {
                if delay > 0 { try? await Task.sleep(nanoseconds: UInt64(delay * 1e9)) }
                await far.receive(packet: packet, from: id)
            }
        }
    }

    /// This device, joined to a peer by a nearby cable and an internet one.
    private struct Pair {
        let router: LXMRouter
        let mine = ReticulumTransport()
        let theirs = ReticulumTransport()
        let nearby = Cable(id: "nearby"), internet = Cable(id: "internet")
        let peer: Destination

        var paths: PathTable { get async { await mine.getPathTable() } }

        func remember(over cable: String, _ destination: Destination? = nil, hops: UInt8 = 1, emitted: UInt8? = nil) async {
            let time = emitted.map { [0, 0, 0, 0, $0] } ?? (0..<5).map { _ in UInt8.random(in: 0...255) }
            let to = destination ?? peer
            await mine.getPathTable().record(entry: PathEntry(
                destinationHash: to.hash, publicKeys: to.identity!.publicKeys, interfaceId: cable, hopCount: hops,
                randomBlob: Data((0..<5).map { _ in UInt8.random(in: 0...255) } + time)))
        }

        func route(to destination: Destination? = nil) async -> String? {
            await mine.getPathTable().lookup(destinationHash: (destination ?? peer).hash)?.interfaceId
        }
    }

    private func makePair(aspect: String = "delivery", internet: Bool = true) async throws -> Pair {
        let dbPath = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-dead-connection-\(UUID().uuidString).db").path
        addTeardownBlock { try? FileManager.default.removeItem(atPath: dbPath) }
        let pair = Pair(router: try await LXMRouter(identity: Identity(), databasePath: dbPath),
                        peer: Destination(identity: Identity(), appName: "lxmf", aspects: [aspect]))
        for name in internet ? ["nearby", "internet"] : ["nearby"] {
            let far = Cable(id: name)
            let near = name == "nearby" ? pair.nearby : pair.internet
            await near.plug(into: pair.theirs)
            await far.plug(into: pair.mine)
            try await pair.mine.addInterface(near)
            try await pair.theirs.addInterface(far)
        }
        await pair.theirs.registerPathRequestHandler()
        await pair.theirs.registerDestination(pair.peer)
        await pair.router.setTransport(pair.mine)
        return pair
    }

    private func queue(_ method: LXDeliveryMethod, to address: Data, on pair: Pair, _ body: String = "hi",
                       fields: [UInt8: Any]? = nil) async throws -> Data {
        var message = LXMessage(destinationHash: address, sourceIdentity: Identity(), content: Data(body.utf8),
                                title: Data(), fields: fields, desiredMethod: method)
        try await pair.router.handleOutbound(&message)
        return message.hash
    }

    private func eventually(_ seconds: Double = 5, _ check: () async -> Bool) async -> Bool {
        for _ in 0..<Int(seconds * 20) {
            if await check() { return true }
            try? await Task.sleep(nanoseconds: 50_000_000)
        }
        return await check()
    }

    // MARK: The case from the phone

    /// The nearby connection is dead and the internet works: the message goes
    /// over the internet, on the answer to the path request, and the failed try
    /// is not counted.
    func testADirectMessageLeavesADeadConnectionForOneThatWorks() async throws {
        let pair = try await makePair()
        await pair.remember(over: "nearby")
        await pair.nearby.setCut(true)
        let hash = try await queue(.direct, to: pair.peer.hash, on: pair)

        let sent = await eventually(12) {
            await pair.router.processOutbound()
            return await !pair.router.pendingOutbound.contains { $0.hash == hash }
        }
        XCTAssertTrue(sent, "It left")
        let route = await pair.route()
        XCTAssertEqual(route, "internet")
        let carried = await pair.internet.carried
        XCTAssertTrue(carried.contains(.linkRequest))
    }

    func testATryThatNeverLeftIsNotCounted() async throws {
        let pair = try await makePair()
        await pair.internet.plug(into: nil)          // up, and nobody answers there
        await pair.remember(over: "nearby")
        await pair.nearby.setCut(true)
        let hash = try await queue(.direct, to: pair.peer.hash, on: pair)

        let dropped = await eventually {
            await pair.router.processOutbound()
            return await pair.route() == nil
        }
        XCTAssertTrue(dropped)
        let message = await pair.router.pendingOutbound.first { $0.hash == hash }
        XCTAssertEqual(message?.deliveryAttempts, 0)
        XCTAssertEqual(message?.awaitingPath, true, "The answer ends the wait")
    }

    // MARK: A connection that is only briefly down

    /// Nothing else is up to ask through, so the route is kept, and works again
    /// as soon as its connection does.
    func testTheOnlyConnectionKeepsItsRoute() async throws {
        let pair = try await makePair(internet: false)
        await pair.remember(over: "nearby")
        await pair.nearby.setCut(true)
        let hash = try await queue(.direct, to: pair.peer.hash, on: pair)
        let tried = await eventually {
            await pair.router.processOutbound()
            let waiting = await pair.router.pendingOutbound.first { $0.hash == hash }?.nextDeliveryAttempt != nil
            return await pair.nearby.tried > 0 && waiting
        }
        XCTAssertTrue(tried)
        let route = await pair.route()
        XCTAssertEqual(route, "nearby")

        await pair.nearby.setCut(false)
        await pair.router.connectionCameUp()
        let sent = await eventually(12) {
            await pair.router.processOutbound()
            return await !pair.router.pendingOutbound.contains { $0.hash == hash }
        }
        XCTAssertTrue(sent)
    }

    /// The link was open and the send on it failed. The text was stored as being
    /// sent, so if Hail was closed then, a relaunch never tried it again.
    func testATryThatFailedOnAnOpenLinkIsStoredAsWaiting() async throws {
        let pair = try await makePair(internet: false)
        await pair.remember(over: "nearby")
        _ = try await queue(.direct, to: pair.peer.hash, on: pair)
        let opened = await eventually {
            await pair.router.processOutbound()
            let left = await pair.router.pendingOutbound.isEmpty
            return await pair.router.deliveryLinks[pair.peer.hash]?.state == .active && left
        }
        XCTAssertTrue(opened)
        await pair.nearby.setCut(true)
        let hash = try await queue(.direct, to: pair.peer.hash, on: pair, "again")
        let tried = await eventually {
            await pair.router.pendingOutbound.first { $0.hash == hash }?.nextDeliveryAttempt != nil
        }
        XCTAssertTrue(tried)
        await pair.router.persistPendingState()
        let state = await pair.router.pendingOutbound.first { $0.hash == hash }?.state
        XCTAssertEqual(state, .outbound)
        // What a relaunch puts in its queue.
        let waiting = try await pair.router.database.loadPendingOutbound().map(\.hash)
        XCTAssertTrue(waiting.contains(hash))
    }

    /// With the internet up but no way to the peer there, the peer coming back
    /// nearby is found by the next path request.
    func testAPeerOnlyReachableNearbyIsFoundAgainWhenItReturns() async throws {
        let pair = try await makePair()
        await pair.internet.plug(into: nil)
        await pair.remember(over: "nearby")
        await pair.nearby.setCut(true)
        let hash = try await queue(.direct, to: pair.peer.hash, on: pair)
        let dropped = await eventually {
            await pair.router.processOutbound()
            return await pair.route() == nil
        }
        XCTAssertTrue(dropped)

        await pair.nearby.setCut(false)
        await pair.mine.requestPath(for: pair.peer.hash)
        let sent = await eventually(12) {
            await pair.router.processOutbound()
            return await !pair.router.pendingOutbound.contains { $0.hash == hash }
        }
        XCTAssertTrue(sent)
        let route = await pair.route()
        XCTAssertEqual(route, "nearby")
    }

    // MARK: An open link on a connection that died

    func testAnOpenLinkThatWillNotSendIsReplaced() async throws {
        let pair = try await makePair()
        await pair.remember(over: "nearby")
        let first = try await queue(.direct, to: pair.peer.hash, on: pair)
        let sent = await eventually(12) {
            await pair.router.processOutbound()
            return await !pair.router.pendingOutbound.contains { $0.hash == first }
        }
        XCTAssertTrue(sent)
        let opened = await pair.router.deliveryLinks[pair.peer.hash]
        let link = try XCTUnwrap(opened)

        await pair.nearby.setCut(true)
        await link._setLastInboundForTesting(Date().addingTimeInterval(-60))
        let second = try await queue(.direct, to: pair.peer.hash, on: pair, "again")
        let resent = await eventually(15) {
            await pair.router.processOutbound()
            return await !pair.router.pendingOutbound.contains { $0.hash == second }
        }
        XCTAssertTrue(resent)
        let state = await link.state
        XCTAssertTrue(state.isTerminal)
        let route = await pair.route()
        XCTAssertEqual(route, "internet")
    }

    /// One failed packet on a link that is carrying traffic ends nothing.
    func testALinkHeardFromMomentsAgoSurvivesAFailedSend() async throws {
        let pair = try await makePair()
        await pair.remember(over: "nearby")
        let first = try await queue(.direct, to: pair.peer.hash, on: pair)
        _ = await eventually(12) {
            await pair.router.processOutbound()
            return await !pair.router.pendingOutbound.contains { $0.hash == first }
        }
        let opened = await pair.router.deliveryLinks[pair.peer.hash]
        let link = try XCTUnwrap(opened)
        await link._setLastInboundForTesting(Date())
        await pair.mine.linkWouldNotSend(link)
        let state = await link.state
        XCTAssertEqual(state, .active)
        let route = await pair.route()
        XCTAssertEqual(route, "nearby")
    }

    // MARK: The other two ways to send

    func testASinglePacketMessageLeavesADeadConnection() async throws {
        let pair = try await makePair()
        await pair.remember(over: "nearby")
        await pair.nearby.setCut(true)
        let hash = try await queue(.opportunistic, to: pair.peer.hash, on: pair)
        let sent = await eventually(12) {
            await pair.router.processOutbound()
            return await !pair.router.pendingOutbound.contains { $0.hash == hash }
        }
        XCTAssertTrue(sent)
        let carried = await pair.internet.carried
        XCTAssertTrue(carried.contains(.data))
    }

    func testAMailboxMessageLeavesADeadConnection() async throws {
        let pair = try await makePair(aspect: "propagation")
        let recipient = Destination(identity: Identity(), appName: "lxmf", aspects: ["delivery"])
        await pair.router.setOutboundPropagationNode(pair.peer.hash)
        await pair.remember(over: "nearby")
        await pair.remember(over: "internet", recipient)
        await pair.nearby.setCut(true)
        _ = try await queue(.propagated, to: recipient.hash, on: pair)

        let dialled = await eventually(20) {
            Task { await pair.router.processOutbound() }
            return await pair.internet.carried.contains(.linkRequest)
        }
        XCTAssertTrue(dialled, "The mailbox is dialled over the internet")
        let route = await pair.route()
        XCTAssertEqual(route, "internet")
    }

    /// A mailbox that never answers has a stale route too.
    func testAMailboxLinkThatNeverComesUpDropsItsRoute() async throws {
        let pair = try await makePair(aspect: "propagation")
        await pair.nearby.plug(into: nil)
        await pair.internet.plug(into: nil)
        await pair.remember(over: "nearby")
        let router = pair.router, node = pair.peer.hash, mine = pair.mine
        let dial = Task { try await router.getOrEstablishPropagationLink(to: node, transport: mine) }
        let waiting = await eventually { await router.propagationLinks[node] != nil }
        XCTAssertTrue(waiting)
        await router.propagationLinks[node]?.close()
        do { _ = try await dial.value; XCTFail("it never came up") } catch {}
        let route = await pair.route()
        XCTAssertNil(route)
        let left = await router.propagationLinks[node]
        XCTAssertNil(left)
    }

    // MARK: A connection that takes packets and delivers none (#380)

    private final class Log: @unchecked Sendable {
        private let lock = NSLock()
        private var kept: [String] = []
        func add(_ line: String) { lock.withLock { kept.append(line) } }
        var routes: [String] { lock.withLock { kept.filter { $0.hasPrefix("[ROUTE]") } } }
    }

    /// The mailbox is there to be used, and the other connection comes first.
    private func leavesASilentConnection(relay: Bool) async throws {
        let pair = try await makePair()
        if relay { await pair.mine.setTransportEnabled(true) }
        let log = Log()
        await pair.mine.setOnDiagnostic { log.add($0) }
        await pair.router.setOutboundPropagationNode(Data(repeating: 0xAB, count: 16))
        await pair.router.setPropagationFallback(true)
        await pair.remember(over: "nearby")
        await pair.nearby.setSilent(true)
        let hash = try await queue(.direct, to: pair.peer.hash, on: pair)

        var method: LXDeliveryMethod?
        let sent = await eventually(30) {
            await pair.router.processOutbound()
            guard let waiting = await pair.router.pendingOutbound.first(where: { $0.hash == hash }) else { return true }
            method = waiting.method
            return method == .propagated
        }
        XCTAssertTrue(sent)
        XCTAssertEqual(method, .direct, "It left direct, without the mailbox")
        let carried = await pair.internet.carried
        XCTAssertTrue(carried.contains(.linkRequest))
        let route = await pair.route()
        XCTAssertEqual(route, "internet")

        XCTAssertTrue(log.routes.contains { $0.contains("link request") && $0.contains("on nearby") }, "\(log.routes)")
        XCTAssertTrue(log.routes.contains { $0.contains("no answer on nearby") }, "\(log.routes)")
        XCTAssertTrue(log.routes.contains { $0.contains("direct send") && $0.contains("on internet") }, "\(log.routes)")
    }

    func testASilentConnectionIsLeftForOneThatWorksBeforeTheMailbox() async throws {
        try await leavesASilentConnection(relay: false)
    }

    func testARelayLeavesASilentConnectionToo() async throws {
        try await leavesASilentConnection(relay: true)
    }

    /// Nobody answers on the other connection either. A hub handing back the
    /// route that just failed earns no second dial, and one wait later the
    /// message is the mailbox's, with the one queued behind it.
    func testWithNoNewRouteTheMailboxGetsItAfterOneWait() async throws {
        let pair = try await makePair()
        await pair.internet.plug(into: nil)
        await pair.router.setOutboundPropagationNode(Data(repeating: 0xAB, count: 16))
        await pair.router.setPropagationFallback(true)
        await pair.remember(over: "nearby", emitted: 1)
        await pair.nearby.setSilent(true)
        _ = try await queue(.direct, to: pair.peer.hash, on: pair)
        _ = try await queue(.direct, to: pair.peer.hash, on: pair, "again")

        let failed = await eventually(20) {
            await pair.router.processOutbound()
            return await pair.route() == nil
        }
        XCTAssertTrue(failed)
        await pair.remember(over: "nearby", hops: 2, emitted: 1)
        let waitingSince = Date()
        for _ in 0..<10 {
            await pair.router.processOutbound()
            try await Task.sleep(nanoseconds: 100_000_000)
        }
        var pending = await pair.router.pendingOutbound
        XCTAssertEqual(pending.map(\.method), [.direct, .direct], "Still looking for another way")

        let handed = await eventually(25) {
            await pair.router.processOutbound()
            pending = await pair.router.pendingOutbound
            return pending.allSatisfy { $0.method == .propagated }
        }
        XCTAssertTrue(handed)
        XCTAssertLessThan(Date().timeIntervalSince(waitingSince), LXMRouter.PATH_REQUEST_WAIT + 5)
        let dials = await pair.nearby.carried.filter { $0 == .linkRequest }.count
        XCTAssertEqual(dials, 1)
    }

    /// The next position of a location share waits where the text beside it
    /// goes to the mailbox: mail there wakes the other phone with an alert.
    func testThePositionOfAShareNeverGoesToTheMailbox() async throws {
        let pair = try await makePair()
        await pair.router.setOutboundPropagationNode(Data(repeating: 0xAB, count: 16))
        await pair.router.setPropagationFallback(true)
        let position = try await queue(.direct, to: pair.peer.hash, on: pair, "Location: 1.00000, 2.00000",
                                       fields: [LXMFConstants.FIELD_CUSTOM_TYPE: LXMessage.positionUpdateType])
        let text = try await queue(.direct, to: pair.peer.hash, on: pair)
        let handed = await pair.router.handToPropagation(of: text)
        XCTAssertTrue(handed)
        for afterFailure in [false, true] {
            let went = await pair.router.handToPropagation(of: position, afterFailure: afterFailure)
            XCTAssertFalse(went)
        }
        let waiting = await pair.router.pendingOutbound.first { $0.hash == position }
        XCTAssertEqual(waiting?.method, .direct)
    }

    /// The server answers first, with a route that is dead too. The peer's own
    /// answer, over Bluetooth, comes in while that one is being dialled.
    private func aServerAnswersFirst(bluetoothWorks: Bool) async throws -> (LXDeliveryMethod?, bluetooth: Int, internet: Int) {
        let pair = try await makePair()
        let near = Cable(id: "bluetooth"), far = Cable(id: "bluetooth")
        await near.setSilent(true)
        await near.plug(into: pair.theirs)
        await far.plug(into: pair.mine)
        try await pair.mine.addInterface(near)
        try await pair.theirs.addInterface(far)
        await pair.router.setOutboundPropagationNode(Data(repeating: 0xAB, count: 16))
        await pair.router.setPropagationFallback(true)
        await pair.nearby.setSilent(true)
        await pair.internet.setSilent(true)
        await pair.remember(over: "nearby")
        let hash = try await queue(.direct, to: pair.peer.hash, on: pair)

        let dropped = await eventually(20) {
            await pair.router.processOutbound()
            return await pair.route() == nil
        }
        XCTAssertTrue(dropped)
        await pair.remember(over: "internet", hops: 2, emitted: 1)
        let pump = Task {
            while !Task.isCancelled {
                await pair.router.processOutbound()
                try? await Task.sleep(nanoseconds: 50_000_000)
            }
        }
        defer { pump.cancel() }
        let dialled = await eventually { await pair.internet.carried.contains(.linkRequest) }
        XCTAssertTrue(dialled, "The server's route is tried")
        await near.setSilent(!bluetoothWorks)
        await pair.remember(over: "bluetooth", emitted: 2)
        let route = await pair.route()
        XCTAssertEqual(route, "bluetooth")

        var method: LXDeliveryMethod?
        let settled = await eventually(60) {
            guard let waiting = await pair.router.pendingOutbound.first(where: { $0.hash == hash }) else { return true }
            method = waiting.method
            return method == .propagated
        }
        XCTAssertTrue(settled)
        let requests = { (cable: Cable) in await cable.carried.filter { $0 == .linkRequest }.count }
        return (method, await requests(near), await requests(pair.internet))
    }

    func testAServersDeadRouteDoesNotHideThePeersOwnAnswer() async throws {
        let (method, bluetooth, _) = try await aServerAnswersFirst(bluetoothWorks: true)
        XCTAssertEqual(method, .direct, "It left direct, without the mailbox")
        XCTAssertEqual(bluetooth, 1)
    }

    /// Each connection is dialled once, then it is the mailbox.
    func testWithEveryConnectionSilentEachIsTriedOnce() async throws {
        let (method, bluetooth, internet) = try await aServerAnswersFirst(bluetoothWorks: false)
        XCTAssertEqual(method, .propagated)
        XCTAssertEqual(bluetooth, 1)
        XCTAssertEqual(internet, 1)
    }

    // MARK: Nothing else connected

    /// This device on one connection that swallows the first dial, with the
    /// mailbox to fall back on. `during` runs while that dial waits, `after`
    /// once it has failed. Returns how the message ended, how many times the
    /// peer was dialled, and how long it all took from the failed dial.
    private func onlyConnection(relay: Bool = false,
                                during: (Pair) async -> Void = { _ in },
                                after: (Pair) async -> Void = { _ in }) async throws
        -> (method: LXDeliveryMethod?, dials: Int, wait: TimeInterval) {
        let pair = try await makePair(internet: false)
        if relay { await pair.mine.setTransportEnabled(true) }
        await pair.router.setOutboundPropagationNode(Data(repeating: 0xAB, count: 16))
        await pair.router.setPropagationFallback(true)
        await pair.remember(over: "nearby", emitted: 1)
        await pair.nearby.setSilent(true)
        let hash = try await queue(.direct, to: pair.peer.hash, on: pair)
        let pump = Task {
            while !Task.isCancelled {
                await pair.router.processOutbound()
                try? await Task.sleep(nanoseconds: 50_000_000)
            }
        }
        defer { pump.cancel() }
        let dialled = await eventually { await pair.nearby.carried.contains(.linkRequest) }
        XCTAssertTrue(dialled)
        await during(pair)
        let failed = await eventually(20) { await pair.router.staleRouteWaits[pair.peer.hash] != nil }
        XCTAssertTrue(failed)
        let since = Date()
        await after(pair)

        var method: LXDeliveryMethod?
        let settled = await eventually(30) {
            guard let waiting = await pair.router.pendingOutbound.first(where: { $0.hash == hash }) else { return true }
            method = waiting.method
            return method == .propagated
        }
        XCTAssertTrue(settled)
        return (method, await pair.nearby.carried.filter { $0 == .linkRequest }.count, Date().timeIntervalSince(since))
    }

    /// The peer is off: one short wait, no second dial, then the mailbox.
    func testTheOnlyConnectionGoingSilentIsTheMailboxAfterAShortWait() async throws {
        let (method, dials, wait) = try await onlyConnection()
        XCTAssertEqual(method, .propagated)
        XCTAssertEqual(dials, 1)
        XCTAssertGreaterThan(wait, 4)
        XCTAssertLessThan(wait, 8)
    }

    /// A relay keeps the unanswered route. Its own old route is not a new one.
    func testARelayDoesNotTakeItsOldRouteForANewOne() async throws {
        let (method, dials, wait) = try await onlyConnection(relay: true)
        XCTAssertEqual(method, .propagated)
        XCTAssertEqual(dials, 1)
        XCTAssertLessThan(wait, 8)
    }

    /// The server hands the dead route back: the same announce, not a newer one.
    func testARepeatedDeadRouteIsNotDialledAgain() async throws {
        let (method, dials, _) = try await onlyConnection(after: { pair in
            await pair.remember(over: "nearby", hops: 3, emitted: 1)
            let route = await pair.route()
            XCTAssertEqual(route, "nearby", "The table took it")
        })
        XCTAssertEqual(method, .propagated)
        XCTAssertEqual(dials, 1)
    }

    /// The working route comes in seconds after the dead one failed.
    func testANewerRouteAfterTheDialIsTriedBeforeTheMailbox() async throws {
        let (method, dials, _) = try await onlyConnection(after: { pair in
            try? await Task.sleep(nanoseconds: 2_000_000_000)
            await pair.nearby.setSilent(false)
            await pair.remember(over: "nearby", hops: 3, emitted: 2)
        })
        XCTAssertEqual(method, .direct, "It left direct, without the mailbox")
        XCTAssertEqual(dials, 2)
    }

    /// The working route comes in while the dead one is being dialled.
    func testANewerRouteDuringTheDialIsTriedBeforeTheMailbox() async throws {
        let (method, dials, _) = try await onlyConnection(during: { pair in
            await pair.nearby.setSilent(false)
            await pair.remember(over: "nearby", hops: 3, emitted: 2)
        })
        XCTAssertEqual(method, .direct, "It left direct, without the mailbox")
        XCTAssertEqual(dials, 2)
    }

    /// One more dial, not one for every announce.
    func testANewerRouteThatIsDeadTooIsTheMailbox() async throws {
        let (method, dials, _) = try await onlyConnection(after: { pair in
            await pair.remember(over: "nearby", emitted: 2)
        })
        XCTAssertEqual(method, .propagated)
        XCTAssertEqual(dials, 2)
    }

    // MARK: With the mailbox in reach

    /// A pair whose mailbox has a route over the internet cable.
    private func makePairWithMailbox(reachable: Bool = true) async throws -> Pair {
        let pair = try await makePair()
        let mailbox = Destination(identity: Identity(), appName: "lxmf", aspects: ["propagation"])
        await pair.router.setOutboundPropagationNode(mailbox.hash)
        await pair.router.setPropagationFallback(true)
        if reachable { await pair.remember(over: "internet", mailbox) }
        return pair
    }

    /// Runs the queue until the message has left direct or is the mailbox's.
    private func settle(_ hash: Data, on pair: Pair, within limit: Double = 40) async -> (method: LXDeliveryMethod?, took: TimeInterval) {
        let since = Date()
        var method: LXDeliveryMethod? = .direct
        let settled = await eventually(limit) {
            await pair.router.processOutbound()
            let waiting = await pair.router.pendingOutbound.first(where: { $0.hash == hash })
            if waiting?.method == .propagated { method = .propagated; return true }
            guard waiting == nil else { return false }
            // Out of the queue is not there yet: it waits for its proof, or is
            // on its way back.
            guard await !pair.router.inFlightHashes.contains(hash) else { return false }
            return await !pair.router.pendingOutbound.contains { $0.hash == hash }
        }
        XCTAssertTrue(settled)
        return (method, Date().timeIntervalSince(since))
    }

    private func linkRequests(_ cable: Cable) async -> Int { await cable.carried.filter { $0 == .linkRequest }.count }

    /// Someone has just closed Hail (Day to Night, 25 Dec 2026). Their Nearby
    /// link takes packets and says nothing, and the server answers with a route
    /// of 16 hops that is dead too. That was 116 s.
    func testAPersonWhoClosedHailIsTheMailboxesWithinFifteenSeconds() async throws {
        let pair = try await makePairWithMailbox()
        await pair.nearby.setSilent(true)
        await pair.internet.setSilent(true)
        await pair.remember(over: "nearby", emitted: 2)
        let hash = try await queue(.direct, to: pair.peer.hash, on: pair)
        let server = Task {
            while await pair.route() != nil { try? await Task.sleep(nanoseconds: 50_000_000) }
            await pair.remember(over: "internet", hops: 16, emitted: 1)
        }
        let (method, took) = await settle(hash, on: pair)
        await server.value
        XCTAssertEqual(method, .propagated)
        XCTAssertLessThan(took, 13)
        let dials = await (linkRequests(pair.nearby), linkRequests(pair.internet))
        XCTAssertEqual(dials.0, 1)
        XCTAssertEqual(dials.1, 1)
    }

    /// The same with no other route offered: that was 35 s. A connection that
    /// comes up during the wait does not start it over.
    func testWithNoOtherRouteTheMailboxGetsItInTenSeconds() async throws {
        let pair = try await makePairWithMailbox()
        await pair.nearby.setSilent(true)
        await pair.internet.setSilent(true)
        await pair.remember(over: "nearby")
        let hash = try await queue(.direct, to: pair.peer.hash, on: pair)
        let bluetooth = Task {
            try? await Task.sleep(nanoseconds: 8_000_000_000)
            await pair.router.connectionCameUp()
        }
        let (method, took) = await settle(hash, on: pair)
        await bluetooth.value
        XCTAssertEqual(method, .propagated)
        XCTAssertLessThan(took, 13)
    }

    /// The link was open already, from the message before.
    func testAnOpenLinkToAPersonWhoClosedHailIsTheMailboxInTenSeconds() async throws {
        let pair = try await makePairWithMailbox()
        await pair.remember(over: "nearby")
        let first = try await queue(.direct, to: pair.peer.hash, on: pair)
        let opened = await eventually {
            await pair.router.processOutbound()
            return await pair.router.deliveryLinks[pair.peer.hash]?.state == .active
        }
        XCTAssertTrue(opened)
        await pair.router.cancelPending(first)
        await pair.nearby.setSilent(true)
        await pair.internet.setSilent(true)
        let hash = try await queue(.direct, to: pair.peer.hash, on: pair, "again")
        let (method, took) = await settle(hash, on: pair)
        XCTAssertEqual(method, .propagated)
        XCTAssertLessThan(took, 13)
    }

    /// They only lost Nearby: the internet is found first, and it goes direct.
    func testAPersonStillReachableOverTheInternetGetsItDirect() async throws {
        let pair = try await makePairWithMailbox()
        await pair.nearby.setSilent(true)
        await pair.remember(over: "nearby")
        let hash = try await queue(.direct, to: pair.peer.hash, on: pair)
        let sent = await eventually(15) {
            await pair.router.processOutbound()
            return await pair.router.pendingOutbound.first(where: { $0.hash == hash }) == nil
        }
        XCTAssertTrue(sent, "It left direct")
        let dials = await linkRequests(pair.internet)
        XCTAssertEqual(dials, 1)
    }

    /// Far away and slow, but there: seven seconds is still direct.
    func testSomeoneFarAwayHasTheWholeTimeToAnswer() async throws {
        let pair = try await makePairWithMailbox()
        await pair.internet.setDelay(7)
        await pair.remember(over: "internet", hops: 5)
        let hash = try await queue(.direct, to: pair.peer.hash, on: pair)
        let sent = await eventually(15) {
            await pair.router.processOutbound()
            return await pair.router.pendingOutbound.first(where: { $0.hash == hash }) == nil
        }
        XCTAssertTrue(sent, "It left direct")
    }

    /// With the mailbox out of reach, or over a radio, a dial takes its time.
    func testTheTimeIsShortOnlyWithTheMailboxInReachAndNoRadio() async throws {
        func time(_ pair: Pair, hops: Int) async throws -> TimeInterval {
            var message = LXMessage(destinationHash: pair.peer.hash, sourceIdentity: Identity(), content: Data("hi".utf8),
                                    title: Data(), fields: nil, desiredMethod: .direct)
            _ = try message.pack()
            return await pair.router.dialTime(for: message, hops: hops, budget: 102)
        }
        let inReach = try await makePairWithMailbox()
        await inReach.remember(over: "nearby")
        let near = try await time(inReach, hops: 1), far = try await time(inReach, hops: 16)
        XCTAssertEqual(near, LXMRouter.QUICK_DIAL, accuracy: 0.5)
        XCTAssertEqual(far, LXMRouter.DIRECT_TIME, accuracy: 0.5)

        let outOfReach = try await makePairWithMailbox(reachable: false)
        await outOfReach.remember(over: "nearby")
        let full = try await time(outOfReach, hops: 1)
        XCTAssertEqual(full, 102)

        let withRadio = try await makePairWithMailbox()
        try await withRadio.mine.addInterface(Cable(id: "radio", bitrate: 3_125))
        await withRadio.remember(over: "radio")
        let overRadio = try await time(withRadio, hops: 1)
        XCTAssertEqual(overRadio, 102)
    }

    /// A radio that is connected beside a server makes the search longer, by
    /// what its answer takes, and still leaves the mailbox within 15 seconds.
    func testAConnectedRadioAddsOnlyWhatItsAnswerTakes() async throws {
        for (bitrate, extra) in [(1_070, 3.7), (3_125, 1.3), (100_000, 0)] {
            let pair = try await makePairWithMailbox()
            try await pair.mine.addInterface(Cable(id: "radio", bitrate: bitrate))
            await pair.remember(over: "nearby")
            var message = LXMessage(destinationHash: pair.peer.hash, sourceIdentity: Identity(), content: Data("hi".utf8),
                                    title: Data(), fields: nil, desiredMethod: .direct)
            _ = try message.pack()
            let found = await pair.router.directTimeLeft(for: message)
            XCTAssertEqual(try XCTUnwrap(found), LXMRouter.DIRECT_TIME + extra, accuracy: 0.2, "\(bitrate) bit/s")
        }
    }
}
