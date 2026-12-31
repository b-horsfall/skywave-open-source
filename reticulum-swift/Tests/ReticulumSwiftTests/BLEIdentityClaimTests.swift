// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Horsfall Labs LLC

import XCTest
@testable import ReticulumSwift

/// A link whose traffic the test scripts by hand.
private final class FakeLink: BLEPeerConnection, @unchecked Sendable {
    let address: String
    let mtu = 185
    let identity: Data? = nil
    let receivedFragments: AsyncStream<Data>
    private let continuation: AsyncStream<Data>.Continuation
    private let lock = NSLock()
    private var _closed = false
    private var _sent: [Data] = []
    private let remoteIdentity: Data?
    private let read = PendingReply<Data>()

    /// `remoteIdentity` nil: the identity read is never answered.
    init(_ address: String, remoteIdentity: Data? = nil) {
        self.address = address
        self.remoteIdentity = remoteIdentity
        (receivedFragments, continuation) = AsyncStream.makeStream(of: Data.self)
    }

    var closed: Bool { lock.withLock { _closed } }
    var sent: [Data] { lock.withLock { _sent } }
    /// Whole packets sent, without keepalives and identities.
    var packetsSent: Int { sent.filter { $0.count != 1 && $0.count != 16 }.count }

    func push(_ data: Data) { continuation.yield(data) }
    func keepalive() { push(Data([BLEMeshConstants.keepaliveByte])) }

    func sendFragment(_ data: Data) async throws { lock.withLock { _sent.append(data) } }
    func readIdentity() async throws -> Data {
        try await read.wait { if let remoteIdentity { self.read.resolve(.success(remoteIdentity)) } }
    }
    func writeIdentity(_ identity: Data) async throws { lock.withLock { _sent.append(identity) } }
    func readRemoteRssi() async throws -> Int? { nil }
    func close() { lock.withLock { _closed = true }; continuation.finish() }
}

private final class FakeDriver: BLEDriver, @unchecked Sendable {
    let discoveredPeers: AsyncStream<DiscoveredPeer>
    let incomingConnections: AsyncStream<any BLEPeerConnection>
    let connectionLost: AsyncStream<String>
    private let found: AsyncStream<DiscoveredPeer>.Continuation
    let incoming: AsyncStream<any BLEPeerConnection>.Continuation
    let lost: AsyncStream<String>.Continuation
    private let lock = NSLock()
    private var links: [String: FakeLink] = [:]
    private var _dropped: [String] = []
    var dropped: [String] { lock.withLock { _dropped } }

    init() {
        (discoveredPeers, found) = AsyncStream.makeStream(of: DiscoveredPeer.self)
        (incomingConnections, incoming) = AsyncStream.makeStream(of: (any BLEPeerConnection).self)
        (connectionLost, lost) = AsyncStream.makeStream(of: String.self)
    }

    func discover(_ link: FakeLink, rssi: Int = -40) {
        lock.withLock { links[link.address] = link }
        found.yield(DiscoveredPeer(address: link.address, rssi: rssi, lastSeen: Date()))
    }

    func startAdvertising() async throws {}
    func stopAdvertising() async {}
    func startScanning() async throws {}
    func stopScanning() async {}
    func connect(address: String) async throws -> any BLEPeerConnection {
        guard let link = lock.withLock({ links[address] }) else { throw InterfaceError.notConnected }
        return link
    }
    func disconnect(address: String) async { lock.withLock { _dropped.append(address) } }
    func shutdown() {}
    let localAddress: String? = nil
    let isRunning = true
}

/// #291: a second link naming a peer we already reach must not cost us the
/// working one, and a device that never answers must not hold up the rest.
final class BLEIdentityClaimTests: XCTestCase {

    private let me = Data(repeating: 0x55, count: 16)
    private let lower = Data(repeating: 0x11, count: 16)
    private let higher = Data(repeating: 0xEE, count: 16)
    private func hex(_ d: Data) -> String { d.map { String(format: "%02x", $0) }.joined() }

    private func timing(silence: TimeInterval = 0.6) -> LinkContention.Timing {
        .init(primarySilence: silence, mirrorWindow: 30, soleKeepaliveWindow: 1,
              soleKeepaliveCooldown: 120, checkInterval: 0.05)
    }

    private func start(_ driver: FakeDriver, handshakeTimeout: TimeInterval = 5) async throws -> BLEInterface {
        let ble = BLEInterface(
            config: InterfaceConfig(id: "ble", name: "ble", type: .ble, enabled: true, mode: .full, host: "", port: 0),
            driver: driver, transportIdentity: me,
            handshakeTimeout: handshakeTimeout, contentionTiming: timing()
        )
        await ble.setPeerCallbacks(onPeerAdded: { [added] in added.append($0) }, onPeerRemoved: { _ in })
        try await ble.connect()
        return ble
    }

    private final class Added: @unchecked Sendable {
        private let lock = NSLock()
        private var peers: [BLEPeerInterface] = []
        func append(_ p: BLEPeerInterface) { lock.withLock { peers.append(p) } }
        var first: BLEPeerInterface? { lock.withLock { peers.first } }
        var count: Int { lock.withLock { peers.count } }
    }
    private let added = Added()

    private func wait(_ what: String, timeout: TimeInterval = 4, _ condition: () async -> Bool) async {
        let end = Date().addingTimeInterval(timeout)
        while Date() < end {
            if await condition() { return }
            try? await Task.sleep(for: .milliseconds(10))
        }
        XCTFail("timed out: \(what)")
    }

    /// A peer that connected to us and named itself.
    private func incoming(_ address: String, _ identity: Data, on driver: FakeDriver) -> FakeLink {
        let link = FakeLink(address)
        link.push(identity)
        driver.incoming.yield(link)
        return link
    }

    private func firstPeer() async throws -> BLEPeerInterface {
        await wait("peer added") { added.count == 1 }
        return try XCTUnwrap(added.first)
    }

    /// Keep `live` answering while `claim` does too, for well over the silence limit.
    private func bothTalk(_ live: FakeLink, _ claim: FakeLink) async {
        for _ in 0..<20 {
            live.keepalive(); claim.keepalive()
            try? await Task.sleep(for: .milliseconds(80))
        }
    }

    func testAClaimOnALivePeersIdentityDoesNotReplaceIt() async throws {
        let driver = FakeDriver()
        let ble = try await start(driver)
        let real = incoming("real", higher, on: driver)
        let peer = try await firstPeer()
        let claim = incoming("claim", higher, on: driver)
        await wait("claim attached") { await peer.hasReceiveLeg }

        try await peer.send(Data(repeating: 7, count: 40))
        XCTAssertEqual(real.packetsSent, 1, "the working link still gets every packet")
        await bothTalk(real, claim)
        let address = await peer.primaryAddress
        XCTAssertEqual(address, "real")
        XCTAssertFalse(real.closed)
        try await peer.send(Data(repeating: 8, count: 40))
        XCTAssertEqual(real.packetsSent, 2)
        await ble.disconnect()
    }

    func testARestartedPeerIsServedAtOnceAndTakesOverWhenItsOldLinkIsSilent() async throws {
        let driver = FakeDriver()
        let ble = try await start(driver)
        let old = incoming("old", higher, on: driver)
        let peer = try await firstPeer()
        let new = incoming("new", higher, on: driver)
        await wait("new attached") { await peer.hasReceiveLeg }

        try await peer.send(Data(repeating: 7, count: 40))
        await wait("sent on the new link before any decision") { new.packetsSent == 1 }
        await wait("new link takes over") { new.keepalive(); return await peer.primaryAddress == "new" }
        XCTAssertTrue(old.closed)
        let leg = await peer.hasReceiveLeg
        XCTAssertFalse(leg)
        XCTAssertEqual(added.count, 1, "the peer keeps its place in the transport")
        await ble.disconnect()
    }

    func testAClaimThatNeverSpeaksNeverTakesOver() async throws {
        let driver = FakeDriver()
        let ble = try await start(driver)
        _ = incoming("real", higher, on: driver)
        let peer = try await firstPeer()
        _ = incoming("claim", higher, on: driver)
        await wait("claim attached") { await peer.hasReceiveLeg }
        try await Task.sleep(for: .milliseconds(1500))
        let address = await peer.primaryAddress
        XCTAssertEqual(address, "real")
        await ble.disconnect()
    }

    func testLosingTheOldLinkMovesToTheNewOneStraightAway() async throws {
        let driver = FakeDriver()
        let ble = try await start(driver)
        let old = incoming("old", higher, on: driver)
        let peer = try await firstPeer()
        _ = incoming("new", higher, on: driver)
        await wait("new attached") { await peer.hasReceiveLeg }
        driver.lost.yield("old")
        old.close()
        await wait("moved") { await peer.primaryAddress == "new" }
        let count = await ble.peerCount
        XCTAssertEqual(count, 1)
        await ble.disconnect()
    }

    /// We reach the peer over our own link and its identity is lower, so the
    /// tie-break prefers a link it opens to us. A claim on that link used to
    /// close ours immediately.
    func testAnIncomingClaimTheTieBreakPrefersDoesNotCloseOurLink() async throws {
        let driver = FakeDriver()
        let ble = try await start(driver)
        let ours = FakeLink("ours", remoteIdentity: lower)
        driver.discover(ours)
        let peer = try await firstPeer()
        let claim = incoming("claim", lower, on: driver)
        await wait("claim attached") { await peer.hasReceiveLeg }
        await bothTalk(ours, claim)
        let address = await peer.primaryAddress
        XCTAssertEqual(address, "ours")
        XCTAssertFalse(ours.closed)
        await ble.disconnect()
    }

    /// The other half: a device we connected to names a peer that already
    /// reaches us, with an identity that makes our own link the preferred one.
    func testAnOutgoingClaimTheTieBreakPrefersDoesNotDivertTraffic() async throws {
        let driver = FakeDriver()
        let ble = try await start(driver)
        let real = incoming("real", higher, on: driver)
        let peer = try await firstPeer()
        let claim = FakeLink("claim", remoteIdentity: higher)
        driver.discover(claim)
        await wait("claim attached") { await peer.hasReceiveLeg }
        await bothTalk(real, claim)
        let address = await peer.primaryAddress
        XCTAssertEqual(address, "real")
        try await peer.send(Data(repeating: 7, count: 40))
        XCTAssertEqual(real.packetsSent, 1)
        await ble.disconnect()
    }

    /// Two phones that connected to each other at once: both apply the
    /// tie-break, so the losing link carries no more keepalives, even if a last
    /// packet still arrives on it.
    func testARealDualConnectionStillSettlesOnTheTieBreakLink() async throws {
        let driver = FakeDriver()
        let ble = try await start(driver)
        let theirs = incoming("theirs", higher, on: driver)
        let peer = try await firstPeer()
        let ours = FakeLink("ours", remoteIdentity: higher)
        driver.discover(ours)
        await wait("attached") { await peer.hasReceiveLeg }
        await wait("settled on ours") {
            ours.keepalive()
            theirs.push(BLEFragmenter(mtu: 185).fragment(Data(repeating: 9, count: 30))[0])
            return await peer.primaryAddress == "ours"
        }
        let leg = await peer.hasReceiveLeg
        XCTAssertTrue(leg, "still listening on their link, which we can't drop")
        XCTAssertFalse(theirs.closed)
        await ble.disconnect()
    }

    func testAnUnansweredIdentityReadDoesNotHoldUpTheNextPeer() async throws {
        let driver = FakeDriver()
        let ble = try await start(driver, handshakeTimeout: 0.3)
        driver.discover(FakeLink("silent"))
        driver.discover(FakeLink("next", remoteIdentity: higher))
        _ = try await firstPeer()
        let names = await ble.connectedPeerIdentities
        XCTAssertEqual(names, [hex(higher)])
        XCTAssertEqual(driver.dropped, ["silent"], "and its connection is given back")
        await ble.disconnect()
    }

    /// We send on our own link and also hear the peer on the one it opened. When
    /// its app restarts it connects again over the same Bluetooth link, so all we
    /// see is its identity a second time. Its new process ignores our link until
    /// we name ourselves on it again; texts used to wait minutes for that.
    func testAPeerThatNamesItselfAgainHearsOurIdentityAgain() async throws {
        let driver = FakeDriver()
        let ble = try await start(driver)
        let ours = FakeLink("ours", remoteIdentity: higher)
        driver.discover(ours)
        let peer = try await firstPeer()
        let theirs = incoming("theirs", higher, on: driver)
        await wait("listening on theirs") { await peer.hasReceiveLeg }
        let named = { ours.sent.filter { $0 == self.me }.count }
        await wait("named ourselves when their link came up") { named() == 2 }

        theirs.push(lower)
        theirs.keepalive()
        try await Task.sleep(for: .milliseconds(100))
        XCTAssertEqual(named(), 2, "another device's identity gets no answer")

        theirs.push(higher)
        await wait("named ourselves again") { named() == 3 }
        theirs.push(higher)
        theirs.keepalive()
        try await Task.sleep(for: .milliseconds(100))
        XCTAssertEqual(named(), 3, "two devices can't keep answering each other")
        let address = await peer.primaryAddress
        XCTAssertEqual(address, "ours")
        await ble.disconnect()
    }

    /// A restarted app has forgotten our announce, and it reaches us on a link
    /// that never went down. The node announces when the transport says a peer
    /// has joined, so the transport has to say it again (Day and Night, 24 Dec
    /// 2026: only a two-hop route, with a direct link up).
    func testAPeerWhoseAppRestartedJoinsAgain() async throws {
        let driver = FakeDriver()
        let ble = BLEInterface(
            config: InterfaceConfig(id: "ble", name: "ble", type: .ble, enabled: true, mode: .full, host: "", port: 0),
            driver: driver, transportIdentity: me, handshakeTimeout: 5, contentionTiming: timing())
        let transport = ReticulumTransport()
        let joined = Joined()
        await transport.setOnInterfacePeerSpawned { joined.append($0) }
        try await transport.addBLEInterface(ble)

        let first = incoming("first", higher, on: driver)
        await wait("joined") { joined.ids.count == 1 }

        first.push(lower)
        first.keepalive()
        try await Task.sleep(for: .milliseconds(100))
        XCTAssertEqual(joined.ids.count, 1, "another device's identity is not this peer")

        first.push(higher)
        await wait("named itself on the same link") { joined.ids.count == 2 }

        _ = incoming("second", higher, on: driver)
        await wait("came back on a new link") { joined.ids.count == 3 }
        XCTAssertEqual(Set(joined.ids).count, 1, "always the same peer")
        await ble.disconnect()
    }

    private final class Joined: @unchecked Sendable {
        private let lock = NSLock()
        private var _ids: [String] = []
        func append(_ id: String) { lock.withLock { _ids.append(id) } }
        var ids: [String] { lock.withLock { _ids } }
    }

    // MARK: Decision rule

    func testRepeatedClaimsCannotStarveTheRealPeerOfKeepalives() {
        let t0 = Date()
        let c = LinkContention(timing: .init(), evidence: .keepaliveOnly, contenderIsOutgoing: false,
                               keepOldAsReceiveLeg: false, prefersContenderKeepalive: true, now: t0)
        XCTAssertTrue(c.keepaliveSkipsPrimary(now: t0.addingTimeInterval(24)))
        XCTAssertFalse(c.keepaliveSkipsPrimary(now: t0.addingTimeInterval(26)))
        // Worst case: one 15 s interval, the window, then the next keepalive.
        XCTAssertLessThan(15 + LinkContention.Timing().soleKeepaliveWindow, BLEMeshConstants.zombieTimeout)
        XCTAssertGreaterThan(LinkContention.Timing().primarySilence, BLEMeshConstants.keepaliveInterval)
    }

    // MARK: #292

    func testCleanupDropsUnfinishedPacketsOnBothLinks() async {
        let primary = FakeLink("primary"), leg = FakeLink("leg")
        let peer = BLEPeerInterface(parentId: "t", peerIdentityHex: hex(higher), connection: primary,
                                    isOutgoing: true, contentionTiming: .init(), reassemblyTimeout: 0.05)
        await peer.startReceiving()
        await peer.attachReceiveLeg(leg)
        let first = BLEFragmenter(mtu: 185).fragment(Data(repeating: 1, count: 400))[0]
        primary.push(first); leg.push(first)
        await wait("both received") { await peer.bytesReceived == 2 * first.count }
        try? await Task.sleep(for: .milliseconds(100))
        let dropped = await peer.dropStaleFragments()
        XCTAssertEqual(dropped, 2)
        let again = await peer.dropStaleFragments()
        XCTAssertEqual(again, 0)
        await peer.detach()
    }
}

final class PendingReplyTests: XCTestCase {
    func testCancellingEndsAWaitThatIsNeverAnswered() async {
        let reply = PendingReply<Int>()
        let task = Task { try await reply.wait {} }
        try? await Task.sleep(for: .milliseconds(50))
        task.cancel()
        let result = await task.result
        XCTAssertThrowsError(try result.get())
        reply.resolve(.success(1))  // a late answer is ignored
    }

    func testASecondWaitEndsTheFirst() async throws {
        let reply = PendingReply<Int>()
        let first = Task { try await reply.wait {} }
        try await Task.sleep(for: .milliseconds(50))
        let second = try await reply.wait { reply.resolve(.success(2)) }
        XCTAssertEqual(second, 2)
        let result = await first.result
        XCTAssertThrowsError(try result.get())
    }
}
