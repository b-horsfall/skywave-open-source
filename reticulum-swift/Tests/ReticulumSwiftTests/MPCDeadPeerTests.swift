// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Horsfall Labs LLC

#if canImport(MultipeerConnectivity)
import MultipeerConnectivity
import XCTest
@testable import ReticulumSwift

/// A Nearby peer that sent data but isn't connected must not stay registered:
/// every retry of a message went to it.
final class MPCDeadPeerTests: XCTestCase {
    private final class Peers: @unchecked Sendable {
        private let lock = NSLock()
        private var _added: [MPCPeerInterface] = []
        private var _removed = 0
        var added: [MPCPeerInterface] { lock.withLock { _added } }
        var removed: Int { lock.withLock { _removed } }
        func add(_ peer: MPCPeerInterface) { lock.withLock { _added.append(peer) } }
        func remove() { lock.withLock { _removed += 1 } }
    }

    private func start() async throws -> (MPCInterface, Peers) {
        let mpc = MPCInterface(
            config: InterfaceConfig(id: "mpc", name: "mpc", type: .multipeerConnectivity,
                                    enabled: true, mode: .full, host: "hail-test", port: 0),
            displayName: String(UUID().uuidString.prefix(16)))
        let peers = Peers()
        await mpc.setPeerCallbacks(onPeerAdded: { peers.add($0) }, onPeerRemoved: { _ in peers.remove() })
        try await mpc.connect()
        return (mpc, peers)
    }

    private func wait(_ message: String, for condition: () -> Bool) async throws {
        for _ in 0..<100 where !condition() { try await Task.sleep(nanoseconds: 20_000_000) }
        XCTAssertTrue(condition(), message)
    }

    func testAPeerThatIsNotConnectedIsDroppedWhenASendFails() async throws {
        let (mpc, peers) = try await start()
        let them = MCPeerID(displayName: "them")
        await mpc.handleDataReceived(Data([1]), from: them)
        let peer = try XCTUnwrap(peers.added.first)

        do {
            try await peer.send(Data([2]))
            XCTFail("nobody is connected, so this can't be sent")
        } catch {}
        try await wait("the peer is still registered") { peers.removed == 1 }
        var count = await mpc.peerCount
        XCTAssertEqual(count, 0)

        await mpc.handleDataReceived(Data([3]), from: them)
        count = await mpc.peerCount
        XCTAssertEqual(count, 0, "data alone doesn't bring it back")

        await mpc.handlePeerConnected(them)
        count = await mpc.peerCount
        XCTAssertEqual(count, 1, "a connect does")
        await mpc.disconnect()
    }

    /// Night, 22 Dec 2026: connected, then a second invitation, then
    /// .connecting for good, with no disconnect.
    func testALinkStuckReconnectingIsDroppedWithoutASend() async throws {
        let (mpc, peers) = try await start()
        await mpc.setStuckAfter(0.2)
        let them = MCPeerID(displayName: "them")
        await mpc.handlePeerConnected(them)
        await mpc.handlePeerConnecting(them)
        XCTAssertEqual(peers.removed, 0, "it gets time to connect")
        try await wait("still registered") { peers.removed == 1 }
        await mpc.handlePeerConnected(them)
        let count = await mpc.peerCount
        XCTAssertEqual(count, 1, "and it can come back")
        await mpc.disconnect()
    }

    func testADeadLinkIsDroppedWhenThePeerIsSeenAgain() async throws {
        let (mpc, peers) = try await start()
        await mpc.setStuckAfter(0.05)
        await mpc.handlePeerConnected(MCPeerID(displayName: "them"))
        await mpc.handleFoundPeer(MCPeerID(displayName: "them"))
        try await wait("still registered") { peers.removed == 1 }
        await mpc.disconnect()
    }

    /// iPad Pro and Night, 22 Dec 2026: the link was gone when Hail came back
    /// to the front, and nothing brought it back.
    func testComingBackToTheFrontDropsADeadLinkAndKeepsTheSession() async throws {
        let (mpc, peers) = try await start()
        let session = await mpc.currentSession
        let them = MCPeerID(displayName: "them")
        await mpc.handlePeerConnected(them)
        await mpc.returnedToForeground(after: 120)
        try await wait("still registered") { peers.removed == 1 }
        let count = await mpc.peerCount
        XCTAssertEqual(count, 0)
        let after = await mpc.currentSession
        XCTAssertTrue(session != nil && session === after)

        await mpc.handlePeerConnected(them)
        let back = await mpc.peerCount
        XCTAssertEqual(back, 1, "and it can come back")
        await mpc.disconnect()
        await mpc.returnedToForeground(after: 120)
        let stopped = await mpc.currentSession
        XCTAssertNil(stopped, "switched off stays off")
    }

    func testASessionIsReplacedOnlyWhenNoTransferRunsAndOnceAMinute() {
        func replaces(quiet: TimeInterval, rate: Double? = nil, sinceLast: TimeInterval = .infinity) -> Bool {
            MPCInterface.shouldReplaceSession(
                quietFor: quiet, stuckAfter: 20, bytesPerSecond: rate, sinceLast: sinceLast)
        }
        XCTAssertTrue(replaces(quiet: 480))
        XCTAssertFalse(replaces(quiet: 4), "a link was just used, and it isn't known for how much")
        XCTAssertTrue(replaces(quiet: 4, rate: 6_600), "announces alone don't hold it up")
        XCTAssertFalse(replaces(quiet: 0, rate: 100_000), "a transfer is running")
        XCTAssertFalse(replaces(quiet: 480, sinceLast: 30))
    }

    func testEventsFromAnotherSessionAreIgnored() async throws {
        let (mpc, _) = try await start()
        let them = MCPeerID(displayName: "them")
        let old = MCSession(peer: MCPeerID(displayName: "old"))
        await mpc.handlePeerConnected(them, on: old)
        await mpc.handleDataReceived(Data([1]), from: them, on: old)
        var count = await mpc.peerCount
        XCTAssertEqual(count, 0)
        await mpc.handlePeerConnected(them)
        await mpc.handlePeerDisconnected(them, on: old)
        count = await mpc.peerCount
        XCTAssertEqual(count, 1)
        await mpc.disconnect()
    }

    private final class Packets: InterfaceDelegate, @unchecked Sendable {
        private let lock = NSLock()
        private var _all: [Data] = []
        var all: [Data] { lock.withLock { _all } }
        func interface(id: String, didChangeState state: InterfaceState) {}
        func interface(id: String, didReceivePacket data: Data) { lock.withLock { _all.append(data) } }
        func interface(id: String, didFailWithError error: Error) {}
    }

    /// iPad Pro, 22 Dec 2026: data 0.2 s after .connecting registered the peer,
    /// the first send failed, and the link was given up while still connecting.
    func testDataBeforeTheConnectWaitsForIt() async throws {
        let (mpc, peers) = try await start()
        let them = MCPeerID(displayName: "them")
        await mpc.handlePeerConnecting(them)
        for n in 1...3 { await mpc.handleDataReceived(Data([UInt8(n)]), from: them) }
        XCTAssertEqual(peers.added.count, 0)

        await mpc.handlePeerConnected(them)
        XCTAssertEqual(peers.added.count, 1)
        await mpc.handleDataReceived(Data([4]), from: them)
        // The transport sets this a moment after the peer is reported.
        let packets = Packets()
        try await XCTUnwrap(peers.added.first).setDelegate(packets)
        await mpc.handleDataReceived(Data([5]), from: them)
        XCTAssertEqual(packets.all, (1...5).map { Data([$0]) })
        XCTAssertEqual(peers.removed, 0)
        await mpc.disconnect()
    }

    /// 12 Dec 2026: data flowed and the connect never came.
    func testAPeerThatNeverReportsItsConnectIsUsedInTheEnd() async throws {
        let (mpc, peers) = try await start()
        await mpc.setStuckAfter(0.2)
        let them = MCPeerID(displayName: "them")
        await mpc.handlePeerConnecting(them)
        for n in 0..<40 { await mpc.handleDataReceived(Data([UInt8(n)]), from: them) }
        XCTAssertEqual(peers.added.count, 0)
        try await wait("not registered") { peers.added.count == 1 }
        let packets = Packets()
        try await XCTUnwrap(peers.added.first).setDelegate(packets)
        XCTAssertEqual(packets.all, (0..<32).map { Data([$0]) }, "no more than 32 are kept")
        await mpc.disconnect()
    }

    func testAFailedConnectDiscardsItsEarlyData() async throws {
        let (mpc, peers) = try await start()
        await mpc.setStuckAfter(0.1)
        let them = MCPeerID(displayName: "them")
        await mpc.handlePeerConnecting(them)
        await mpc.handleDataReceived(Data([1]), from: them)
        await mpc.handlePeerDisconnected(them)
        try await Task.sleep(nanoseconds: 300_000_000)
        XCTAssertEqual(peers.added.count, 0)
        await mpc.handlePeerConnected(them)
        let packets = Packets()
        try await XCTUnwrap(peers.added.first).setDelegate(packets)
        XCTAssertEqual(packets.all, [])
        await mpc.disconnect()
    }

    func testAFirstConnectionIsNotTimed() async throws {
        let (mpc, peers) = try await start()
        await mpc.setStuckAfter(0.05)
        let them = MCPeerID(displayName: "them")
        await mpc.handlePeerConnecting(them)
        await mpc.handleDataReceived(Data([1]), from: them)
        try await Task.sleep(nanoseconds: 300_000_000)
        XCTAssertEqual(peers.removed, 0)
        await mpc.disconnect()
    }

    func testAFailedSendOnAnUnknownLinkChangesNothing() async throws {
        let (mpc, peers) = try await start()
        await mpc.handleDataReceived(Data([1]), from: MCPeerID(displayName: "them"))
        await mpc.handleSendFailed(on: MCPeerID(displayName: "them"))
        let count = await mpc.peerCount
        XCTAssertEqual(count, 1)
        XCTAssertEqual(peers.removed, 0)
        await mpc.disconnect()
    }
}
#endif
