// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  BLEDualDedupTests.swift
//  ReticulumSwift
//
//  #117: when two devices connect to each other as central at the same time,
//  each holds two links. Both must send on the same one, and a link we drop
//  but the remote still sends on must not make the peer deaf.
//

import XCTest
@testable import ReticulumSwift

/// Connection whose received fragments the test pushes by hand.
private final class ScriptedConnection: BLEPeerConnection, @unchecked Sendable {
    let address: String
    let mtu: Int = 185
    let identity: Data? = nil
    let receivedFragments: AsyncStream<Data>
    private let continuation: AsyncStream<Data>.Continuation
    private let lock = NSLock()
    private var _closed = false
    var closed: Bool { lock.lock(); defer { lock.unlock() }; return _closed }

    init(address: String) {
        self.address = address
        var c: AsyncStream<Data>.Continuation!
        self.receivedFragments = AsyncStream { c = $0 }
        self.continuation = c
    }

    func push(_ data: Data) { continuation.yield(data) }
    func end() { continuation.finish() }

    func sendFragment(_ data: Data) async throws {}
    func readIdentity() async throws -> Data { Data(repeating: 0, count: 16) }
    func writeIdentity(_ identity: Data) async throws {}
    func readRemoteRssi() async throws -> Int? { nil }
    func close() { lock.lock(); _closed = true; lock.unlock() }
}

private final class PacketSink: InterfaceDelegate, @unchecked Sendable {
    private let lock = NSLock()
    private var _packets: [Data] = []
    var packets: [Data] { lock.lock(); defer { lock.unlock() }; return _packets }
    func interface(id: String, didChangeState state: InterfaceState) {}
    func interface(id: String, didReceivePacket data: Data) {
        lock.lock(); _packets.append(data); lock.unlock()
    }
    func interface(id: String, didFailWithError error: Error) {}
}

final class BLEDualDedupTests: XCTestCase {

    private let low = Data(repeating: 0x11, count: 16)
    private let high = Data(repeating: 0xEE, count: 16)
    private func hex(_ d: Data) -> String { d.map { String(format: "%02x", $0) }.joined() }

    // MARK: Tie-break

    func testExactlyOneSideKeepsOutgoing() {
        let lowKeeps = BLEInterface.keepsOutgoingLink(localIdentity: low, remoteIdentityHex: hex(high))
        let highKeeps = BLEInterface.keepsOutgoingLink(localIdentity: high, remoteIdentityHex: hex(low))
        XCTAssertTrue(lowKeeps, "lower identity is the central")
        XCTAssertFalse(highKeeps, "higher identity keeps the incoming link")
    }

    func testTieBreakIgnoresHexCase() {
        XCTAssertTrue(BLEInterface.keepsOutgoingLink(localIdentity: low, remoteIdentityHex: hex(high).uppercased()))
    }

    func testTieBreakComparesFirstDifferingByte() {
        var a = Data(repeating: 0, count: 16); a[0] = 0x01; a[15] = 0xFF
        var b = Data(repeating: 0, count: 16); b[0] = 0x02
        XCTAssertTrue(BLEInterface.keepsOutgoingLink(localIdentity: a, remoteIdentityHex: hex(b)))
        XCTAssertFalse(BLEInterface.keepsOutgoingLink(localIdentity: b, remoteIdentityHex: hex(a)))
    }

    // MARK: Receive-only leg

    private func makePeer(_ primary: ScriptedConnection, sink: PacketSink) async -> BLEPeerInterface {
        let peer = BLEPeerInterface(parentId: "t", peerIdentityHex: hex(high), connection: primary, isOutgoing: true)
        await peer.setDelegate(sink)
        await peer.startReceiving()
        return peer
    }

    private func waitFor(_ cond: @escaping () -> Bool, timeout: TimeInterval = 2) async {
        let end = Date().addingTimeInterval(timeout)
        while !cond() && Date() < end { try? await Task.sleep(for: .milliseconds(10)) }
    }

    func testPacketsOnDuplicateLegAreDelivered() async {
        let sink = PacketSink()
        let primary = ScriptedConnection(address: "primary")
        let leg = ScriptedConnection(address: "leg")
        let peer = await makePeer(primary, sink: sink)
        await peer.attachReceiveLeg(leg)

        let packet = Data((0..<300).map { UInt8($0 & 0xFF) })
        for f in BLEFragmenter(mtu: 185).fragment(packet) { leg.push(f) }

        await waitFor { sink.packets.count == 1 }
        XCTAssertEqual(sink.packets.first, packet, "a peer sending on the link we didn't keep is still heard")
        XCTAssertFalse(leg.closed, "we can't drop the remote's central link, so we don't close it")
        let legAttached = await peer.hasReceiveLeg
        XCTAssertTrue(legAttached)
    }

    func testLegFragmentsDoNotInterleaveWithPrimary() async {
        let sink = PacketSink()
        let primary = ScriptedConnection(address: "primary")
        let leg = ScriptedConnection(address: "leg")
        let peer = await makePeer(primary, sink: sink)
        await peer.attachReceiveLeg(leg)

        let a = Data(repeating: 0xAA, count: 400)
        let b = Data(repeating: 0xBB, count: 400)
        let fa = BLEFragmenter(mtu: 185).fragment(a)
        let fb = BLEFragmenter(mtu: 185).fragment(b)
        XCTAssertGreaterThan(fa.count, 1)
        // Alternate fragments across the two links.
        for i in 0..<max(fa.count, fb.count) {
            if i < fa.count { primary.push(fa[i]) }
            if i < fb.count { leg.push(fb[i]) }
        }
        await waitFor { sink.packets.count == 2 }
        XCTAssertEqual(Set(sink.packets), Set([a, b]))
    }

    func testLegEndingLeavesPeerUp() async {
        let sink = PacketSink()
        let primary = ScriptedConnection(address: "primary")
        let leg = ScriptedConnection(address: "leg")
        let peer = await makePeer(primary, sink: sink)
        await peer.attachReceiveLeg(leg)
        leg.end()
        try? await Task.sleep(for: .milliseconds(100))
        let state = await peer.state
        let legAttached = await peer.hasReceiveLeg
        XCTAssertEqual(state, .connected)
        XCTAssertFalse(legAttached)
        XCTAssertFalse(primary.closed)
    }

    func testSwitchKeepsOldPrimaryAsLeg() async {
        let sink = PacketSink()
        let incoming = ScriptedConnection(address: "incoming")
        let outgoing = ScriptedConnection(address: "outgoing")
        let peer = await makePeer(incoming, sink: sink)
        let old = await peer.detachConnectionForReceiveLeg(replacingWith: outgoing, isOutgoing: true)
        XCTAssertEqual(old, "incoming")
        let primaryAddress = await peer.primaryAddress
        XCTAssertEqual(primaryAddress, "outgoing")
        XCTAssertFalse(incoming.closed)

        let packet = Data(repeating: 0x42, count: 50)
        for f in BLEFragmenter(mtu: 185).fragment(packet) { incoming.push(f) }
        await waitFor { sink.packets.count == 1 }
        XCTAssertEqual(sink.packets.first, packet)
    }

    func testLegPromotedToPrimaryKeepsDelivering() async {
        let sink = PacketSink()
        let primary = ScriptedConnection(address: "primary")
        let leg = ScriptedConnection(address: "leg")
        let peer = await makePeer(primary, sink: sink)
        await peer.attachReceiveLeg(leg)
        await peer.updateConnection(leg, isOutgoing: false)
        XCTAssertTrue(primary.closed)
        let legAttached = await peer.hasReceiveLeg
        XCTAssertFalse(legAttached)

        let packet = Data(repeating: 0x37, count: 50)
        for f in BLEFragmenter(mtu: 185).fragment(packet) { leg.push(f) }
        await waitFor { sink.packets.count == 1 }
        XCTAssertEqual(sink.packets.first, packet)
    }

    func testDetachClosesLeg() async {
        let sink = PacketSink()
        let primary = ScriptedConnection(address: "primary")
        let leg = ScriptedConnection(address: "leg")
        let peer = await makePeer(primary, sink: sink)
        await peer.attachReceiveLeg(leg)
        await peer.detach()
        XCTAssertTrue(leg.closed)
        XCTAssertTrue(primary.closed)
    }
}
