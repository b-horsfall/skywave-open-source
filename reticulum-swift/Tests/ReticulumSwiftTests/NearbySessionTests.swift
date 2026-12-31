// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Horsfall Labs LLC

#if canImport(MultipeerConnectivity)
import MultipeerConnectivity
import XCTest
@testable import ReticulumSwift

/// Night, 22 Dec 2026: while one device was connecting, calls into MCSession
/// didn't return for 7 to 10 s, and once not at all. Nearby must go on for the
/// other devices meanwhile.
final class NearbySessionTests: XCTestCase {
    /// Calls wait while `blocked`, like the framework's.
    private final class SlowSession: MCSession {
        private let gate = NSCondition()
        private var _blocked = false
        private var _sent: [Data] = []
        private var _listed: [MCPeerID] = []
        var blocked: Bool {
            get { gate.withLock { _blocked } }
            set { gate.withLock { _blocked = newValue; gate.broadcast() } }
        }
        var sent: [Data] { gate.withLock { _sent } }
        func list(_ peers: [MCPeerID]) { gate.withLock { _listed = peers } }
        private func pass<T>(_ body: () -> T) -> T {
            gate.withLock {
                while _blocked { gate.wait() }
                return body()
            }
        }
        override var connectedPeers: [MCPeerID] {
            get { pass { _listed } }
            set { list(newValue) }
        }
        override func send(_ data: Data, toPeers peerIDs: [MCPeerID], with mode: MCSessionSendDataMode) throws {
            pass { _sent.append(data) }
        }
        override func cancelConnectPeer(_ peerID: MCPeerID) { pass {} }
        override func disconnect() { pass {} }
    }

    private final class Made: @unchecked Sendable {
        private let lock = NSLock()
        private var sessions: [SlowSession] = []
        private var peers: [MPCPeerInterface] = []
        private var _removed = 0
        var all: [SlowSession] { lock.withLock { sessions } }
        var added: [MPCPeerInterface] { lock.withLock { peers } }
        var removed: Int { lock.withLock { _removed } }
        func add(_ peer: MPCPeerInterface) { lock.withLock { peers.append(peer) } }
        func remove() { lock.withLock { _removed += 1 } }
        func session(blocked: Bool) -> MCSession {
            let session = SlowSession(peer: MCPeerID(displayName: "me"), securityIdentity: nil,
                                      encryptionPreference: .optional)
            session.blocked = blocked
            lock.withLock { sessions.append(session) }
            return session
        }
        func release() { for session in all { session.blocked = false } }
    }

    private func start(blocked: Bool = false) async throws -> (MPCInterface, Made) {
        let mpc = MPCInterface(
            config: InterfaceConfig(id: "mpc", name: "mpc", type: .multipeerConnectivity,
                                    enabled: true, mode: .full, host: "hail-test", port: 0),
            displayName: String(UUID().uuidString.prefix(16)))
        let made = Made()
        await mpc.setMakeSession { _ in made.session(blocked: blocked) }
        await mpc.setPeerCallbacks(onPeerAdded: { made.add($0) }, onPeerRemoved: { _ in made.remove() })
        try await mpc.connect()
        return (mpc, made)
    }

    private func wait(_ message: String, for condition: () -> Bool) async throws {
        for _ in 0..<200 where !condition() { try await Task.sleep(nanoseconds: 20_000_000) }
        XCTAssertTrue(condition(), message)
    }

    func testOtherPeersAreServedWhileACallWaits() async throws {
        let (mpc, made) = try await start()
        let mini = MCPeerID(displayName: "mini"), day = MCPeerID(displayName: "day")
        await mpc.handlePeerConnected(mini)
        made.all[0].blocked = true
        // If this fails by hanging, the calls are back on the actor.
        let began = Date()
        await mpc.handleFoundPeer(MCPeerID(displayName: "mini"))
        await mpc.handlePeerConnected(day)
        await mpc.handleDataReceived(Data([1]), from: day)
        let count = await mpc.peerCount
        XCTAssertEqual(count, 2)
        XCTAssertLessThan(Date().timeIntervalSince(began), 0.4)

        let answer = await mpc.sessionForInvitation(from: MCPeerID(displayName: "pro"))
        XCTAssertNotNil(answer, "an invitation is decided")
        XCTAssertLessThan(Date().timeIntervalSince(began), 1.5)
        made.release()
        await mpc.disconnect()
    }

    func testAPeerCanLeaveWhileItsSendWaits() async throws {
        let (mpc, made) = try await start()
        let day = MCPeerID(displayName: "day")
        await mpc.handlePeerConnected(day)
        let peer = try XCTUnwrap(made.added.first)
        made.all[0].blocked = true
        let sending = Task { try await peer.send(Data([1])) }
        try await Task.sleep(nanoseconds: 100_000_000)
        await mpc.handlePeerDisconnected(day)
        try await wait("the send held up the removal") { made.removed == 1 }
        made.release()
        _ = await sending.result
        await mpc.disconnect()
    }

    func testAStuckSessionIsLeftForOneNewOne() async throws {
        let (mpc, made) = try await start()
        await mpc.setStuckAfter(0.4)
        let day = MCPeerID(displayName: "day")
        await mpc.handlePeerConnected(day)
        let peer = try XCTUnwrap(made.added.first)
        await mpc.setMakeSession { _ in made.session(blocked: true) }
        made.all[0].blocked = true
        do {
            try await peer.send(Data([1]))
            XCTFail("the send never returned")
        } catch {}
        try await wait("no new session") { made.all.count == 2 }
        try await wait("the old peer is still registered") { made.removed == 1 }

        // The new one gets stuck too. The next has to wait a minute, or they
        // would pile up (#239).
        await mpc.handlePeerDisconnected(day)
        await mpc.returnedToForeground(after: 0)
        try await Task.sleep(nanoseconds: 1_500_000_000)
        XCTAssertEqual(made.all.count, 2)
        made.release()
        await mpc.disconnect()
    }

    func testThePeerThatGotASessionStuckIsLeftAlone() async throws {
        let (mpc, made) = try await start()
        let day = MCPeerID(displayName: "day"), mini = MCPeerID(displayName: "mini")
        await mpc.setStuckAfter(0.4)
        made.all[0].blocked = true
        await mpc.handlePeerConnecting(day)
        await mpc.handleFoundPeer(MCPeerID(displayName: "other"))
        _ = await mpc.refreshConnected()
        try await wait("no new session") { made.all.count == 2 }
        var answer = await mpc.sessionForInvitation(from: day)
        XCTAssertNil(answer)
        answer = await mpc.sessionForInvitation(from: mini)
        XCTAssertNotNil(answer, "only that peer")
        await mpc.handlePeerConnected(day)
        answer = await mpc.sessionForInvitation(from: day)
        XCTAssertNotNil(answer, "until it connects")
        made.release()
        await mpc.disconnect()
    }

    func testStuckSessionsAreReplacedLessAndLessOften() {
        XCTAssertEqual([0, 1, 2, 3, 6, 9].map { MPCInterface.waitAfterStuck(leftBehind: $0) },
                       [60, 60, 120, 240, 1920, 1920])
    }

    /// Sends stand still while the framework sets up another peer. That must not
    /// pass for a link nobody uses.
    func testATransferThatIsHeldUpKeepsTheSession() async throws {
        let (mpc, made) = try await start()
        let mini = MCPeerID(displayName: "mini"), day = MCPeerID(displayName: "day")
        made.all[0].list([mini, day])
        _ = await mpc.refreshConnected()
        await mpc.handlePeerConnected(mini)
        await mpc.handlePeerConnected(day)
        let peer = try XCTUnwrap(made.added.last)
        let sending = Task {
            while !Task.isCancelled {
                try? await peer.send(Data(count: 10_000))
                try? await Task.sleep(nanoseconds: 10_000_000)
            }
        }
        try await Task.sleep(nanoseconds: 200_000_000)
        made.all[0].blocked = true
        let invitation = Task { _ = await mpc.sessionForInvitation(from: mini) }
        try await Task.sleep(nanoseconds: 3_600_000_000)
        made.release()
        await invitation.value
        try await Task.sleep(nanoseconds: 3_500_000_000)
        XCTAssertEqual(made.all.count, 1)
        sending.cancel()
        await mpc.disconnect()
    }

    private final class Browser: MCNearbyServiceBrowser {
        private let lock = NSLock()
        private var _invited: [MCPeerID] = []
        var invited: [MCPeerID] { lock.withLock { _invited } }
        override func invitePeer(_ peerID: MCPeerID, to session: MCSession, withContext context: Data?,
                                 timeout: TimeInterval) {
            lock.withLock { _invited.append(peerID) }
        }
    }

    /// The peer may connect while the invitation or the answer waits its turn.
    func testNothingIsSetUpWithAPeerThatConnectedMeanwhile() async throws {
        let slow = SlowSession(peer: MCPeerID(displayName: "me"), securityIdentity: nil,
                               encryptionPreference: .optional)
        let session = NearbySession(slow)
        let browser = Browser(peer: MCPeerID(displayName: "me"), serviceType: "hail-test")
        let day = MCPeerID(displayName: "day"), mini = MCPeerID(displayName: "mini")
        let skipped = expectation(description: "skipped"), declined = expectation(description: "declined")
        slow.blocked = true
        session.run("send") { try? $0.send(Data(), toPeers: [], with: .reliable) }
        session.invite(day, from: browser, timeout: 30) { skipped.fulfill() }
        session.accept(day) { yes, _ in if !yes { declined.fulfill() } }
        session.invite(mini, from: browser, timeout: 30) { XCTFail("mini isn't connected") }
        slow.list([day])
        slow.blocked = false
        await fulfillment(of: [skipped, declined], timeout: 5)
        _ = await session.refresh(within: 5)
        XCTAssertEqual(browser.invited, [mini])
    }

    func testASlowCallIsNotStuck() async throws {
        let (mpc, made) = try await start()
        await mpc.setStuckAfter(2)
        await mpc.handlePeerConnected(MCPeerID(displayName: "day"))
        let peer = try XCTUnwrap(made.added.first)
        made.all[0].blocked = true
        let sending = Task { try await peer.send(Data([1])) }
        try await Task.sleep(nanoseconds: 700_000_000)
        made.release()
        try await sending.value
        XCTAssertEqual(made.all[0].sent, [Data([1])], "it waits and then goes out")
        XCTAssertEqual(made.all.count, 1)
        await mpc.disconnect()
    }

    func testCallsKeepTheirOrder() async throws {
        let slow = SlowSession(peer: MCPeerID(displayName: "me"), securityIdentity: nil,
                               encryptionPreference: .optional)
        let session = NearbySession(slow)
        let them = MCPeerID(displayName: "them")
        slow.blocked = true
        for n in UInt8(0)..<50 { session.run("send") { try? $0.send(Data([n]), toPeers: [them], with: .reliable) } }
        slow.blocked = false
        _ = await session.refresh(within: 5)
        XCTAssertEqual(slow.sent, (0..<50).map { Data([$0]) })
    }

    /// The framework can stop listing a peer without a callback.
    func testARefreshFindsAPeerThatLeftWithoutACallback() async {
        let slow = SlowSession(peer: MCPeerID(displayName: "me"), securityIdentity: nil,
                               encryptionPreference: .optional)
        let session = NearbySession(slow)
        let them = MCPeerID(displayName: "them")
        session.peerChanged(them, connected: true)
        XCTAssertTrue(session.isConnected(them))
        slow.blocked = true
        var answered = await session.refresh(within: 0.1)
        XCTAssertFalse(answered)
        XCTAssertTrue(session.isConnected(them), "no answer changes nothing")
        slow.blocked = false
        answered = await session.refresh(within: 5)
        XCTAssertTrue(answered)
        XCTAssertFalse(session.isConnected(them))
    }

    func testAnInvitationIsAnsweredOnceWhenTheSessionCloses() async throws {
        let slow = SlowSession(peer: MCPeerID(displayName: "me"), securityIdentity: nil,
                               encryptionPreference: .optional)
        let session = NearbySession(slow)
        slow.blocked = true
        session.run("send") { try? $0.send(Data(), toPeers: [], with: .reliable) }
        var answers: [Bool] = []
        let lock = NSLock()
        session.accept(MCPeerID(displayName: "day")) { yes, _ in lock.withLock { answers.append(yes) } }
        session.close(keeping: nil)
        slow.blocked = false
        try await Task.sleep(nanoseconds: 300_000_000)
        XCTAssertEqual(lock.withLock { answers }, [false])
    }
}
#endif
