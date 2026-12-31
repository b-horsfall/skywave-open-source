// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Horsfall Labs LLC

import XCTest
@testable import ReticulumSwift

/// #239: one invitation at a time, and fewer of them when they keep failing.
final class NearbyInvitationsTests: XCTestCase {
    private let start = Date(timeIntervalSince1970: 1_000_000)
    private func at(_ seconds: TimeInterval) -> Date { start.addingTimeInterval(seconds) }

    func testASecondInvitationWaitsForTheFirst() {
        var invites = NearbyInvitations<Int>()
        invites.found(1)
        XCTAssertEqual(invites.next(1, now: at(0)), .invite)
        invites.found(1)
        XCTAssertEqual(invites.next(1, now: at(5)), .wait(30))
        XCTAssertEqual(invites.next(1, now: at(6)), .alreadyWaiting)
        XCTAssertEqual(invites.next(1, now: at(35)), .invite, "no outcome was ever reported")
    }

    func testAnotherPeerIsNotHeldBack() {
        var invites = NearbyInvitations<Int>()
        XCTAssertEqual(invites.next(1, now: at(0)), .invite)
        XCTAssertEqual(invites.next(2, now: at(0)), .invite, "a relaunched peer has a new ID")
    }

    func testFailuresBackOffToAMinute() {
        var invites = NearbyInvitations<Int>()
        invites.found(1)
        var now: TimeInterval = 0
        var waits: [TimeInterval] = []
        for _ in 0..<8 {
            XCTAssertEqual(invites.next(1, now: at(now)), .invite)
            invites.ended(1, now: at(now))
            guard case .wait(let seconds) = invites.next(1, now: at(now)) else { return XCTFail("expected a wait") }
            waits.append(seconds)
            now += seconds
        }
        XCTAssertEqual(waits, [2, 4, 8, 16, 32, 60, 60, 60])
    }

    func testAFreshSightingOrAConnectionStartsOver() {
        var invites = NearbyInvitations<Int>()
        for _ in 0..<6 { invites.ended(1, now: at(0)) }
        invites.found(1)
        XCTAssertEqual(invites.next(1, now: at(1)), .invite)
        invites.connected(1)
        XCTAssertEqual(invites.count, 0)
        invites.ended(1, now: at(100))
        XCTAssertEqual(invites.next(1, now: at(100)), .wait(2), "a dropped peer is tried again soon")
    }

    func testAnEarlierRetryReplacesALaterOne() {
        var invites = NearbyInvitations<Int>()
        XCTAssertEqual(invites.next(1, now: at(0)), .invite)
        XCTAssertEqual(invites.next(1, now: at(0)), .wait(35))
        invites.ended(1, now: at(1))
        XCTAssertEqual(invites.next(1, now: at(1)), .wait(2))
        XCTAssertEqual(invites.next(1, now: at(3)), .invite)
    }

    func testAnInvitationWithNoOutcomeIsOverdue() {
        var invites = NearbyInvitations<Int>()
        XCTAssertFalse(invites.isOverdue(1, now: at(100)), "never invited")
        XCTAssertEqual(invites.next(1, now: at(0)), .invite)
        XCTAssertFalse(invites.isOverdue(1, now: at(34)))
        XCTAssertEqual(invites.inFlight(now: at(34)), [1])
        XCTAssertTrue(invites.isOverdue(1, now: at(36)))
        XCTAssertEqual(invites.inFlight(now: at(36)), [])
        invites.ended(1, now: at(36))
        XCTAssertFalse(invites.isOverdue(1, now: at(36)))
        XCTAssertEqual(invites.next(1, now: at(36)), .wait(2), "then the back-off applies")
        XCTAssertEqual(invites.next(1, now: at(38)), .invite)
        XCTAssertFalse(invites.isOverdue(1, now: at(40)), "a check left over from the first one")
    }

    func testPeersThatLeaveAreForgotten() {
        var invites = NearbyInvitations<Int>()
        for id in 0..<100 { invites.found(id); invites.lost(id, now: at(0)) }
        XCTAssertEqual(invites.count, 0)
        XCTAssertEqual(invites.next(1, now: at(0)), .invite)
        invites.lost(1, now: at(1))
        invites.found(1)
        XCTAssertEqual(invites.next(1, now: at(2)), .wait(33), "the first invitation may still be in flight")
    }
}

/// #239: an interface added while another with its id is being removed.
final class OverlappingRemovalTests: XCTestCase {
    private actor SlowToClose: @preconcurrency NetworkInterface {
        let id: String
        let config: InterfaceConfig
        var state: InterfaceState = .connected
        var hwMtu: Int { 500 }
        private let closing: @Sendable () async -> Void
        init(id: String, closing: @escaping @Sendable () async -> Void) {
            self.id = id
            self.closing = closing
            config = InterfaceConfig(id: id, name: id, type: .tcp, enabled: true, mode: .full, host: "", port: 0)
        }
        func connect() async throws {}
        func disconnect() async { await closing(); state = .disconnected }
        func send(_ data: Data) async throws {}
        func setDelegate(_ delegate: InterfaceDelegate) async {}
    }

    func testRemovingTheOldOneKeepsTheOneAddedMeanwhile() async throws {
        let transport = ReticulumTransport()
        let new = SlowToClose(id: "mpc") {}
        let old = SlowToClose(id: "mpc") { try? await transport.addInterface(new) }
        try await transport.addInterface(old)
        await transport.removeInterface(id: "mpc")
        let kept = await transport.getInterface(id: "mpc")
        XCTAssertTrue((kept as AnyObject?) === new)
    }
}
