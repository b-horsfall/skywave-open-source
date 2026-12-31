// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Horsfall Labs LLC

import XCTest
@testable import ReticulumSwift

/// #290: who may join a Multipeer session, and what a repeated name may do.
final class NearbyPeerLinksTests: XCTestCase {
    func testASecondLinkUnderANameKeepsTheFirst() {
        var links = NearbyPeerLinks<Int>()
        XCTAssertEqual(links.add(1, name: "a"), .newPeer)
        XCTAssertEqual(links.add(1, name: "a"), .alreadyKnown)
        XCTAssertEqual(links.add(2, name: "a"), .anotherLink)
        XCTAssertEqual(links.ids(for: "a"), [2, 1])
        XCTAssertEqual(links.remove(1, name: "a"), .peerStillUp)
        XCTAssertEqual(links.remove(1, name: "a"), .unknown)
        XCTAssertEqual(links.remove(2, name: "a"), .peerGone)
        XCTAssertEqual(links.ids(for: "a"), [])
    }

    func testOnlyAConnectBringsBackALinkThatFailed() {
        var links = NearbyPeerLinks<Int>()
        _ = links.add(1, name: "a")
        XCTAssertEqual(links.remove(1, name: "a"), .peerGone)
        XCTAssertTrue(links.canJoinFromData(1), "an ordinary disconnect")
        links.markDead(1)
        XCTAssertFalse(links.canJoinFromData(1))
        XCTAssertTrue(links.canJoinFromData(2))
        _ = links.add(1, name: "a")
        XCTAssertTrue(links.canJoinFromData(1))
    }

    func testEventsAreHandledOneAtATimeInOrder() async {
        actor Log {
            var seen: [Int] = []
            func add(_ n: Int) { seen.append(n) }
        }
        let log = Log()
        let done = expectation(description: "all handled")
        let queue = NearbyEventQueue<Int> { n in
            if n % 7 == 0 { await Task.yield() }
            await log.add(n)
            if n == 999 { done.fulfill() }
        }
        for n in 0..<1000 { queue.add(n) }
        await fulfillment(of: [done], timeout: 10)
        let seen = await log.seen
        XCTAssertEqual(seen, Array(0..<1000))
    }

    func testInvitationLimits() {
        var links = NearbyPeerLinks<Int>()
        XCTAssertTrue(links.shouldAccept(from: "a", localName: "me", connected: 0))
        XCTAssertFalse(links.shouldAccept(from: "", localName: "me", connected: 0))
        XCTAssertFalse(links.shouldAccept(from: "me", localName: "me", connected: 0))
        XCTAssertTrue(links.shouldAccept(from: "a", localName: "me", connected: 6))
        XCTAssertFalse(links.shouldAccept(from: "a", localName: "me", connected: 7), "session is full")
        _ = links.add(1, name: "a")
        XCTAssertTrue(links.shouldAccept(from: "a", localName: "me", connected: 1), "a relaunched peer")
        _ = links.add(2, name: "a")
        XCTAssertFalse(links.shouldAccept(from: "a", localName: "me", connected: 2))
        XCTAssertTrue(links.shouldAccept(from: "b", localName: "me", connected: 2))
    }
}
