// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  RelayModeTests.swift
//  ReticulumSwiftTests
//
//  Switching relaying on and off, and the tally it keeps.
//
//  The forwarding itself is covered elsewhere; what is new here is that
//  anything ever *enables* it. Skywave shipped nine builds with
//  `transportEnabled` declared, defaulted false, and assigned by nothing.
//

import XCTest
@testable import ReticulumSwift

final class RelayModeTests: XCTestCase {

    private func transport() -> ReticulumTransport { ReticulumTransport() }

    func testRelayingIsOffUntilItIsTurnedOn() async throws {
        let t = transport()
        let enabled = await t.transportEnabled
        XCTAssertFalse(enabled, "carrying other people's traffic is not a default")
    }

    func testEnablingSetsBothTheFlagAndTheTransportAddress() async throws {
        let t = transport()
        let identity = try Identity()
        await t.setTransportEnabled(true, identity: identity)

        let enabled = await t.transportEnabled
        let hash = await t.transportIdentityHash
        XCTAssertTrue(enabled)
        XCTAssertEqual(hash, identity.hash)
    }

    /// The address is what this node stamps into every packet it retransmits.
    /// Enabling without one would forward packets claiming a transport id of
    /// sixteen zero bytes, which every other node would then route to.
    func testEnablingWithoutAnIdentityIsRefused() async throws {
        let t = transport()
        await t.setTransportEnabled(true, identity: nil)

        let enabled = await t.transportEnabled
        XCTAssertFalse(enabled, "a relay with no address must not start")
        let hash = await t.transportIdentityHash
        XCTAssertNil(hash)
    }

    func testDisablingClearsTheAddress() async throws {
        let t = transport()
        await t.setTransportEnabled(true, identity: try Identity())
        await t.setTransportEnabled(false)

        let enabled = await t.transportEnabled
        let hash = await t.transportIdentityHash
        XCTAssertFalse(enabled)
        XCTAssertNil(hash)
    }

    // MARK: - Counters

    func testCountersStartEmptyAndStamped() async throws {
        let t = transport()
        await t.setTransportEnabled(true, identity: try Identity())
        let counters = await t.relayCounters

        XCTAssertEqual(counters.packetsForwarded, 0)
        XCTAssertEqual(counters.bytesForwarded, 0)
        XCTAssertFalse(counters.hasCarriedAnything)
        XCTAssertNil(counters.lastForwardAt, "nothing carried is not the same as nothing carried recently")
        XCTAssertNotNil(counters.since, "so a rate can be shown, not only a total")
    }

    func testForwardingIsTallied() async throws {
        let t = transport()
        await t.setTransportEnabled(true, identity: try Identity())
        await t.countForward(bytes: 120)
        await t.countForward(bytes: 80)

        let counters = await t.relayCounters
        XCTAssertEqual(counters.packetsForwarded, 2)
        XCTAssertEqual(counters.bytesForwarded, 200)
        XCTAssertTrue(counters.hasCarriedAnything)
        XCTAssertNotNil(counters.lastForwardAt)
    }

    /// Announces are counted apart from data. On a quiet mesh they move first,
    /// so a relay that has carried nothing but announces is still working — and
    /// a screen that lumped them into one total could not say so.
    func testAnnouncesAreCountedSeparately() async throws {
        let t = transport()
        await t.setTransportEnabled(true, identity: try Identity())
        await t.countForward(bytes: 200, isAnnounce: true)

        let counters = await t.relayCounters
        XCTAssertEqual(counters.announcesRelayed, 1)
        XCTAssertEqual(counters.packetsForwarded, 0)
        XCTAssertEqual(counters.bytesForwarded, 0, "an announce is not somebody's message")
        XCTAssertTrue(counters.hasCarriedAnything)
    }

    /// Counters answer "is this working now". A lifetime total keeps looking
    /// healthy long after a radio has come unplugged.
    func testTurningRelayingOnAgainStartsTheTallyOver() async throws {
        let t = transport()
        let identity = try Identity()
        await t.setTransportEnabled(true, identity: identity)
        await t.countForward(bytes: 500)
        await t.setTransportEnabled(false)
        await t.setTransportEnabled(true, identity: identity)

        let counters = await t.relayCounters
        XCTAssertEqual(counters.packetsForwarded, 0)
        XCTAssertEqual(counters.bytesForwarded, 0)
    }
}
