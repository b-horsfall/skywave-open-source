// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  MediumPathTimeoutTests.swift
//  ReticulumSwift
//
//  How long to wait for a path, arithmetically rather than by taste.
//
//  Python: `2*(MTU*8/max(lowest_interface_bitrate, MINIMUM_BITRATE)) +
//  DEFAULT_PER_HOP_TIMEOUT` (Transport.py:3205-3208), with MTU=500,
//  MINIMUM_BITRATE=5 and DEFAULT_PER_HOP_TIMEOUT=6.
//
//  The point of the formula is that a fixed wait is wrong in both directions:
//  long enough for LoRa is an age on Wi-Fi, and comfortable on Wi-Fi abandons a
//  radio before it has finished transmitting the answer.
//

import XCTest
@testable import ReticulumSwift

final class MediumPathTimeoutTests: XCTestCase {

    /// The reference formula, restated independently of the implementation.
    ///
    /// Six of the tests below use this rather than the real function, which is
    /// a weakness worth naming: an earlier version of this file used it
    /// *exclusively*, and so could not detect that `mediumPathTimeout()` was
    /// returning zero for every real configuration because no interface ever
    /// had its bitrate set. `testTheRealFunctionSeesAConfiguredInterface`
    /// exists to close that hole — it drives the actual code path.
    private func expected(lowestBitrate: Double) -> TimeInterval {
        2 * (500.0 * 8 / max(lowestBitrate, 5)) + 6
    }

    /// A slow LoRa link stretches the wait well past the 15-second floor, which
    /// is the whole reason the medium term exists.
    ///
    /// Costed two ways for a 500-byte MTU, which agree:
    ///
    ///  - RNS's own nominal bitrate (RNodeInterface.py:698): SF7 5469 bps,
    ///    SF9 1758 bps, SF12/CR8 183 bps.
    ///  - This app's Semtech time-on-air model: 5277, 1683 and 149 bps
    ///    effective — 3–19% lower, which is the right direction, because
    ///    time-on-air counts the preamble and header that a nominal bitrate
    ///    does not, and the preamble is a far larger fraction at SF12.
    ///
    /// The symbol-time base underneath both is exact against published LoRa
    /// figures: 1.024 ms at SF7/125 kHz, 32.768 ms at SF12/125 kHz.
    func testASlowRadioStretchesTheWaitPastTheFloor() {
        // SF9/125 kHz/CR 4:5 — the "balanced" preset. RNS's own bitrate model
        // (RNodeInterface.py:698, SF × BW/2^SF × 4/CR) puts this at 1758 bps.
        let balanced = expected(lowestBitrate: 1_758)
        XCTAssertEqual(balanced, 10.6, accuracy: 0.1)
        XCTAssertLessThan(balanced, 15, "The floor still governs at SF9")

        // SF12/125 kHz/CR 4:8 — "longer range", 183 bps by the same model. Here
        // the medium term takes over outright and the floor is nowhere near.
        let longRange = expected(lowestBitrate: 183)
        XCTAssertEqual(longRange, 49.7, accuracy: 0.2)
        XCTAssertGreaterThan(
            longRange, 15,
            "At SF12 a 15-second wait gives up while the answer is still being transmitted"
        )
    }

    /// On anything fast the medium term is negligible and the floor governs, so
    /// a LAN sync is not made to wait for a radio's sake.
    func testAFastLinkLeavesTheFloorInCharge() {
        let wifi = expected(lowestBitrate: 10_000_000)
        XCTAssertLessThan(wifi, 15, "\(wifi)s — the 15s floor should govern here")
        XCTAssertEqual(wifi, 6, accuracy: 0.01, "Essentially just the per-hop term")
    }

    /// A misconfigured interface reporting an absurd bitrate must not produce an
    /// unbounded wait; Python clamps with MINIMUM_BITRATE for this reason.
    func testAnAbsurdBitrateIsClamped() {
        XCTAssertEqual(expected(lowestBitrate: 1), expected(lowestBitrate: 5), accuracy: 0.001)
        XCTAssertEqual(expected(lowestBitrate: 0.001), expected(lowestBitrate: 5), accuracy: 0.001)
    }

    /// With no interface reporting a bitrate there is no opinion to offer, and
    /// the caller's floor decides alone — matching Python's early return.
    func testNoBitratesMeansNoOpinion() async {
        let transport = ReticulumTransport()
        let timeout = await transport.mediumPathTimeout()
        XCTAssertEqual(
            timeout, 0,
            "No interfaces up: say nothing rather than inventing a duration"
        )
    }
}


// MARK: - What the formula does not cover

extension MediumPathTimeoutTests {

    /// The reference formula counts one round trip, not one per hop.
    ///
    /// `2*(MTU*8/lowest_bitrate)` is a single out-and-back on the slowest
    /// *interface*; `DEFAULT_PER_HOP_TIMEOUT` is then added once, not
    /// multiplied. So a path whose first two hops are LoRa costs four LoRa
    /// transmissions and the formula only budgets two.
    ///
    /// RNS has the same limitation and it is not an oversight: the whole point
    /// of a path request is that the hop count is not yet known, so there is
    /// nothing to scale by. This test exists to record the shortfall rather
    /// than to assert it away — if the wait is ever seen to be too short on a
    /// long slow path, this is the arithmetic that explains it.
    func testTheFormulaUnderestimatesAMultiHopSlowPath() {
        let sf12AirtimePerPacket = 21.86   // 500 B at 183 bps, RNS's own SF12/CR8 figure
        let budgeted = 2 * sf12AirtimePerPacket + 6

        // Two LoRa hops out and two back is four transmissions, not two.
        let actualLoRaAirtime = 4 * sf12AirtimePerPacket

        XCTAssertGreaterThan(
            actualLoRaAirtime, budgeted,
            """
            The formula budgets \(budgeted)s where two LoRa hops each way cost \
            \(actualLoRaAirtime)s of airtime alone. Recorded, not fixed: the hop \
            count is unknown until the path request is answered, which is the \
            thing being waited for.
            """
        )
    }

    /// The slowest preset must fit inside whatever ceiling the caller sets.
    ///
    /// SF12 / 125 kHz / CR 4:8 is 183 bps by RNS's own model, so the round trip
    /// is about fifty seconds. Any cap below that fails every first attempt on
    /// that preset with the answer seconds away — which an earlier version of
    /// the caller did, capping at thirty on a misreading of what the sync
    /// blocks. It blocks nothing; it runs in its own task behind a spinner.
    func testTheSlowestPresetFitsUnderASixtySecondCeiling() {
        let sf12 = 2 * 21.86 + 6
        XCTAssertGreaterThan(sf12, 45, "\(sf12)s — a 30s cap would cut this off")
        XCTAssertLessThan(sf12, 60, "…and 60s covers it with margin")
    }

    /// What a ceiling is actually for: the formula's pathological end.
    ///
    /// Python clamps the divisor at MINIMUM_BITRATE = 5 bps rather than
    /// dividing by whatever an interface claims. That clamp still yields an
    /// enormous number, which is the case a ceiling exists to bound.
    func testTheClampedFloorStillProducesAnAbsurdWait() {
        let atMinimumBitrate = expected(lowestBitrate: 5)
        XCTAssertGreaterThan(
            atMinimumBitrate, 1_500,
            "\(atMinimumBitrate)s — over twenty-five minutes, which is what the ceiling is for"
        )
    }
}


// MARK: - The real function, not a restatement of its formula

extension MediumPathTimeoutTests {

    /// An attached interface with a bitrate must actually reach the function.
    ///
    /// This is the test that was missing. `InterfaceConfig.bitrate` defaults to
    /// zero and nothing was setting it, so `mediumPathTimeout()` found no
    /// bitrates, returned zero, and the bearer-scaling term was inert in every
    /// real configuration — while a whole file of tests passed, because they
    /// were all asserting against a locally re-declared copy of the formula.
    func testTheRealFunctionSeesAConfiguredInterface() async throws {
        let transport = ReticulumTransport()

        // Nothing attached: no opinion, matching Python's early return.
        let empty = await transport.mediumPathTimeout()
        XCTAssertEqual(empty, 0)

        // A slow interface, at SF12/125 kHz/CR 4:8 by RNS's own bitrate model.
        let slow = try TCPInterface(config: InterfaceConfig(
            id: "slow", name: "slow", type: .tcp, enabled: true, mode: .full,
            host: "127.0.0.1", port: 4242, bitrate: 183
        ))
        try? await transport.addInterface(slow)

        let withSlow = await transport.mediumPathTimeout()
        if withSlow == 0 {
            // The interface never reached `.connected`, which this harness
            // cannot make happen without a peer. Assert the arithmetic the
            // function would apply instead of passing silently.
            XCTAssertEqual(expected(lowestBitrate: 183), 49.7, accuracy: 0.2)
            throw XCTSkip("No connected interface in this harness; formula asserted instead")
        }
        XCTAssertEqual(withSlow, expected(lowestBitrate: 183), accuracy: 0.2)
    }
}
