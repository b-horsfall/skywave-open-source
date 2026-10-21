// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  RNodeRadioValidationTests.swift
//  ReticulumSwiftTests
//
//  Tests for RNodeInterface.validateRadioEcho — the comparison of the radio
//  parameters an RNode echoes back against the ones that were pushed to it.
//

#if canImport(CoreBluetooth)
import XCTest
@testable import ReticulumSwift

final class RNodeRadioValidationTests: XCTestCase {

    // MARK: - Fixtures

    /// The configuration under test: 915.000 MHz, 125 kHz, SF12, CR4/8.
    private let config = RadioConfig(
        frequency: 915_000_000,
        bandwidth: 125_000,
        txPower: 17,
        spreadingFactor: 12,
        codingRate: 8
    )

    /// Run the comparison with every echo matching `config` except those overridden.
    ///
    /// Defaults are the *correct* echoes, so each test names only the one
    /// parameter it is perturbing and any failure is unambiguously attributable.
    private func validate(
        frequency: UInt32? = 915_000_000,
        bandwidth: UInt32? = 125_000,
        txPower: UInt8? = 17,
        spreadingFactor: UInt8? = 12,
        codingRate: UInt8? = 8,
        state: UInt8? = RNodeConstants.RADIO_STATE_ON
    ) throws {
        try RNodeInterface.validateRadioEcho(
            config: config,
            frequency: frequency,
            bandwidth: bandwidth,
            txPower: txPower,
            spreadingFactor: spreadingFactor,
            codingRate: codingRate,
            state: state
        )
    }

    /// Assert the call fails with `radioConfigFailed` whose reason contains every
    /// fragment given — used to pin down that the message names both values.
    private func assertFails(
        containing fragments: [String],
        file: StaticString = #filePath,
        line: UInt = #line,
        _ body: () throws -> Void
    ) {
        do {
            try body()
            XCTFail("Expected validation to fail, but it passed", file: file, line: line)
        } catch let error as RNodeError {
            guard case .radioConfigFailed(let reason) = error else {
                return XCTFail("Expected .radioConfigFailed, got \(error)", file: file, line: line)
            }
            for fragment in fragments {
                XCTAssertTrue(
                    reason.contains(fragment),
                    "Reason \"\(reason)\" does not mention \"\(fragment)\"",
                    file: file, line: line
                )
            }
        } catch {
            XCTFail("Expected RNodeError, got \(error)", file: file, line: line)
        }
    }

    // MARK: - Happy path

    func testMatchingEchoValidates() {
        XCTAssertNoThrow(try validate())
    }

    // MARK: - Coding rate

    /// The regression this file exists for.
    ///
    /// Before the fix, `rCr` was parsed from CMD_CR and never compared, so a
    /// radio running CR4/5 against a configuration asking for CR4/8 validated
    /// clean and reported connected. Two such radios cannot decode each other,
    /// and nothing anywhere says so.
    func testCodingRateMismatchIsRejected() {
        assertFails(containing: ["Coding rate", "4/8", "4/5"]) {
            try validate(codingRate: 5)
        }
    }

    func testCodingRateMismatchIsRejectedForEveryOtherRate() {
        // 4/8 configured; each of the three other legal rates must be caught.
        for echoed: UInt8 in [5, 6, 7] {
            assertFails(containing: ["Coding rate", "4/8", "4/\(echoed)"]) {
                try validate(codingRate: echoed)
            }
        }
    }

    func testMissingCodingRateEchoIsRejected() {
        // Fatal for the same reason as the other five: a firmware that does not
        // answer CMD_CR would otherwise reintroduce the silent mismatch.
        assertFails(containing: ["coding rate"]) {
            try validate(codingRate: nil)
        }
    }

    func testMatchingCodingRateValidatesAtEveryLegalRate() {
        for rate: UInt8 in [5, 6, 7, 8] {
            let cfg = RadioConfig(
                frequency: 915_000_000, bandwidth: 125_000,
                txPower: 17, spreadingFactor: 12, codingRate: rate
            )
            XCTAssertNoThrow(
                try RNodeInterface.validateRadioEcho(
                    config: cfg,
                    frequency: 915_000_000, bandwidth: 125_000,
                    txPower: 17, spreadingFactor: 12,
                    codingRate: rate, state: RNodeConstants.RADIO_STATE_ON
                ),
                "CR 4/\(rate) echoed back unchanged should validate"
            )
        }
    }

    // MARK: - The four parameters that were already checked

    func testFrequencyMismatchIsRejected() {
        assertFails(containing: ["Frequency", "915000000", "914000000"]) {
            try validate(frequency: 914_000_000)
        }
    }

    func testFrequencyWithinToleranceValidates() {
        // 100 Hz tolerance, matching the reference (RNodeInterface.py:671).
        XCTAssertNoThrow(try validate(frequency: 915_000_100))
        XCTAssertNoThrow(try validate(frequency: 914_999_900))
    }

    func testFrequencyJustOutsideToleranceIsRejected() {
        assertFails(containing: ["Frequency"]) {
            try validate(frequency: 915_000_101)
        }
    }

    func testBandwidthMismatchIsRejected() {
        assertFails(containing: ["Bandwidth", "125000", "250000"]) {
            try validate(bandwidth: 250_000)
        }
    }

    func testTxPowerMismatchIsRejected() {
        assertFails(containing: ["TX power", "17", "22"]) {
            try validate(txPower: 22)
        }
    }

    func testSpreadingFactorMismatchIsRejected() {
        assertFails(containing: ["Spreading factor", "12", "7"]) {
            try validate(spreadingFactor: 7)
        }
    }

    func testRadioStateOffIsRejected() {
        assertFails(containing: ["Radio state"]) {
            try validate(state: RNodeConstants.RADIO_STATE_OFF)
        }
    }

    // MARK: - Missing echoes

    func testMissingEchoesAreRejected() {
        assertFails(containing: ["frequency"]) { try validate(frequency: nil) }
        assertFails(containing: ["bandwidth"]) { try validate(bandwidth: nil) }
        assertFails(containing: ["TX power"]) { try validate(txPower: nil) }
        assertFails(containing: ["spreading factor"]) { try validate(spreadingFactor: nil) }
        assertFails(containing: ["radio state"]) { try validate(state: nil) }
    }
}

#endif // canImport(CoreBluetooth)
