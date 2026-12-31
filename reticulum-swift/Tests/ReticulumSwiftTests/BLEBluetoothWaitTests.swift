// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Horsfall Labs LLC

// When a transport that is connecting to nothing yet should be left alone. The
// supervisor in `RNodeInterface` discards one that is stuck, and used to take a
// wait for Bluetooth for that. The rest of the path needs CoreBluetooth objects
// a test cannot make.

#if canImport(CoreBluetooth)
import CoreBluetooth
import XCTest
@testable import ReticulumSwift

final class BLEBluetoothWaitTests: XCTestCase {

    private func waits(_ bluetooth: CBManagerState?, pending: Bool = true) -> Bool {
        BLETransport.isWaitingForBluetooth(pendingConnect: pending, bluetooth: bluetooth)
    }

    func testBluetoothSwitchedOffIsAWait() {
        XCTAssertTrue(waits(.poweredOff))
    }

    /// Bluetooth is back and the callback that starts the attempt has not run.
    func testBluetoothJustBackIsStillAWait() {
        XCTAssertTrue(waits(.poweredOn))
    }

    func testStatesThatPromiseNothingAreLeftToTheSupervisor() {
        for state: CBManagerState? in [.unknown, .resetting, .unauthorized, .unsupported, nil] {
            XCTAssertFalse(waits(state), "\(String(describing: state?.rawValue))")
        }
    }

    func testNothingPendingIsNotAWait() {
        XCTAssertFalse(waits(.poweredOff, pending: false))
        XCTAssertFalse(waits(.poweredOn, pending: false))
    }
}
#endif
