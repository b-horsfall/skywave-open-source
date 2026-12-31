// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Horsfall Labs LLC

// CoreBluetooth ends an app that uses a restore identifier without declaring
// the background mode, so nothing but the declared mode may allow one.

#if !os(macOS)
import XCTest
@testable import ReticulumSwift

final class BluetoothRestorationTests: XCTestCase {
    func testOnlyTheDeclaredModeAllowsAnIdentifier() {
        XCTAssertTrue(BluetoothRestoration.isAllowed(backgroundModes: ["fetch", "bluetooth-central"]))
        XCTAssertFalse(BluetoothRestoration.isAllowed(backgroundModes: nil))
        XCTAssertFalse(BluetoothRestoration.isAllowed(backgroundModes: []))
        XCTAssertFalse(BluetoothRestoration.isAllowed(backgroundModes: ["fetch", "bluetooth-peripheral"]))
    }
}
#endif
