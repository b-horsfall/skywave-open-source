// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Horsfall Labs LLC

import Foundation
#if canImport(CoreBluetooth)
import CoreBluetooth
#endif

/// Whether this app may ask for its Bluetooth connections back after the system
/// ended it.
///
/// CoreBluetooth raises an exception, which ends the app, when a central is
/// made with a restore identifier and the app's Info.plist doesn't list
/// `bluetooth-central` under `UIBackgroundModes`. The iPhone app lists it. An
/// app that doesn't is never woken for Bluetooth, so the identifier would do
/// nothing for it anyway.
public enum BluetoothRestoration {
    static func isAllowed(backgroundModes: [String]?) -> Bool {
        #if os(macOS)
        // A Mac app has no background modes, and CoreBluetooth asks for none.
        return true
        #else
        return backgroundModes?.contains("bluetooth-central") == true
        #endif
    }

    #if canImport(CoreBluetooth)
    /// The options for a central that goes by `identifier`, for the app that is
    /// running.
    public static func options(identifier: String) -> [String: Any]? {
        let modes = Bundle.main.object(forInfoDictionaryKey: "UIBackgroundModes") as? [String]
        return isAllowed(backgroundModes: modes) ? [CBCentralManagerOptionRestoreIdentifierKey: identifier] : nil
    }
    #endif
}
