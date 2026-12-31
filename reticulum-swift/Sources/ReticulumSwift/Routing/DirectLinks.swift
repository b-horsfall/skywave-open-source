// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Horsfall Labs LLC

import Foundation

/// Which per-peer links are up: Bluetooth, Multipeer and local network. Each
/// has exactly one device at the other end, so while it is up that device can
/// be reached over it. A radio or a server connection says no such thing.
///
/// Locked rather than an actor, so the transport changes it in the same step as
/// its own list of interfaces and a remove can't overtake an add.
final class DirectLinks: @unchecked Sendable {
    private let lock = NSLock()
    private var up: Set<String> = []

    func contains(_ id: String) -> Bool { lock.withLock { up.contains(id) } }

    func added(_ interface: any NetworkInterface) {
        switch interface.config.type {
        case .multipeerConnectivity, .ble, .autoInterface:
            lock.withLock { _ = up.insert(interface.id) }
        default:
            break
        }
    }

    func removed(_ id: String) { lock.withLock { _ = up.remove(id) } }
}
