// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

import Foundation

/// What a stock relaying node still accepts of one address's announces on one
/// interface, counted the way the node counts it.
///
/// RNS 1.6.2 takes one announce an hour per address, forgives five that come
/// sooner, then ignores the address until an hour after the last one it took
/// (`AnnounceRateTable.check_and_update`, Storage.py; the defaults are
/// `DEFAULT_AR_TARGET` and `DEFAULT_AR_GRACE`, Interface.py).
struct AnnounceAllowance {
    static let target: TimeInterval = 3600
    static let grace = 5

    private var lastAccepted: Date?
    private var early = 0
    private var blockedUntil = Date.distantPast

    mutating func recordSent(at now: Date) {
        guard now > blockedUntil else { return }
        guard let last = lastAccepted else {
            lastAccepted = now
            return
        }
        let tooSoon = now.timeIntervalSince(last) < Self.target
        early = tooSoon ? early + 1 : max(0, early - 1)
        if early > Self.grace {
            blockedUntil = last.addingTimeInterval(Self.target)
        } else {
            lastAccepted = now
        }
    }

    /// When an announce that was held back may go out.
    ///
    /// Leaves one early announce unused, so sending a held one never costs the
    /// next reconnect its place.
    var heldAnnounceMayGoAt: Date {
        guard let last = lastAccepted, early >= Self.grace - 1 else { return .distantPast }
        return last.addingTimeInterval(Self.target)
    }
}
