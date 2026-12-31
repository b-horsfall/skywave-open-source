// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Horsfall Labs LLC

#if canImport(MultipeerConnectivity)
import Foundation
import MultipeerConnectivity
import ObjectiveC

/// Counts the `MCSession`s Hail has made and the ones still in memory.
///
/// Nine were alive in the crash report behind #239, where one is expected. The
/// count drops when the session object is really freed, not when Hail asks for
/// it, so a pile-up shows whoever is holding on: Hail or the framework.
public enum MPCSessionCount {
    private static let lock = NSLock()
    nonisolated(unsafe) private static var _opened = 0
    nonisolated(unsafe) private static var _live = 0
    nonisolated(unsafe) private static var key: UInt8 = 0

    public static var opened: Int { lock.withLock { _opened } }
    public static var live: Int { lock.withLock { _live } }

    /// Freed along with the session it is attached to.
    private final class Token {
        deinit {
            let live = lock.withLock { () -> Int in _live -= 1; return _live }
            MPCLog(category: "MPCSessionCount").info("Session freed, \(live) in memory")
        }
    }

    static func track(_ session: MCSession) {
        let (opened, live) = lock.withLock { () -> (Int, Int) in
            _opened += 1
            _live += 1
            return (_opened, _live)
        }
        objc_setAssociatedObject(session, &key, Token(), .OBJC_ASSOCIATION_RETAIN_NONATOMIC)
        MPCLog(category: "MPCSessionCount").info("Session opened, \(live) in memory, \(opened) since launch")
    }
}
#endif
