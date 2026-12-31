// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Horsfall Labs LLC

import Foundation

/// Hands framework callbacks to an async handler one at a time, in the order
/// they came.
///
/// A task per callback gives no such promise. A packet handled after the
/// disconnect that followed it brought a dead peer back, and nothing removed it
/// again.
final class NearbyEventQueue<Event>: @unchecked Sendable {
    private let continuation: AsyncStream<Event>.Continuation

    init(_ handle: @escaping @Sendable (Event) async -> Void) {
        let (stream, continuation) = AsyncStream<Event>.makeStream()
        self.continuation = continuation
        Task {
            for await event in stream { await handle(event) }
        }
    }

    func add(_ event: Event) { continuation.yield(event) }

    deinit { continuation.finish() }
}
