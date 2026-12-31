// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Horsfall Labs LLC

import Foundation

/// One outstanding request whose answer arrives at a callback.
///
/// A CoreBluetooth read has no timeout, and a continuation parked on one ignores
/// cancellation, so a device that never answered held the caller forever, past
/// any timeout wrapped around it (#291). Here cancelling the task ends the wait,
/// and a second request ends the first one rather than losing it.
final class PendingReply<Value: Sendable>: @unchecked Sendable {
    private let lock = NSLock()
    private var waiter: (id: UInt64, continuation: CheckedContinuation<Value, Error>)?
    private var nextId: UInt64 = 0

    /// Register, run `start`, and wait for `resolve`.
    func wait(start: () -> Void) async throws -> Value {
        let id = lock.withLock { nextId &+= 1; return nextId }
        return try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Value, Error>) in
                lock.lock()
                // The cancellation handler may already have run and found nothing.
                if Task.isCancelled {
                    lock.unlock()
                    continuation.resume(throwing: CancellationError())
                    return
                }
                let superseded = waiter
                waiter = (id, continuation)
                lock.unlock()
                superseded?.continuation.resume(throwing: CancellationError())
                start()
            }
        } onCancel: {
            lock.lock()
            guard let current = waiter, current.id == id else { lock.unlock(); return }
            waiter = nil
            lock.unlock()
            current.continuation.resume(throwing: CancellationError())
        }
    }

    /// Answer the outstanding request, if there is one.
    func resolve(_ result: Result<Value, Error>) {
        lock.lock()
        let current = waiter
        waiter = nil
        lock.unlock()
        current?.continuation.resume(with: result)
    }
}
