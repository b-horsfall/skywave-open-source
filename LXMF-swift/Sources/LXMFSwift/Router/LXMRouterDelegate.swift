// Copyright (c) 2026 Torlando Tech LLC.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  LXMRouterDelegate.swift
//  LXMFSwift
//
//  Delegate protocol for LXMRouter events.
//  Callbacks are invoked when messages are received, state changes, or failures occur.
//
//  Reference: Python LXMF delivery_callback and state change patterns
//

import Foundation

/// Delegate protocol for LXMRouter message delivery and state change events.
///
/// All delegate methods are called on the main actor to ensure UI-safe access.
/// Callbacks are invoked for incoming messages, outbound state changes, and failures.
@MainActor
public protocol LXMRouterDelegate: AnyObject, Sendable {

    /// Called when a message is received and validated.
    ///
    /// The message has already been validated (signature check passed),
    /// duplicate detection passed, stamp validated if required, and stored in database.
    ///
    /// - Parameters:
    ///   - router: The router that received the message
    ///   - message: The validated incoming message
    func router(_ router: LXMRouter, didReceiveMessage message: LXMessage)

    /// Called when a signal arrives: a read receipt, a typing mark, or
    /// whatever else `setSignalPrefixes` names. Its signature is verified, and
    /// it has not been stored. See LXMRouter+Signals.
    ///
    /// - Parameters:
    ///   - router: The router that received it
    ///   - signal: The unpacked message
    func router(_ router: LXMRouter, didReceiveSignal signal: LXMessage)

    /// Called when a message arrived and could not be saved.
    ///
    /// It was not confirmed to its sender or its mailbox, so it should come
    /// again; `didReceiveMessage` is not called for it.
    ///
    /// - Parameters:
    ///   - router: The router that received the message
    ///   - message: The message that was not kept
    ///   - error: What the database said
    func router(_ router: LXMRouter, didFailToSave message: LXMessage, error: Error)

    /// Called when an outbound message state changes.
    ///
    /// This is invoked for state transitions during delivery attempts,
    /// such as OUTBOUND -> SENDING -> SENT -> DELIVERED.
    ///
    /// - Parameters:
    ///   - router: The router managing the message
    ///   - message: The message with updated state
    func router(_ router: LXMRouter, didUpdateMessage message: LXMessage)

    /// Called when an outbound message delivery fails.
    ///
    /// This is invoked when all retry attempts are exhausted or
    /// the message is rejected/cancelled.
    ///
    /// - Parameters:
    ///   - router: The router managing the message
    ///   - message: The failed message
    ///   - reason: The error causing failure
    func router(_ router: LXMRouter, didFailMessage message: LXMessage, reason: LXMFError)


    /// Called when a delivery attempt is deferred and will be retried.
    ///
    /// The gap this fills: `didFailMessage` fires only once the whole retry
    /// budget is spent, which with `MAX_DELIVERY_ATTEMPTS = 8` and a
    /// `PATH_REQUEST_WAIT`-scaled backoff is about nine minutes away. Until
    /// then the only record of any attempt was `routerLogger.error`, which goes
    /// to os_log and needs a Mac and a cable to read — so a device log pulled in
    /// the field showed a message sitting at `.outbound` for five minutes with
    /// nothing anywhere saying whether it was being tried, why it was not
    /// arriving, or when it would give up. It looked identical to a hang.
    ///
    /// - Parameters:
    ///   - router: The router managing the message
    ///   - message: The message whose attempt was deferred
    ///   - attempt: Which attempt this was, 1-based
    ///   - maxAttempts: The budget it counts against
    ///   - retryIn: Seconds until the next attempt
    ///   - reason: Why this attempt did not go out
    func router(_ router: LXMRouter,
                didDeferDelivery message: LXMessage,
                attempt: Int,
                of maxAttempts: Int,
                retryIn: TimeInterval,
                reason: String)

    /// Called when a delivery proof is received for a sent message.
    ///
    /// This indicates the recipient has received the message. The message's
    /// state has been updated to `.delivered` in the database.
    ///
    /// - Parameters:
    ///   - router: The router managing the message
    ///   - messageHash: The hash of the delivered message (32 bytes)
    func router(_ router: LXMRouter, didConfirmDelivery messageHash: Data)

    /// Called as an outbound Resource transfer advances.
    ///
    /// Only messages large enough to need a Resource report this — a message
    /// that fits in one link packet is sent in one packet and has no meaningful
    /// progress to show. `partsSent` counts distinct parts put on the wire, so
    /// it never goes backwards and never exceeds `totalParts`.
    ///
    /// - Parameters:
    ///   - router: The router sending the message
    ///   - messageHash: The hash of the message being sent (32 bytes)
    ///   - partsSent: Parts transmitted so far
    ///   - totalParts: Parts the message was split into
    func router(_ router: LXMRouter,
                didAdvanceOutbound messageHash: Data,
                partsSent: Int,
                totalParts: Int)

    /// Called when propagation sync state changes.
    ///
    /// Provides progress updates during sync operations for UI display.
    ///
    /// - Parameters:
    ///   - router: The router performing the sync
    ///   - state: Current sync transfer state
    func router(_ router: LXMRouter, didUpdateSyncState state: PropagationTransferState)

    /// Called when propagation sync completes.
    ///
    /// - Parameters:
    ///   - router: The router that completed sync
    ///   - newMessages: Number of new messages received
    func router(_ router: LXMRouter, didCompleteSyncWithNewMessages newMessages: Int)
}

/// Default implementations for optional delegate methods.
///
/// Provides empty implementations so conformers only need to implement
/// the callbacks they care about.
@MainActor
public extension LXMRouterDelegate {

    /// Optional, for the same reason as deferrals: a delegate with no progress
    /// bar to draw has nothing to do with this.
    func router(_ router: LXMRouter,
                didAdvanceOutbound messageHash: Data,
                partsSent: Int,
                totalParts: Int) {}

    /// Optional: a delegate that does not care about deferrals need not say so.
    public func router(_ router: LXMRouter,
                       didDeferDelivery message: LXMessage,
                       attempt: Int,
                       of maxAttempts: Int,
                       retryIn: TimeInterval,
                       reason: String) {}

    func router(_ router: LXMRouter, didReceiveMessage message: LXMessage) {
        // Default: no-op
    }

    func router(_ router: LXMRouter, didReceiveSignal signal: LXMessage) {
        // Default: no-op
    }

    func router(_ router: LXMRouter, didFailToSave message: LXMessage, error: Error) {
        // Default: no action
    }

    func router(_ router: LXMRouter, didUpdateMessage message: LXMessage) {
        // Default: no-op
    }

    func router(_ router: LXMRouter, didFailMessage message: LXMessage, reason: LXMFError) {
        // Default: no-op
    }

    func router(_ router: LXMRouter, didConfirmDelivery messageHash: Data) {
        // Default: no-op
    }

    func router(_ router: LXMRouter, didUpdateSyncState state: PropagationTransferState) {
        // Default: no-op
    }

    func router(_ router: LXMRouter, didCompleteSyncWithNewMessages newMessages: Int) {
        // Default: no-op
    }
}
