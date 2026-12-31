// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  ResourceWindow.swift
//  ReticulumSwift
//
//  Dynamic sliding window management for resource transfers.
//  Adapts window size based on transfer rate to optimize throughput.
//

import Foundation

/// Manages adaptive window sizing for resource transfers.
///
/// The window controls how many parts can be outstanding (requested but not
/// yet received) at any time. This provides flow control and adapts to
/// network conditions:
///
/// - **Fast connections** (>50 Kbps): Window expands to 75 parts after
///   sustained good performance
/// - **Normal connections**: Window varies between 2-10 parts
/// - **Very slow connections** (<2 Kbps): Window restricted to 4 parts max
///
/// The window adjusts based on:
/// - **Success**: All parts received → increase window
/// - **Timeout**: Part not acknowledged → decrease window
/// - **Transfer rate**: Measured bytes/second determines max ceiling
///
/// This matches the behavior of Python RNS Resource.py for interoperability.
public class ResourceWindow {

    // MARK: - Properties

    /// Current window size (number of parts that can be outstanding).
    private(set) var window: Int

    /// Minimum window size (never goes below this).
    private(set) var windowMin: Int

    /// Maximum window size (current ceiling based on performance).
    private(set) var windowMax: Int

    /// Whether the link has shown it is fast. Until it has, requests go out one
    /// round at a time as Python sends them, which is what a radio needs.
    private(set) var isFast = false

    /// Bytes per second over the last round that could be measured.
    private(set) var lastRoundRate: Double = 0

    /// The round rate at which the window last doubled.
    private var rateAtLastDoubling: Double = 0

    /// Number of consecutive fast rate rounds.
    private var fastRateRounds: Int = 0

    /// Number of consecutive very slow rate rounds.
    private var verySlowRateRounds: Int = 0

    /// Number of parts currently outstanding (requested but not received).
    private(set) var outstandingParts: Int = 0

    /// Highest consecutive completed part index (enables efficient requests).
    ///
    /// For example, if parts [0,1,2,5,6] are complete, height is 3 because
    /// parts 0-2 are consecutive. Part requests start from this height to
    /// avoid re-requesting already received parts.
    private(set) var consecutiveCompletedHeight: Int = 0

    // MARK: - Initialization

    /// Creates a new window manager with initial conservative settings.
    public init() {
        self.window = ResourceConstants.WINDOW_INITIAL
        self.windowMin = ResourceConstants.WINDOW_MIN
        self.windowMax = ResourceConstants.WINDOW_MAX_SLOW
    }

    /// What one transfer learned about a link, for the next one on it.
    public struct Learned: Sendable, Equatable {
        let window: Int
        let windowMin: Int
        let windowMax: Int
        let isFast: Bool
        let rateAtLastDoubling: Double
    }

    public var learned: Learned {
        Learned(window: window, windowMin: windowMin, windowMax: windowMax,
                isFast: isFast, rateAtLastDoubling: rateAtLastDoubling)
    }

    /// Start where the last transfer on this link left off.
    ///
    /// A file over 1 MB is one resource per megabyte, so without this every
    /// megabyte starts again at four parts. Python carries the window
    /// (`Link.last_resource_window`, Resource.py:219-224); the ceiling comes
    /// along here because it was earned the same way.
    public func adopt(_ learned: Learned) {
        window = learned.window
        windowMin = learned.windowMin
        windowMax = learned.windowMax
        isFast = learned.isFast
        rateAtLastDoubling = learned.rateAtLastDoubling
        if isFast { fastRateRounds = ResourceConstants.FAST_RATE_THRESHOLD }
    }

    // MARK: - Window Adjustment

    /// Adjusts window size after all requested parts are received.
    ///
    /// This is called when a batch of parts completes successfully. The window
    /// increases to request more parts in the next batch, improving throughput.
    ///
    /// Fast rate detection:
    /// One request round completed — every part asked for has arrived.
    ///
    /// **This is where the window grows.** Python does it in the
    /// `outstanding_parts == 0` branch of `receive_part`, once per round
    /// (Resource.py:907-913), and raises `window_min` with it once the gap
    /// exceeds the flexibility allowance.
    ///
    /// The port had the growth attached to `onAllPartsReceived`, which fires
    /// only when *every* part of the whole transfer has landed — by which point
    /// the transfer is over and a larger window buys nothing. So the window sat
    /// at `WINDOW_INITIAL` for the entire transfer: 4 parts in flight across all
    /// 277 of a medium photo, where the reference would have reached 10. It also
    /// meant `onTimeout` could only ever shrink, since nothing grew it back.
    ///
    /// On a fast round the window doubles instead, for as long as doubling
    /// keeps making the transfer faster. One part a round takes 70 round trips
    /// to reach the ceiling, and most files are finished by then.
    public func onRoundCompleted(transferRate: Double? = nil) {
        if let transferRate, transferRate > ResourceConstants.RATE_FAST,
           transferRate > rateAtLastDoubling * 1.25 {
            rateAtLastDoubling = transferRate
            window = min(window * 2, windowMax)
            updateWindowMin()
        } else if window < windowMax {
            window += 1
            if (window - windowMin) > (ResourceConstants.WINDOW_FLEXIBILITY - 1) {
                windowMin += 1
            }
        }

        // And the ceiling, which is the half that was missing.
        //
        // The rate machinery lived in `onAllPartsReceived`, which fires only
        // when *every* part of the transfer has landed. By then the window buys
        // nothing, so `windowMax` never moved off its initial
        // `WINDOW_MAX_SLOW` (10) and a fast bearer never unlocked
        // `WINDOW_MAX_FAST` (75) — roughly a seventh of the parts-per-round the
        // protocol allows, for the whole of every large attachment.
        //
        // Python does this in the same `outstanding_parts == 0` branch as the
        // growth above, once per round (Resource.py:925-935), which is what
        // makes the ceiling reachable while the transfer is still running.
        guard let transferRate else { return }
        lastRoundRate = transferRate

        // The guards below are Python's, structurally, and the differences from
        // what was here matter:
        //
        //  · Neither counter resets the other, and neither resets on a
        //    middling round. The port zeroed them in an `else` branch, so a
        //    single average round threw away three fast ones and the fast
        //    threshold — four consecutive rounds — became almost unreachable on
        //    a link with any variance at all.
        //  · The very-slow branch is gated on `fastRateRounds == 0`, so a link
        //    that has ever looked fast is never capped down to
        //    `WINDOW_MAX_VERY_SLOW` by one bad round.
        //  · Both counters stop at their threshold rather than climbing, so the
        //    ceiling is set exactly once in each direction.
        if transferRate > ResourceConstants.RATE_FAST,
           fastRateRounds < ResourceConstants.FAST_RATE_THRESHOLD {
            fastRateRounds += 1
            if fastRateRounds == ResourceConstants.FAST_RATE_THRESHOLD {
                windowMax = ResourceConstants.WINDOW_MAX_FAST
                isFast = true
            }
        }

        if fastRateRounds == 0,
           transferRate < ResourceConstants.RATE_VERY_SLOW,
           verySlowRateRounds < ResourceConstants.VERY_SLOW_RATE_THRESHOLD {
            verySlowRateRounds += 1
            if verySlowRateRounds == ResourceConstants.VERY_SLOW_RATE_THRESHOLD {
                windowMax = ResourceConstants.WINDOW_MAX_VERY_SLOW
                // Lowering the ceiling below the current window has to bring
                // the window down with it, or the receiver keeps asking for
                // more parts per round than it has just decided it can carry.
                if window > windowMax { window = windowMax }
                updateWindowMin()
            }
        }
    }

    /// Reduces window size after a timeout.
    ///
    /// When a part isn't acknowledged within the timeout period, it indicates
    /// congestion or packet loss. The window is halved to relieve pressure on
    /// the link.
    ///
    /// The window max is also reduced to prevent rapid re-expansion.
    public func onTimeout() {
        // One step down, not half.
        //
        // Halving was the port's own invention and it is punishing: a window
        // that reached 10 drops to 5, then 2, and `windowMin` is 2 — so three
        // timeouts on a lossy LoRa link pin the transfer at the minimum for
        // the rest of its life, with no way back up that a slow link will ever
        // reach. Python steps down by one and takes the ceiling with it
        // (Resource.py:629-634), which backs off without abandoning the
        // progress the window has already earned.
        //
        // The whole block is gated on `window > windowMin`, as Python's is:
        // at the floor a timeout changes nothing.
        guard window > windowMin else {
            fastRateRounds = 0
            verySlowRateRounds = 0
            return
        }

        window -= 1
        if windowMax > windowMin {
            windowMax -= 1
            if (windowMax - window) > (ResourceConstants.WINDOW_FLEXIBILITY - 1) {
                windowMax -= 1
            }
        }

        // Rate tracking is reset even though Python does not do it here. A link
        // that has just timed out has not earned the fast ceiling, and making
        // it re-earn one is the conservative direction on a radio.
        fastRateRounds = 0
        verySlowRateRounds = 0
    }

    /// Stop treating the link as fast: several requests in a row went
    /// unanswered, so whatever it was, it is not that now.
    public func onLinkStalled() {
        guard isFast else { return }
        isFast = false
        rateAtLastDoubling = 0
        fastRateRounds = 0
        windowMax = ResourceConstants.WINDOW_MAX_SLOW
        window = min(window, windowMax)
        updateWindowMin()
    }

    /// Updates window minimum based on current window size.
    ///
    /// The minimum tracks the window with some flexibility to prevent
    /// excessive oscillation. From RNS Resource.py:
    /// `window_min = max(1, window - WINDOW_FLEXIBILITY)`
    private func updateWindowMin() {
        windowMin = max(
            ResourceConstants.WINDOW_MIN,
            window - ResourceConstants.WINDOW_FLEXIBILITY
        )
    }

    // MARK: - Part Tracking

    /// Marks parts as requested (outstanding).
    ///
    /// Call this when parts are sent to the receiver but not yet acknowledged.
    ///
    /// - Parameter count: Number of parts being requested.
    public func markRequested(count: Int = 1) {
        outstandingParts += count
    }

    /// Begin a request round, replacing whatever was outstanding.
    ///
    /// **A round supersedes the last one; it does not add to it.**
    /// `getRequestRange` re-derives the parts still missing inside the window
    /// every time it is called, so a new request asks for the previous round's
    /// unarrived parts *again*, plus any that have since come into range.
    /// Counting them a second time is a leak with no reconciliation anywhere.
    ///
    /// That leak is the attachment stall. `Resource.handleIncomingPart` drives
    /// a transfer forward with one line —
    /// `if windowManager.outstanding < windowManager.currentWindow` — and
    /// nothing else asks for the next batch. `markReceived` takes one off per
    /// part that arrives, so each part that never arrives leaves its count
    /// behind for good. `WINDOW_INITIAL` is 4, so four lost parts across a
    /// whole transfer, in any combination, shut that gate permanently: no
    /// error, no timeout, no callback, the link still up. A 277-part photo over
    /// a lossy radio reaches four losses as a matter of course, which is why
    /// relaunching the app — and starting this counter at zero again — was the
    /// only known cure.
    ///
    /// `markRequested` keeps its additive meaning: it is a general primitive
    /// and the vendored tests pin that behaviour. This is the operation the
    /// receive path actually wants, named for what it does.
    public func beginRequestRound(count: Int) {
        outstandingParts = max(0, count)
    }

    /// Marks a part as received and updates consecutive height.
    ///
    /// Call this when a part is acknowledged by the receiver.
    ///
    /// - Parameters:
    ///   - index: Index of the received part.
    ///   - totalParts: Total number of parts in the resource.
    public func markReceived(index: Int, totalParts: Int) {
        outstandingParts = max(0, outstandingParts - 1)

        // Update consecutive height if this completes the next expected part
        if index == consecutiveCompletedHeight {
            consecutiveCompletedHeight += 1
        }
    }

    /// Updates consecutive completed height by scanning forward.
    ///
    /// Scans the parts array from the current height to find the highest
    /// consecutive completed index. This enables efficient part requests
    /// that skip already-received parts.
    ///
    /// For example:
    /// - Parts [0,1,2,5,6] → height 3 (parts 0-2 consecutive)
    /// - Parts [0,1,2,3,4,5] → height 6 (all consecutive)
    ///
    /// - Parameter parts: Array of booleans indicating which parts are complete.
    public func updateConsecutiveHeight(parts: [Bool]) {
        // Scan forward from current height
        while consecutiveCompletedHeight < parts.count && parts[consecutiveCompletedHeight] {
            consecutiveCompletedHeight += 1
        }
    }

    /// Calculates the range of parts to request in the next batch.
    ///
    /// Returns indices of parts to request, starting from the consecutive
    /// completed height and respecting the window size.
    ///
    /// For example, if height=3, window=4, and parts [3,4,6,7] are incomplete:
    /// - Returns [3, 4, 6, 7] (up to window size of 4)
    ///
    /// - Parameter parts: Array of booleans indicating which parts are complete.
    /// - Returns: Array of part indices to request.
    public func getRequestRange(parts: [Bool]) -> [Int] {
        var indices: [Int] = []

        // Start from consecutive height (skip already-received parts)
        var index = consecutiveCompletedHeight

        // Collect incomplete parts up to window size
        while index < parts.count && indices.count < window {
            if !parts[index] {
                indices.append(index)
            }
            index += 1
        }

        return indices
    }

    // MARK: - State Accessors

    /// Current window size.
    public var currentWindow: Int {
        window
    }

    /// Number of parts currently outstanding.
    public var outstanding: Int {
        outstandingParts
    }

    /// Highest consecutive completed part index.
    public var height: Int {
        consecutiveCompletedHeight
    }
}
