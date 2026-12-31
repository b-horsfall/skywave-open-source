// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Horsfall Labs LLC

import Foundation

/// Decides which of two links claiming the same peer identity to send on.
///
/// The mesh handshake is a bare 16-byte identity that anyone in range can
/// repeat, so a second link naming a peer we already reach proves nothing. The
/// working link keeps its place, the newcomer (the contender) is served beside
/// it, and it takes over only once the working link has gone quiet. A real peer
/// that restarted leaves its old link silent; a peer that is still there keeps
/// answering on the link it uses. Nothing here changes the wire format.
///
/// This stops a claimant from cutting off a live peer. It can't prove who the
/// claimant is; that would need a signed handshake.
struct LinkContention {

    struct Timing: Sendable {
        /// Quiet time on the working link before the contender may replace it.
        /// Longer than one 15 s keepalive interval.
        var primarySilence: TimeInterval = 20
        /// How long packets go out on both links.
        var mirrorWindow: TimeInterval = 60
        /// How long keepalives go only to a contender the tie-break prefers, so
        /// the other side can see the losing link fall quiet. Kept short of the
        /// 45 s after which a peer that hears nothing drops us.
        var soleKeepaliveWindow: TimeInterval = 25
        /// Minimum gap between two such windows, so repeated claims can't
        /// starve the real peer of keepalives.
        var soleKeepaliveCooldown: TimeInterval = 120
        /// How often the decision is re-checked.
        var checkInterval: TimeInterval = 2
    }

    /// What shows that the peer still uses the working link.
    enum Evidence {
        /// Both links go the same way: a restarted peer sends nothing at all on
        /// its old one.
        case anyTraffic
        /// One link each way: a peer deciding the same question sends packets on
        /// both but keepalives only on the link it prefers.
        case keepaliveOnly
    }

    let timing: Timing
    let evidence: Evidence
    let startedAt: Date
    let contenderIsOutgoing: Bool
    /// Keep listening on the old link after a switch (it is the remote's own
    /// connection, which we can't drop).
    let keepOldAsReceiveLeg: Bool
    /// Send keepalives only to the contender for `soleKeepaliveWindow`.
    let prefersContenderKeepalive: Bool

    private var primaryHeard: Date
    private var contenderHeard: Date?

    init(timing: Timing, evidence: Evidence, contenderIsOutgoing: Bool,
         keepOldAsReceiveLeg: Bool, prefersContenderKeepalive: Bool, now: Date) {
        self.timing = timing
        self.evidence = evidence
        self.contenderIsOutgoing = contenderIsOutgoing
        self.keepOldAsReceiveLeg = keepOldAsReceiveLeg
        self.prefersContenderKeepalive = prefersContenderKeepalive
        self.startedAt = now
        self.primaryHeard = now
    }

    mutating func heardPrimary(isKeepalive: Bool, now: Date) {
        if isKeepalive || evidence == .anyTraffic { primaryHeard = now }
    }

    mutating func heardContender(now: Date) { contenderHeard = now }

    /// The working link has gone quiet and the contender has not.
    func contenderShouldTakeOver(now: Date) -> Bool {
        guard let contenderHeard else { return false }
        return now.timeIntervalSince(primaryHeard) > timing.primarySilence
            && now.timeIntervalSince(contenderHeard) <= timing.primarySilence
    }

    func isMirroring(now: Date) -> Bool {
        now.timeIntervalSince(startedAt) < timing.mirrorWindow
    }

    func keepaliveSkipsPrimary(now: Date) -> Bool {
        prefersContenderKeepalive && now.timeIntervalSince(startedAt) < timing.soleKeepaliveWindow
    }
}
