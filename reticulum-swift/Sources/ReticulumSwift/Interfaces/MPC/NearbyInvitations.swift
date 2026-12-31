// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Horsfall Labs LLC

import Foundation

/// When to invite each Multipeer peer in range.
///
/// Holds two rules (#239). One invitation at a time per peer: two in flight set
/// up two connections to the same device at once. And a peer that keeps failing
/// is tried less and less often, up to a minute apart, instead of every two
/// seconds for as long as it is in range.
struct NearbyInvitations<ID: Hashable> {
    enum Next: Equatable {
        case invite
        /// Not yet: ask again after this many seconds.
        case wait(TimeInterval)
        /// Not yet, and a retry that is soon enough is already scheduled.
        case alreadyWaiting
    }

    /// Passed to `invitePeer`.
    static var timeout: TimeInterval { 30 }
    /// How long an invitation with no outcome blocks another: its timeout, and
    /// a little for the outcome to be reported.
    static var inFlight: TimeInterval { timeout + 5 }

    private struct Peer {
        var invitedAt: Date?
        var notBefore: Date?
        var retryAt: Date?
        var failures = 0
    }
    private var peers: [ID: Peer] = [:]

    var count: Int { peers.count }

    /// The peer came into range. A fresh sighting is worth a prompt try.
    mutating func found(_ id: ID) {
        peers[id, default: Peer()].failures = 0
        peers[id]?.notBefore = nil
    }

    /// The peer went out of range. An invitation still in flight is remembered,
    /// in case the peer is seen again before it ends.
    mutating func lost(_ id: ID, now: Date) {
        if !isInFlight(id, now: now) { peers[id] = nil }
    }

    mutating func connected(_ id: ID) { peers[id] = nil }

    /// An invitation failed, or a connected peer dropped. Two seconds, then
    /// double each time.
    mutating func ended(_ id: ID, now: Date) {
        var peer = peers[id] ?? Peer()
        peer.invitedAt = nil
        peer.notBefore = now.addingTimeInterval(min(60, Double(2 << min(peer.failures, 5))))
        peer.failures += 1
        peers[id] = peer
    }

    /// True once an invitation has gone `inFlight` with no outcome. The
    /// framework doesn't always report one.
    func isOverdue(_ id: ID, now: Date) -> Bool {
        peers[id]?.invitedAt != nil && !isInFlight(id, now: now)
    }

    /// Peers with an invitation that may still be open.
    func inFlight(now: Date) -> [ID] { peers.keys.filter { isInFlight($0, now: now) } }

    mutating func removeAll() { peers.removeAll() }

    /// `.invite` counts as sent; `.wait` counts as scheduled.
    mutating func next(_ id: ID, now: Date) -> Next {
        var peer = peers[id] ?? Peer()
        defer { peers[id] = peer }
        if let retryAt = peer.retryAt, retryAt <= now { peer.retryAt = nil }

        var due = peer.notBefore ?? now
        if let invitedAt = peer.invitedAt {
            due = max(due, invitedAt.addingTimeInterval(Self.inFlight))
        }
        guard due > now else {
            peer.invitedAt = now
            return .invite
        }
        if let retryAt = peer.retryAt, retryAt <= due { return .alreadyWaiting }
        peer.retryAt = due
        return .wait(due.timeIntervalSince(now))
    }

    private func isInFlight(_ id: ID, now: Date) -> Bool {
        guard let invitedAt = peers[id]?.invitedAt else { return false }
        return now.timeIntervalSince(invitedAt) < Self.inFlight
    }
}
