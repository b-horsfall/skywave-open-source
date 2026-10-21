// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  RelayCounters.swift
//  ReticulumSwift
//
//  What a transport node has actually carried for other people.
//
//  Reticulum keeps routing tables but counts nothing, because `rnsd` runs on a
//  machine with a log. A relay running on somebody's phone in a canyon has
//  neither, and the only question its owner has — "is this doing anything?" —
//  cannot be answered from a routing table, which looks identical whether it
//  has forwarded a thousand packets or none.
//

import Foundation

/// A tally of relayed traffic.
///
/// Deliberately not persisted. These count what this node has carried *since it
/// started relaying*, which is the number that answers "is it working right
/// now"; a lifetime total would keep looking healthy long after a radio came
/// unplugged.
public struct RelayCounters: Sendable, Equatable {

    /// Packets passed from one interface to another on somebody else's behalf.
    public var packetsForwarded: Int = 0

    /// Bytes of those packets, as they went out.
    public var bytesForwarded: Int = 0

    /// Links this node is the middle of. Two people talking through this device
    /// is one entry — the number a relay's owner would recognise as
    /// "conversations I am carrying".
    public var linksCarried: Int = 0

    /// Announces re-broadcast, which is how the far side of a relay learns that
    /// the near side exists at all. On a quiet mesh this moves before anything
    /// else does, so it is the first sign a relay is working.
    public var announcesRelayed: Int = 0

    /// When something was last carried. `nil` means nothing yet — which is a
    /// different state from zero traffic an hour ago and reads differently on
    /// screen.
    public var lastForwardAt: Date?

    /// When relaying started, so a rate can be shown rather than only a total.
    public var since: Date?

    public init() {}

    public var hasCarriedAnything: Bool { packetsForwarded > 0 || announcesRelayed > 0 }
}
