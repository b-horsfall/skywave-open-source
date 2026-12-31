// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Horsfall Labs LLC

import Foundation

/// Which Multipeer links belong to which peer name, and who may add another.
///
/// A display name is only a claim, so a second link under a name already in use
/// joins the first instead of replacing it: both are served until one drops. A
/// peer that relaunched is reachable at once on its new link, and a stranger
/// using its name can't cut it off (#290).
struct NearbyPeerLinks<ID: Hashable> {
    /// `MCSession` holds eight peers including this device.
    static var maxLinks: Int { 7 }
    /// The live link plus the one replacing it after a relaunch.
    static var maxLinksPerName: Int { 2 }

    enum Added: Equatable { case newPeer, anotherLink, alreadyKnown }
    enum Removed: Equatable { case unknown, peerStillUp, peerGone }

    private var links: [String: [ID]] = [:]

    /// Links dropped because a send failed on them while the session said they
    /// weren't connected. Data can still arrive on one, but it can't carry an
    /// answer, so only a real connect brings it back.
    private var dead: Set<ID> = []

    var all: [ID] { links.values.flatMap { $0 } }

    func ids(for name: String) -> [ID] { links[name] ?? [] }

    func contains(_ id: ID, name: String) -> Bool { ids(for: name).contains(id) }

    func canJoinFromData(_ id: ID) -> Bool { !dead.contains(id) }

    mutating func markDead(_ id: ID) {
        // Every relaunch is a new ID, so don't let old ones pile up.
        if dead.count >= 64 { dead.removeAll() }
        dead.insert(id)
    }

    mutating func add(_ id: ID, name: String) -> Added {
        dead.remove(id)
        let current = ids(for: name)
        if current.contains(id) { return .alreadyKnown }
        links[name] = [id] + current  // newest first
        return current.isEmpty ? .newPeer : .anotherLink
    }

    mutating func remove(_ id: ID, name: String) -> Removed {
        dead.remove(id)
        guard contains(id, name: name) else { return .unknown }
        let rest = ids(for: name).filter { $0 != id }
        links[name] = rest.isEmpty ? nil : rest
        return rest.isEmpty ? .peerGone : .peerStillUp
    }

    mutating func removeAll() {
        links.removeAll()
        dead.removeAll()
    }

    /// Whether to accept an invitation from `name`. `connected` is how many
    /// peers the session already holds.
    func shouldAccept(from name: String, localName: String, connected: Int) -> Bool {
        !name.isEmpty
            && name != localName
            && connected < Self.maxLinks
            && ids(for: name).count < Self.maxLinksPerName
    }
}
