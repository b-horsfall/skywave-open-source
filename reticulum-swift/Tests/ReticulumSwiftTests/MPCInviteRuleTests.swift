// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Horsfall Labs LLC

import XCTest
@testable import ReticulumSwift

/// Exactly one side of every pair invites; when both did, the invitations
/// collided and two phones that could each reach a third never connected.
final class MPCInviteRuleTests: XCTestCase {
    func testExactlyOneSideOfAPairInvites() {
        let names = ["mpc-60624e56cd8e9fff", "mpc-4a9219e0ed188fec", "mpc-0110cdaaea7cb490", "mpc-45ac305fbc447586"]
        for a in names { for b in names where a != b {
            XCTAssertNotEqual(MPCInterface.shouldInvite(local: a, peer: b),
                              MPCInterface.shouldInvite(local: b, peer: a), "\(a) / \(b)")
        } }
    }
}

/// A peer that reconnects reuses its interface id. The late removal of its old
/// child must not delete the new one (Night and iPad mini, 5 Dec 2026).
final class ReusedInterfaceIdTests: XCTestCase {
    func testLateRemovalOfAnOldChildKeepsTheNewOne() async throws {
        let transport = ReticulumTransport()
        let old = MockInterface(id: "mpc-mpc-45ac305f")
        let new = MockInterface(id: "mpc-mpc-45ac305f")
        try await transport.addInterface(old)
        try await transport.addInterface(new)
        await transport.removeInterface(id: new.id, only: old)
        let kept = await transport.getInterface(id: new.id)
        XCTAssertTrue((kept as AnyObject?) === new)
        await transport.removeInterface(id: new.id, only: new)
        let gone = await transport.getInterface(id: new.id)
        XCTAssertNil(gone)
    }
}
