// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  CollectMailTests.swift
//  LXMFSwiftTests
//

import XCTest
@testable import LXMFSwift
import ReticulumSwift

/// `collectMail(from:)`: a sync with a node other than the one this router
/// sends through.
final class CollectMailTests: XCTestCase {

    @MainActor
    private final class Listener: LXMRouterDelegate {
        var states = 0
        func router(_ router: LXMRouter, didUpdateSyncState state: PropagationTransferState) { states += 1 }
    }

    private func makeRouter() async throws -> LXMRouter {
        let path = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-collect-tests-\(UUID().uuidString).db").path
        addTeardownBlock { try? FileManager.default.removeItem(atPath: path) }
        return try await LXMRouter(identity: Identity(), databasePath: path)
    }

    /// It asks the node it was given: with nothing set to send through, the
    /// ordinary sync stops at "not set" and this one gets as far as the
    /// transport. The outbound node is not touched either way.
    func testCollectingUsesTheGivenNodeAndLeavesTheOutboundOneAlone() async throws {
        let router = try await makeRouter()
        do {
            _ = try await router.collectMail(from: Data(repeating: 0xAB, count: 16))
            XCTFail("There is no transport to collect over")
        } catch LXMFError.linkFailed("Transport not available") {
        }
        var outbound = await router.outboundPropagationNode
        XCTAssertNil(outbound)

        let own = Data(repeating: 0x5C, count: 16)
        await router.setOutboundPropagationNode(own)
        _ = try? await router.collectMail(from: Data(repeating: 0xAB, count: 16))
        outbound = await router.outboundPropagationNode
        XCTAssertEqual(outbound, own)
    }

    /// The delegate hears nothing about it, and hears the next ordinary sync.
    func testCollectingIsQuietAndTheNextSyncIsNot() async throws {
        let router = try await makeRouter()
        let transport = ReticulumTransport()
        await router.setTransport(transport)
        let listener = await Listener()
        await router.setDelegate(listener)

        _ = try? await router.collectMail(from: Data(repeating: 0xAB, count: 16))
        try await Task.sleep(for: .milliseconds(100))
        var heard = await listener.states
        XCTAssertEqual(heard, 0)
        let quiet = await router.syncIsQuiet
        XCTAssertFalse(quiet, "A failed collection must not silence the syncs after it")

        await router.setOutboundPropagationNode(Data(repeating: 0x5C, count: 16))
        try? await router.syncFromPropagationNode()
        try await Task.sleep(for: .milliseconds(100))
        heard = await listener.states
        XCTAssertGreaterThan(heard, 0)
    }
}
