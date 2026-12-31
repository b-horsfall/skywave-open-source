// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Horsfall Labs LLC

#if canImport(MultipeerConnectivity)
import MultipeerConnectivity
import XCTest
@testable import ReticulumSwift

/// #239: sessions must not pile up. These count `MCSession` objects still in
/// memory, so they need a Mac, a simulator or a phone.
final class MPCSessionLifetimeTests: XCTestCase {
    private func makeInterface(id: String = "mpc") -> MPCInterface {
        MPCInterface(config: InterfaceConfig(id: id, name: id, type: .multipeerConnectivity,
                                             enabled: true, mode: .full, host: "hail-test", port: 0),
                     displayName: String(UUID().uuidString.prefix(16)))
    }

    /// The framework frees a session a moment after it is let go, so this waits
    /// up to 15 s for the count to come down.
    private func liveSessions(downTo expected: Int) async throws -> Int {
        for _ in 0..<150 where MPCSessionCount.live > expected {
            try await Task.sleep(nanoseconds: 100_000_000)
        }
        return MPCSessionCount.live
    }

    func testRestartingDiscoveryKeepsOneSession() async throws {
        let opened = MPCSessionCount.opened
        let mpc = makeInterface()
        try await mpc.connect()
        let session = await mpc.currentSession
        for _ in 0..<50 { await mpc.restartDiscovery() }
        let after = await mpc.currentSession
        XCTAssertTrue(session === after)
        XCTAssertEqual(MPCSessionCount.opened, opened + 1)
        await mpc.disconnect()
    }

    func testSessionsAreFreedAfterTurningNearbyOffAndOn() async throws {
        // Earlier tests may have sessions that are still being freed.
        let before = try await liveSessions(downTo: 0)
        for _ in 0..<25 {
            let mpc = makeInterface()
            try await mpc.connect()
            await mpc.disconnect()
        }
        let after = try await liveSessions(downTo: before)
        XCTAssertLessThanOrEqual(after, before, "sessions still in memory after 25 rounds")
    }

    func testADisconnectedInterfaceStaysDown() async throws {
        let mpc = makeInterface()
        await mpc.disconnect()
        try await mpc.connect()
        await mpc.restartDiscovery()
        let session = await mpc.currentSession
        XCTAssertNil(session)
    }

    func testAPeerLetsGoOfItsSessionWhenItDisconnects() async throws {
        weak var held: MCSession?
        let peer: MPCPeerInterface = {
            let session = MCSession(peer: MCPeerID(displayName: "me"))
            held = session
            return MPCPeerInterface(parentId: "mpc", peerID: MCPeerID(displayName: "them"), session: session)
        }()
        await peer.disconnect()
        for _ in 0..<50 where held != nil { try await Task.sleep(nanoseconds: 100_000_000) }
        XCTAssertNil(held)
    }

    func testOverlappingAddsLeaveOneRunning() async throws {
        let transport = ReticulumTransport()
        let all = (0..<8).map { _ in makeInterface() }
        await withTaskGroup(of: Void.self) { group in
            for mpc in all { group.addTask { try? await transport.addMPCInterface(mpc) } }
        }
        var running = 0
        for mpc in all where await mpc.currentSession != nil { running += 1 }
        XCTAssertEqual(running, 1)
        await transport.removeInterface(id: "mpc")
        for mpc in all {
            let session = await mpc.currentSession
            XCTAssertNil(session)
        }
    }
}
#endif
