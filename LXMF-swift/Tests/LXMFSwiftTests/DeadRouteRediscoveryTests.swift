// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  DeadRouteRediscoveryTests.swift
//  LXMFSwiftTests
//
//  A link that never comes up is the one signal a client gets that its route
//  is wrong. Python expires the path and asks for a new one
//  (Transport.py:699-716, LXMRouter.py:2800-2802). This port did neither on a
//  non-relaying node — survivable while every launch began with an empty path
//  table, and not once Skywave began restoring it from disk.
//
//  Takes one link-establishment budget (12 s for one hop) to run, because it
//  goes through the real `sendDirect` rather than a helper.
//

import XCTest
@testable import LXMFSwift
import ReticulumSwift

final class DeadRouteRediscoveryTests: XCTestCase {

    func testALinkThatNeverComesUpExpiresTheRouteAndAsksForANewOne() async throws {
        let dbPath = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-dead-route-\(UUID().uuidString).db").path
        addTeardownBlock { try? FileManager.default.removeItem(atPath: dbPath) }
        let router = try await LXMRouter(identity: Identity(), databasePath: dbPath)

        let transport = ReticulumTransport()
        let hub = SilentHub(id: "tcp-hub")
        try await transport.addInterface(hub)
        await router.setTransport(transport)

        // A route remembered from yesterday, through a hub that no longer
        // answers for this peer.
        let peer = Identity()
        let destination = Destination.hash(identity: peer, appName: "lxmf", aspects: ["delivery"])
        await transport.getPathTable().record(entry: PathEntry(
            destinationHash: destination,
            publicKeys: peer.publicKeys,
            interfaceId: "tcp-hub",
            hopCount: 1,
            randomBlob: Data((0..<10).map { _ in UInt8.random(in: 0...255) })
        ))

        var message = LXMessage(destinationHash: destination, sourceIdentity: Identity(),
                                content: Data("It works!".utf8), title: Data(), fields: nil,
                                desiredMethod: .direct)
        _ = try message.pack()
        do {
            try await router.sendDirect(&message)
            XCTFail("nothing answered the link request, so the send cannot succeed")
        } catch {}

        let route = await transport.getPathTable().lookup(destinationHash: destination)
        XCTAssertNil(route, "the route that could not carry a link is expired")

        // And the mesh is asked for a new one.
        try? await Task.sleep(nanoseconds: 300_000_000)
        let pathRequest = Destination.plainHash(appName: "rnstransport", aspects: ["path", "request"])
        let asked = await hub.drain().contains { raw in
            guard let packet = try? Packet(from: raw) else { return false }
            return packet.destination == pathRequest && packet.data.prefix(16) == destination
        }
        XCTAssertTrue(asked, "a path request for the peer went out")
    }
}

/// Accepts every packet and answers none.
private actor SilentHub: NetworkInterface {
    let id: String
    let config: InterfaceConfig
    nonisolated var state: InterfaceState { .connected }
    private var sent: [Data] = []

    init(id: String) {
        self.id = id
        self.config = InterfaceConfig(id: id, name: id, type: .tcp, enabled: true, mode: .full,
                                      host: "127.0.0.1", port: 0)
    }

    func connect() async throws {}
    func disconnect() async {}
    func send(_ data: Data) async throws { sent.append(data) }
    func setDelegate(_ delegate: any InterfaceDelegate) async {}
    func drain() -> [Data] { defer { sent = [] }; return sent }
}
