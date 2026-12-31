// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  LinkEstablishedOrderTests.swift
//  ReticulumSwiftTests
//
//  Whoever waits for a link must not hear that it is up before its LRRTT has
//  gone out. A request sent ahead of the LRRTT reaches a responder that is
//  still in its handshake, which drops it, and the requester waits for nothing.
//

import XCTest
@testable import ReticulumSwift

final class LinkEstablishedOrderTests: XCTestCase {

    /// Holds the LRRTT back until told to let it go.
    private actor Gate {
        private(set) var isHolding = false
        private var isOpen = false
        private var waiter: CheckedContinuation<Void, Never>?
        func pass() async {
            isHolding = true
            if !isOpen { await withCheckedContinuation { waiter = $0 } }
        }
        func open() {
            isOpen = true
            waiter?.resume()
            waiter = nil
        }
    }

    private actor Heard {
        private(set) var states: [LinkState] = []
        func add(_ state: LinkState) { states.append(state) }
        var isUp: Bool { states.contains { $0.isEstablished } }
    }

    private func eventually(_ condition: () async -> Bool) async -> Bool {
        for _ in 0..<100 {
            if await condition() { return true }
            try? await Task.sleep(nanoseconds: 20_000_000)
        }
        return false
    }

    func testALinkIsReportedUpOnlyOnceItsLRRTTHasGone() async throws {
        let owner = Identity()
        let destination = Destination(identity: owner, appName: "test", aspects: ["order"])
        let link = Link(destination: destination, identity: Identity())
        let request = try await link.getLinkRequestPacket()
        await link.markRequestSent()
        let responder = Link(incomingRequest: try IncomingLinkRequest(data: request.data, packet: request),
                             destination: destination, identity: owner)
        let proof = try await responder.createProofPacket()

        let gate = Gate(), heard = Heard()
        await link.setSendCallback { _ in await gate.pass() }
        let updates = await link.stateUpdates
        let listener = Task { for await state in updates { await heard.add(state) } }
        defer { listener.cancel() }

        let proving = Task { try await link.processProof(proof.data) }
        let holding = await eventually { await gate.isHolding }
        XCTAssertTrue(holding, "the LRRTT was never sent")
        try await Task.sleep(nanoseconds: 200_000_000)
        let early = await heard.isUp
        XCTAssertFalse(early, "the link was reported up with its LRRTT still unsent")

        await gate.open()
        try await proving.value
        let up = await eventually { await heard.isUp }
        XCTAssertTrue(up, "the link was never reported up")
        await link.close()
    }

    private actor Asked {
        private(set) var count = 0
        func add() { count += 1 }
    }

    /// The other half: packets are not handled in arrival order, so a request
    /// can be looked at before the LRRTT that came ahead of it.
    func testARequestHandledBeforeTheLRRTTIsStillAnswered() async throws {
        let owner = Identity()
        let destination = Destination(identity: owner, appName: "test", aspects: ["order"])
        let asked = Asked()
        await destination.requestHandlers.registerAnswerer(path: "/page/a.mu", policy: .all) { _ in
            await asked.add()
            return nil
        }
        let opening = try await Link(destination: destination, identity: Identity()).getLinkRequestPacket()
        let responder = Link(incomingRequest: try IncomingLinkRequest(data: opening.data, packet: opening),
                             destination: destination, identity: owner)
        try await responder.deriveResponderKeys()

        let request = packMsgPack(.array([
            .double(Date().timeIntervalSince1970),
            .binary(RequestHandlerRegistry.pathHash("/page/a.mu")),
            .null,
        ]))
        let handling = Task {
            await responder.handleIncomingRequest(requestID: Data(repeating: 1, count: 16), plaintext: request)
        }
        try await Task.sleep(nanoseconds: 100_000_000)
        let early = await asked.count
        XCTAssertEqual(early, 0, "a request was answered on a link that isn't up")
        try await responder.processLRRTT(packMsgPack(.double(0.01)))
        await handling.value
        let count = await asked.count
        XCTAssertEqual(count, 1, "the request was dropped")
        await responder.close()
    }
}
