// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  MediumAwareSchedulingTests.swift
//  LXMFSwiftTests
//
//  LXMF 1.2.0's router changes (LXMRouter.py:1754-1809): waits and attempt
//  budgets follow the bitrate of the medium, the router does not repeat a path
//  request that cannot have been answered yet, and a message waiting on a path
//  goes the moment the path exists.
//
//  Every expected figure is worked from Python's formulas, not read back from
//  the implementation: medium_path_timeout = 2*(500*8/bitrate) + 6
//  (Transport.py:3205-3208), max_delivery_attempts =
//  max(3, round(8 * 10 / round_trip)) (LXMRouter.py:1808).
//

import XCTest
@testable import LXMFSwift
import ReticulumSwift

final class MediumAwareSchedulingTests: XCTestCase {

    private func makeRouter(bitrate: Int?) async throws -> (LXMRouter, ReticulumTransport) {
        let dbPath = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-medium-\(UUID().uuidString).db").path
        addTeardownBlock { try? FileManager.default.removeItem(atPath: dbPath) }
        let router = try await LXMRouter(identity: Identity(), databasePath: dbPath)
        let transport = ReticulumTransport()
        if let bitrate {
            try await transport.addInterface(Radio(id: "radio", bitrate: bitrate))
        }
        await router.setTransport(transport)
        return (router, transport)
    }

    func testAFastOrUnknownMediumKeepsTheFlatWaitAndTheFullBudget() async throws {
        let (router, _) = try await makeRouter(bitrate: nil)
        let plan = await router.attemptSchedule(towards: Data(repeating: 1, count: 16), pathRequest: true)
        XCTAssertEqual(plan.wait, LXMRouter.PATH_REQUEST_WAIT)
        XCTAssertNil(plan.limit, "no bitrate, no opinion: MAX_DELIVERY_ATTEMPTS stands")
    }

    func testASlowRadioStretchesTheWaitAndShrinksTheBudget() async throws {
        // SF12/125 kHz/CR 4:8 by RNS's own model: 183 bps.
        // 2*(4000/183)+6 = 49.7 s; round(80/49.7) = 2, floored at 3.
        let (slow, _) = try await makeRouter(bitrate: 183)
        let slowPlan = await slow.attemptSchedule(towards: Data(repeating: 1, count: 16), pathRequest: true)
        XCTAssertEqual(slowPlan.wait, 49.7, accuracy: 0.1)
        XCTAssertEqual(slowPlan.limit, 3)

        // 1200 bps: 2*(4000/1200)+6 = 12.67 s, under the 15 s floor;
        // round(80/12.67) = 6.
        let (mid, _) = try await makeRouter(bitrate: 1200)
        let midPlan = await mid.attemptSchedule(towards: Data(repeating: 1, count: 16), pathRequest: true)
        XCTAssertEqual(midPlan.wait, LXMRouter.PATH_REQUEST_WAIT)
        XCTAssertEqual(midPlan.limit, 6)
    }

    func testARetryWaitsOutOneRoundTripOverTheFirstHop() async throws {
        let (router, transport) = try await makeRouter(bitrate: 183)
        let peer = Identity()
        let destination = Destination.hash(identity: peer, appName: "lxmf", aspects: ["delivery"])
        await transport.getPathTable().record(entry: PathEntry(
            destinationHash: destination, publicKeys: peer.publicKeys,
            interfaceId: "radio", hopCount: 1,
            randomBlob: Data((0..<10).map { _ in UInt8.random(in: 0...255) })))

        // destination_round_trip = 2*(4000/183) + 6 = 49.7 s, longer than the
        // 15 s backoff the caller asked for.
        let plan = await router.attemptSchedule(towards: destination, pathRequest: false, floor: 15)
        XCTAssertEqual(plan.wait, 49.7, accuracy: 0.1)
        XCTAssertEqual(plan.limit, 3)

        // And the caller's own backoff wins when it is the longer of the two.
        let late = await router.attemptSchedule(towards: destination, pathRequest: false, floor: 120)
        XCTAssertEqual(late.wait, 120)
    }

    func testTheRoutersOwnPathRequestsAreNotRepeatedInsideTheWindow() async throws {
        let (router, _) = try await makeRouter(bitrate: 183)
        let destination = Data(repeating: 7, count: 16)
        let first = await router.claimPathRequest(destination, automated: true)
        let second = await router.claimPathRequest(destination, automated: true)
        XCTAssertTrue(first)
        XCTAssertFalse(second, "the same destination is not asked for twice in a row")

        // A different destination is not held back by the first.
        let other = await router.claimPathRequest(Data(repeating: 8, count: 16), automated: true)
        XCTAssertTrue(other)

        // Something the user did always goes out.
        let explicit = await router.claimPathRequest(destination, automated: false)
        XCTAssertTrue(explicit)
    }

    func testAMessageAwaitingAPathIsDueTheMomentThePathExists() async throws {
        let (router, transport) = try await makeRouter(bitrate: nil)
        let peer = Identity()
        let destination = Destination.hash(identity: peer, appName: "lxmf", aspects: ["delivery"])
        var message = LXMessage(destinationHash: destination, sourceIdentity: Identity(),
                                content: Data("hello".utf8), title: Data(), fields: nil,
                                desiredMethod: .direct)
        message.nextDeliveryAttempt = Date().addingTimeInterval(60)

        // Not waiting on a path: the clock is all there is.
        let notWaiting = await router.shouldAttemptDelivery(message)
        XCTAssertFalse(notWaiting)

        // Waiting on a path that has not arrived.
        message.awaitingPath = true
        let noPathYet = await router.shouldAttemptDelivery(message)
        XCTAssertFalse(noPathYet)

        // The path arrives, 59 seconds early.
        try await transport.addInterface(Radio(id: "hub", bitrate: 0))
        await transport.getPathTable().record(entry: PathEntry(
            destinationHash: destination, publicKeys: peer.publicKeys,
            interfaceId: "hub", hopCount: 1,
            randomBlob: Data((0..<10).map { _ in UInt8.random(in: 0...255) })))
        let due = await router.shouldAttemptDelivery(message)
        XCTAssertTrue(due)
    }
}

/// A connected interface that reports a bitrate and sends nowhere.
private actor Radio: NetworkInterface {
    let id: String
    let config: InterfaceConfig
    nonisolated var state: InterfaceState { .connected }

    init(id: String, bitrate: Int) {
        self.id = id
        self.config = InterfaceConfig(id: id, name: id, type: .tcp, enabled: true, mode: .full,
                                      host: "127.0.0.1", port: 0, bitrate: bitrate)
    }

    func connect() async throws {}
    func disconnect() async {}
    func send(_ data: Data) async throws {}
    func setDelegate(_ delegate: any InterfaceDelegate) async {}
}
