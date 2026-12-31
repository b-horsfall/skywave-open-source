// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  LinkPacketTimeoutTests.swift
//  LXMFSwiftTests
//
//  A small DIRECT message goes as one link packet and waits for a proof.
//  Python times that receipt out and tears the link down
//  (`LXMessage.__link_packet_timed_out`, LXMessage.py:616-621); this port had
//  no timeout at all, so a message whose proof never came stayed at "Sent" and
//  its dead link stayed `.active`. Build 24 testers hit exactly that.
//

import XCTest
import CryptoKit
@testable import LXMFSwift
import ReticulumSwift

final class LinkPacketTimeoutTests: XCTestCase {

    // MARK: - Helpers

    private func makeRouter() async throws -> (LXMRouter, String) {
        let dbPath = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-link-timeout-\(UUID().uuidString).db")
            .path
        addTeardownBlock { try? FileManager.default.removeItem(atPath: dbPath) }
        return (try await LXMRouter(identity: Identity(), databasePath: dbPath), dbPath)
    }

    /// A link that is not closed. Its state is all the handler reads.
    private func makeLink() throws -> Link {
        let identity = Identity()
        let dest = Destination(identity: identity, appName: "test", aspects: ["timeout"])
        var requestData = Data()
        requestData.append(Curve25519.KeyAgreement.PrivateKey().publicKey.rawRepresentation)
        requestData.append(Curve25519.Signing.PrivateKey().publicKey.rawRepresentation)
        requestData.append(IncomingLinkRequest.encodeSignaling(mtu: 500, mode: LinkConstants.MODE_DEFAULT))
        let header = PacketHeader(headerType: .header1, hasContext: false, transportType: .broadcast,
                                  destinationType: .single, packetType: .linkRequest, hopCount: 0)
        let packet = Packet(header: header, destination: dest.hash, context: 0x00, data: requestData)
        let incoming = try IncomingLinkRequest(data: requestData, packet: packet)
        return Link(incomingRequest: incoming, destination: dest, identity: identity)
    }

    /// A message recorded as the router records a small DIRECT send: packed,
    /// in the database at `.sent`, with the attempt it was sent on.
    private func sentMessage(in dbPath: String, attempts: Int = 3) async throws -> LXMessage {
        var message = LXMessage(
            destinationHash: Destination.hash(identity: Identity(), appName: "lxmf", aspects: ["delivery"]),
            sourceIdentity: Identity(),
            content: Data("It works!".utf8),
            title: Data(),
            fields: nil,
            desiredMethod: .direct
        )
        _ = try message.pack()
        message.deliveryAttempts = attempts
        message.state = .sent
        try await LXMFDatabase(path: dbPath).saveMessage(message)
        return message
    }

    private func arm(_ router: LXMRouter, _ message: LXMessage, _ link: Link,
                     sentAt: Date? = Date()) async -> UUID {
        let token = UUID()
        await router.setAwaitingLinkProofForTesting(
            LXMRouter.AwaitingLinkProof(message: message, link: link,
                                        proofHash: Data(repeating: 0x5A, count: 16), sentAt: sentAt,
                                        token: token)
        )
        return token
    }

    // MARK: - The timeout

    func testTimeoutClosesTheLinkAndRequeuesTheMessage() async throws {
        let (router, dbPath) = try await makeRouter()
        let message = try await sentMessage(in: dbPath, attempts: 3)
        let link = try makeLink()
        let token = await arm(router, message, link)

        await router.linkPacketTimedOut(messageHash: message.hash, token: token)

        let linkState = await link.state
        XCTAssertTrue(linkState.isTerminal, "the link the proof never came back over is torn down")

        let stored = try await LXMFDatabase(path: dbPath).getMessage(id: message.hash)
        XCTAssertEqual(stored?.state, .outbound)

        let queued = await router.pendingOutbound.first { $0.hash == message.hash }
        XCTAssertEqual(queued?.state, .outbound)
        // The attempt it was sent on still counts, or the budget never runs out.
        XCTAssertEqual(queued?.deliveryAttempts, 3)
    }

    func testDeliveredBeforeTheTimerLeavesEverythingAlone() async throws {
        let (router, dbPath) = try await makeRouter()
        let message = try await sentMessage(in: dbPath)
        let link = try makeLink()
        let token = await arm(router, message, link)

        await router.handleDeliveryProofReceived(messageHash: message.hash)
        await router.linkPacketTimedOut(messageHash: message.hash, token: token)

        let linkState = await link.state
        XCTAssertFalse(linkState.isTerminal)
        let stored = try await LXMFDatabase(path: dbPath).getMessage(id: message.hash)
        XCTAssertEqual(stored?.state, .delivered)
        let queued = await router.pendingOutbound.contains { $0.hash == message.hash }
        XCTAssertFalse(queued)
    }

    /// A timer from an earlier send must not act on a later one.
    func testStaleTimerIsIgnored() async throws {
        let (router, dbPath) = try await makeRouter()
        let message = try await sentMessage(in: dbPath)
        let link = try makeLink()
        _ = await arm(router, message, link)

        await router.linkPacketTimedOut(messageHash: message.hash, token: UUID())

        let linkState = await link.state
        XCTAssertFalse(linkState.isTerminal)
    }

    /// A deleted message is not stored any more. Re-queueing it would write the
    /// row back and send it again.
    func testDeletedMessageIsNotResurrected() async throws {
        let (router, dbPath) = try await makeRouter()
        let message = try await sentMessage(in: dbPath)
        let link = try makeLink()
        let token = await arm(router, message, link)
        try await LXMFDatabase(path: dbPath).deleteMessage(id: message.hash)

        await router.linkPacketTimedOut(messageHash: message.hash, token: token)

        let queued = await router.pendingOutbound.contains { $0.hash == message.hash }
        XCTAssertFalse(queued)
        let stored = try await LXMFDatabase(path: dbPath).getMessage(id: message.hash)
        XCTAssertNil(stored)
    }

    /// Cancelled while it is on its way back to the queue. It was in neither
    /// list then, so the cancel missed it and it was sent anyway.
    func testACancelDuringTheTimeoutIsKept() async throws {
        let (router, dbPath) = try await makeRouter()
        for _ in 0..<20 {
            let message = try await sentMessage(in: dbPath)
            let token = await arm(router, message, try makeLink())
            let timeout = Task { await router.linkPacketTimedOut(messageHash: message.hash, token: token) }
            while await router.awaitingLinkProof[message.hash] != nil { await Task.yield() }
            await router.cancelPending(message.hash)
            await timeout.value

            let queued = await router.pendingOutbound.first { $0.hash == message.hash }
            XCTAssertTrue(queued == nil || queued?.state == .cancelled)
            let stored = try await LXMFDatabase(path: dbPath).getMessage(id: message.hash)
            XCTAssertEqual(stored?.state, .cancelled)
        }
    }

    /// A link still carrying traffic is alive: its proof is late, perhaps queued
    /// on a radio behind a photo's parts. Retry the message; keep the link, and
    /// with it every transfer it is carrying.
    func testAnAudibleLinkIsKeptAndOnlyTheMessageRetried() async throws {
        let (router, dbPath) = try await makeRouter()
        let message = try await sentMessage(in: dbPath)
        let link = try makeLink()
        let sentAt = Date().addingTimeInterval(-10)
        await link._setLastInboundForTesting(Date().addingTimeInterval(-2))
        let token = await arm(router, message, link, sentAt: sentAt)

        await router.linkPacketTimedOut(messageHash: message.hash, token: token)

        let linkState = await link.state
        XCTAssertFalse(linkState.isTerminal)
        let queued = await router.pendingOutbound.first { $0.hash == message.hash }
        XCTAssertEqual(queued?.state, .outbound)
    }

    /// Heard before the packet left says nothing about after.
    func testTrafficBeforeTheSendDoesNotCount() async throws {
        let (router, dbPath) = try await makeRouter()
        let message = try await sentMessage(in: dbPath)
        let link = try makeLink()
        await link._setLastInboundForTesting(Date().addingTimeInterval(-30))
        let token = await arm(router, message, link, sentAt: Date().addingTimeInterval(-10))

        await router.linkPacketTimedOut(messageHash: message.hash, token: token)

        let linkState = await link.state
        XCTAssertTrue(linkState.isTerminal)
    }

    // MARK: - The duration

    func testTimeoutIsSixRoundTripsAboveTheFloor() {
        XCTAssertEqual(LXMRouter.linkPacketTimeout(rtt: 2), 12, accuracy: 0.001)
    }

    /// An unmeasured RTT is zero here, and Python's 5 ms floor would tear down
    /// a working link immediately.
    func testUnmeasuredRoundTripUsesTheFloor() {
        XCTAssertEqual(LXMRouter.linkPacketTimeout(rtt: 0), LXMRouter.linkPacketTimeoutFloor)
    }
}
