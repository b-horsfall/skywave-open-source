//
//  LinkEstablishmentTests.swift
//  ReticulumSwiftTests
//
//  A link being set up survives packets that don't belong to it, and doesn't
//  outlive a handshake nobody finishes.
//

import XCTest
@testable import ReticulumSwift

final class LinkEstablishmentTests: XCTestCase {

    // MARK: - Proofs

    func testABadProofDoesNotStopTheRealOne() async throws {
        let pair = try await LinkPair()
        let (link, proof) = try await pair.open()

        // A wrong signature, then a proof cut short.
        await pair.caller.receive(packet: proof.damaged(at: 0), from: pair.callerSide.id)
        await pair.caller.receive(
            packet: Packet(header: proof.header, destination: proof.destination,
                           context: proof.context, data: Data(proof.data.prefix(20))),
            from: pair.callerSide.id)
        var state = await link.state
        XCTAssertEqual(state, .handshake)
        let waiting = await pair.caller.pendingLinkCount
        XCTAssertEqual(waiting, 1)

        await pair.caller.receive(packet: proof, from: pair.callerSide.id)
        state = await link.state
        XCTAssertEqual(state, .active)
        let active = await pair.caller.activeLinkCount
        XCTAssertEqual(active, 1)
    }

    /// The same proof can come in by two routes. The second copy arrives while
    /// the first is still being answered.
    func testASecondCopyOfTheProofDoesNotCloseTheLink() async throws {
        let pair = try await LinkPair(callerSendDelay: 200_000_000)
        let (link, proof) = try await pair.open()

        async let first: Void = pair.caller.receive(packet: proof, from: pair.callerSide.id)
        try await Task.sleep(nanoseconds: 60_000_000)
        await pair.caller.receive(packet: proof, from: pair.callerSide.id)
        await first

        let state = await link.state
        XCTAssertEqual(state, .active)
    }

    // MARK: - Links opened to us

    func testAHalfFinishedIncomingLinkHasADeadline() async throws {
        let pair = try await LinkPair()
        let (link, proof) = try await pair.open()
        let found = await pair.answerer.getLink(linkId: await link.linkId)
        let incoming = try XCTUnwrap(found)

        let deadline = await incoming.establishmentDeadline
        let remaining = try XCTUnwrap(deadline).timeIntervalSinceNow
        // Python: ESTABLISHMENT_TIMEOUT_PER_HOP * hops + KEEPALIVE.
        XCTAssertEqual(remaining, 366, accuracy: 5)

        // Finishing the handshake lifts it.
        await pair.caller.receive(packet: proof, from: pair.callerSide.id)
        await pair.answerer.receive(packet: try await pair.callerSide.next(.data), from: pair.answererSide.id)
        let state = await incoming.state
        XCTAssertEqual(state, .active)
        let lifted = await incoming.establishmentDeadline
        XCTAssertNil(lifted)
    }

    func testALinkNobodyFinishesIsClosed() async throws {
        let pair = try await LinkPair()
        let (link, _) = try await pair.open()
        let found = await pair.answerer.getLink(linkId: await link.linkId)
        let incoming = try XCTUnwrap(found)

        await incoming.startEstablishmentTimeout(0.05)
        try await Task.sleep(nanoseconds: 300_000_000)
        let state = await incoming.state
        XCTAssertEqual(state, .closed(reason: .timeout))
    }

    func testAnEstablishedLinkOutlivesTheTimeout() async throws {
        let pair = try await LinkPair()
        let (link, proof) = try await pair.open()
        await link.startEstablishmentTimeout(0.2)
        await pair.caller.receive(packet: proof, from: pair.callerSide.id)
        try await Task.sleep(nanoseconds: 400_000_000)
        let state = await link.state
        XCTAssertEqual(state, .active)
    }

    func testAGarbledLastStepDoesNotCloseTheLink() async throws {
        let pair = try await LinkPair()
        let (link, proof) = try await pair.open()
        await pair.caller.receive(packet: proof, from: pair.callerSide.id)
        let lastStep = try await pair.callerSide.next(.data)

        await pair.answerer.receive(packet: lastStep.damaged(at: 20), from: pair.answererSide.id)
        await pair.answerer.receive(packet: lastStep, from: pair.answererSide.id)
        let found = await pair.answerer.getLink(linkId: await link.linkId)
        let state = await found?.state
        XCTAssertEqual(state, .active)
    }

    // MARK: - The other end is very close

    /// The last step comes back while the proof is still being sent.
    func testAnAnswerFasterThanTheProofLeavesIsNotLost() async throws {
        let pair = try await LinkPair(answererSendDelay: 200_000_000)
        let link = try await pair.caller.initiateLink(to: pair.destination, identity: pair.callerIdentity)
        let request = try await pair.callerSide.next(.linkRequest)
        async let answering: Void = pair.answerer.receive(packet: request, from: pair.answererSide.id)
        await pair.caller.receive(packet: try await pair.answererSide.next(.proof), from: pair.callerSide.id)
        await pair.answerer.receive(packet: try await pair.callerSide.next(.data), from: pair.answererSide.id)
        await answering

        let found = await pair.answerer.getLink(linkId: await link.linkId)
        let state = await found?.state
        XCTAssertEqual(state, .active)
    }

    /// The answerer speaks first, while the caller is still sending the last step.
    func testDataFasterThanTheLastStepLeavesIsNotLost() async throws {
        let pair = try await LinkPair(callerSendDelay: 200_000_000)
        let (link, proof) = try await pair.open()
        let got = Received()
        await link.setPacketCallback { data, _ in await got.add(data) }

        async let finishing: Void = pair.caller.receive(packet: proof, from: pair.callerSide.id)
        await pair.answerer.receive(packet: try await pair.callerSide.next(.data), from: pair.answererSide.id)
        let found = await pair.answerer.getLink(linkId: await link.linkId)
        let answering = try XCTUnwrap(found)
        let packet = Packet(
            header: PacketHeader(headerType: .header1, hasContext: false, transportType: .broadcast,
                                 destinationType: .link, packetType: .data, hopCount: 0),
            destination: await link.linkId, context: 0, data: try await answering.encrypt(Data("hello".utf8)))
        await pair.caller.receive(packet: packet, from: pair.callerSide.id)
        await finishing

        let all = await got.all
        XCTAssertEqual(all, [Data("hello".utf8)])
    }
}

private actor Received {
    private(set) var all: [Data] = []
    func add(_ data: Data) { all.append(data) }
}
