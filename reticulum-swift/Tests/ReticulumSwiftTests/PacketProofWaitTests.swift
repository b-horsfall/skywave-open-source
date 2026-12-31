//
//  PacketProofWaitTests.swift
//  ReticulumSwiftTests
//
//  Two waits for the proof of one packet are two waits.
//

import XCTest
@testable import ReticulumSwift

final class PacketProofWaitTests: XCTestCase {

    private actor Answers {
        private(set) var all: [String: Bool] = [:]
        func note(_ name: String, _ answer: Bool) { all[name] = answer }
    }

    private func sentPacket(over link: Link) async -> Packet {
        Packet(header: PacketHeader(headerType: .header1, hasContext: false, transportType: .broadcast,
                                    destinationType: .link, packetType: .data, hopCount: 0),
               destination: await link.linkId, context: 0, data: Data("sent".utf8))
    }

    private func wait(_ name: String, for packet: Packet, on pair: LinkPair, over link: Link, timeout: TimeInterval, into answers: Answers) async throws {
        let peerKey = await link.peerSigningKey
        let key = try XCTUnwrap(peerKey)
        let expected = ExpectedProof(packetHash: packet.getFullHash(), signingKey: key)
        Task { await answers.note(name, await pair.caller.waitForPacketProof(expected, timeout: timeout)) }
        try await Task.sleep(nanoseconds: 50_000_000)
    }

    func testBothWaitsHearTheProof() async throws {
        let pair = try await LinkPair()
        let links = try await pair.openAndFinish()
        let packet = await sentPacket(over: links.caller)
        let answers = Answers()
        try await wait("first", for: packet, on: pair, over: links.caller, timeout: 5, into: answers)
        try await wait("second", for: packet, on: pair, over: links.caller, timeout: 5, into: answers)

        try await links.answerer.provePacket(packet)
        await pair.caller.receive(packet: try await pair.answererSide.next(.proof), from: pair.callerSide.id)
        try await Task.sleep(nanoseconds: 100_000_000)

        let all = await answers.all
        XCTAssertEqual(all, ["first": true, "second": true])
    }

    /// Each one's own timeout ends it, and only it.
    func testOneTimeoutDoesNotEndTheOtherWait() async throws {
        let pair = try await LinkPair()
        let links = try await pair.openAndFinish()
        let packet = await sentPacket(over: links.caller)
        let answers = Answers()
        try await wait("short", for: packet, on: pair, over: links.caller, timeout: 0.2, into: answers)
        try await wait("long", for: packet, on: pair, over: links.caller, timeout: 5, into: answers)
        try await Task.sleep(nanoseconds: 300_000_000)
        var all = await answers.all
        XCTAssertEqual(all, ["short": false])

        try await links.answerer.provePacket(packet)
        await pair.caller.receive(packet: try await pair.answererSide.next(.proof), from: pair.callerSide.id)
        try await Task.sleep(nanoseconds: 100_000_000)
        all = await answers.all
        XCTAssertEqual(all, ["short": false, "long": true])
    }
}
