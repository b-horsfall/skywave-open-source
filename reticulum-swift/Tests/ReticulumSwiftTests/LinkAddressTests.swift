//
//  LinkAddressTests.swift
//  ReticulumSwiftTests
//
//  Data that comes over a link reaches the address the link is for, whatever
//  address it names.
//

import XCTest
@testable import ReticulumSwift

final class LinkAddressTests: XCTestCase {

    private final class Delivered: @unchecked Sendable {
        private let lock = NSLock()
        private var addresses: [Data] = []
        func add(_ address: Data) { lock.withLock { addresses.append(address) } }
        var all: [Data] { lock.withLock { addresses } }
    }

    private func listen(_ destination: Destination, on transport: ReticulumTransport, _ delivered: Delivered) async {
        await transport.registerDestination(destination)
        await transport.getCallbackManager().registerAsync(destinationHash: destination.hash) { _, _ in
            delivered.add(destination.hash)
        }
    }

    /// Send a message naming `address` from one end to the other.
    private func send(naming address: Data, over link: Link, to transport: ReticulumTransport, at interface: String) async throws {
        let packet = Packet(
            header: PacketHeader(headerType: .header1, hasContext: false, transportType: .broadcast,
                                 destinationType: .link, packetType: .data, hopCount: 0),
            destination: await link.linkId, context: 0,
            data: try await link.encrypt(address + Data(repeating: 0x42, count: 100)))
        await transport.receive(packet: packet, from: interface)
    }

    func testALinkOpenedToUsReachesOnlyTheAddressItWasOpenedTo() async throws {
        let pair = try await LinkPair()
        let links = try await pair.openAndFinish()
        let delivered = Delivered()
        await listen(pair.destination, on: pair.answerer, delivered)
        let other = Destination(identity: Identity(), appName: "test", aspects: ["other"])
        await listen(other, on: pair.answerer, delivered)

        try await send(naming: other.hash, over: links.caller, to: pair.answerer, at: pair.answererSide.id)
        XCTAssertEqual(delivered.all, [])
        try await send(naming: pair.destination.hash, over: links.caller, to: pair.answerer, at: pair.answererSide.id)
        XCTAssertEqual(delivered.all, [pair.destination.hash])
    }

    /// Someone we connected to answers over the same link, to our own address.
    func testAReplyOverALinkWeOpenedReachesTheIdentityThatOpenedIt() async throws {
        let pair = try await LinkPair()
        let links = try await pair.openAndFinish()
        let delivered = Delivered()
        let mine = Destination(identity: pair.callerIdentity, appName: "lxmf", aspects: ["delivery"])
        await listen(mine, on: pair.caller, delivered)
        // A second identity on the same phone.
        let second = Destination(identity: Identity(), appName: "lxmf", aspects: ["delivery"])
        await listen(second, on: pair.caller, delivered)

        try await send(naming: second.hash, over: links.answerer, to: pair.caller, at: pair.callerSide.id)
        XCTAssertEqual(delivered.all, [])
        try await send(naming: mine.hash, over: links.answerer, to: pair.caller, at: pair.callerSide.id)
        XCTAssertEqual(delivered.all, [mine.hash])
    }
}
