// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  ProofSignatureTests.swift
//  ReticulumSwiftTests
//
//  A delivery proof counts only when it carries the receiver's signature over
//  the packet hash, on a link and off one, for a waiting send and for a
//  callback. One that doesn't verify is ignored and leaves the real proof
//  something to settle.
//  Python reference: PacketReceipt.validate_proof and validate_link_proof
//  (RNS/Packet.py).
//

import XCTest
import CryptoKit
@testable import ReticulumSwift

final class ProofSignatureTests: XCTestCase {

    private actor Count {
        private(set) var value = 0
        func add() { value += 1 }
    }

    private let packetHash = Data((0..<32).map { UInt8($0) })

    private func proof(to destination: Data, type: DestinationType, data: Data) -> Packet {
        Packet(
            header: PacketHeader(
                headerType: .header1, hasContext: false, hasIFAC: false,
                transportType: .broadcast, destinationType: type,
                packetType: .proof, hopCount: 0),
            destination: destination, transportAddress: nil, context: 0x00, data: data)
    }

    private func makeTransport() async throws -> ReticulumTransport {
        let transport = ReticulumTransport()
        try await transport.addInterface(MockInterface(id: "radio"))
        return transport
    }

    /// A link somebody opened to us, and the key they sign their proofs with.
    private func makeLink(on transport: ReticulumTransport) async throws -> (link: Link, peer: Curve25519.Signing.PrivateKey) {
        let identity = Identity()
        let destination = Destination(identity: identity, appName: "test", aspects: ["proof"])
        let peer = Curve25519.Signing.PrivateKey()
        var request = Curve25519.KeyAgreement.PrivateKey().publicKey.rawRepresentation
        request.append(peer.publicKey.rawRepresentation)
        request.append(IncomingLinkRequest.encodeSignaling(mtu: 500, mode: LinkConstants.MODE_DEFAULT))
        let packet = Packet(
            header: PacketHeader(
                headerType: .header1, hasContext: false, hasIFAC: false,
                transportType: .broadcast, destinationType: .single,
                packetType: .linkRequest, hopCount: 0),
            destination: destination.hash, transportAddress: nil, context: 0x00, data: request)
        let link = Link(incomingRequest: try IncomingLinkRequest(data: request, packet: packet),
                        destination: destination, identity: identity)
        await transport.registerLink(link)
        return (link, peer)
    }

    /// Callbacks run in a task of their own; give a wrong one time to show.
    private func settle() async throws {
        try await Task.sleep(nanoseconds: 100_000_000)
    }

    /// Everything that must not pass for a proof signed with `signer`.
    private func forgeries(signer: Identity) throws -> [Data] {
        let otherHash = Data(repeating: 7, count: 32)
        return [
            packetHash + Data(repeating: 0, count: 64),
            packetHash + (try Identity().sign(packetHash)),
            packetHash + (try signer.sign(otherHash)),
            otherHash + (try signer.sign(packetHash)),
            packetHash,
            Data(),
        ]
    }

    // MARK: Off a link

    func testOffALinkBothProofFormsCount() async throws {
        let recipient = Identity()
        let signature = try recipient.sign(packetHash)
        for data in [signature, packetHash + signature] {
            let transport = try await makeTransport()
            let expected = ExpectedProof(packetHash: packetHash, signingKey: recipient.signingPublicKey.rawRepresentation)
            let fired = expectation(description: "\(data.count)-byte proof counts")
            await transport.registerProofCallback(expected) { fired.fulfill() }
            await transport.receive(packet: proof(to: expected.truncatedHash, type: .single, data: data), from: "radio")
            await fulfillment(of: [fired], timeout: 2)
        }
    }

    func testOffALinkAForgeryIsIgnoredAndTheRealProofStillCounts() async throws {
        let transport = try await makeTransport()
        let recipient = Identity()
        let expected = ExpectedProof(packetHash: packetHash, signingKey: recipient.signingPublicKey.rawRepresentation)
        let count = Count()
        let fired = expectation(description: "the real proof counts")
        await transport.registerProofCallback(expected) { await count.add(); fired.fulfill() }

        for data in try forgeries(signer: recipient) + [Data(repeating: 0, count: 64), Identity().sign(packetHash)] {
            await transport.receive(packet: proof(to: expected.truncatedHash, type: .single, data: data), from: "radio")
        }
        try await settle()
        let forged = await count.value
        XCTAssertEqual(forged, 0)

        await transport.receive(
            packet: proof(to: expected.truncatedHash, type: .single, data: try recipient.sign(packetHash)), from: "radio")
        await fulfillment(of: [fired], timeout: 2)
    }

    // MARK: On a link

    func testOnALinkAForgeryIsIgnoredAndTheRealProofStillCounts() async throws {
        let transport = try await makeTransport()
        let (link, peer) = try await makeLink(on: transport)
        let linkId = await link.linkId
        let peerKey = await link.peerSigningKey
        let expected = ExpectedProof(packetHash: packetHash, signingKey: try XCTUnwrap(peerKey))
        let count = Count()
        let fired = expectation(description: "the real proof counts")
        await transport.registerProofCallback(expected) { await count.add(); fired.fulfill() }

        let signature = try peer.signature(for: packetHash)
        // A link takes the explicit form only, as Python does.
        for data in try forgeries(signer: Identity()) + [signature] {
            await transport.receive(packet: proof(to: linkId, type: .link, data: data), from: "radio")
        }
        // Nor does going around the link help.
        await transport.receive(
            packet: proof(to: expected.truncatedHash, type: .single, data: try Identity().sign(packetHash)), from: "radio")
        // Another link's peer can't answer for this one.
        let (otherLink, otherPeer) = try await makeLink(on: transport)
        let otherLinkId = await otherLink.linkId
        await transport.receive(
            packet: proof(to: otherLinkId, type: .link, data: packetHash + (try otherPeer.signature(for: packetHash))),
            from: "radio")
        try await settle()
        let forged = await count.value
        XCTAssertEqual(forged, 0)

        await transport.receive(packet: proof(to: linkId, type: .link, data: packetHash + signature), from: "radio")
        await fulfillment(of: [fired], timeout: 2)
    }

    func testAWaitingSendIsNotSettledByAForgery() async throws {
        let transport = try await makeTransport()
        let (link, peer) = try await makeLink(on: transport)
        let linkId = await link.linkId
        let peerKey = await link.peerSigningKey
        let expected = ExpectedProof(packetHash: packetHash, signingKey: try XCTUnwrap(peerKey))

        let forgedWait = Task { await transport.waitForPacketProof(expected, timeout: 0.5) }
        try await settle()
        await transport.receive(
            packet: proof(to: linkId, type: .link, data: packetHash + Data(repeating: 0, count: 64)), from: "radio")
        let forged = await forgedWait.value
        XCTAssertFalse(forged)

        let realWait = Task { await transport.waitForPacketProof(expected, timeout: 5) }
        try await settle()
        await transport.receive(
            packet: proof(to: linkId, type: .link, data: packetHash + Data(repeating: 1, count: 64)), from: "radio")
        await transport.receive(
            packet: proof(to: linkId, type: .link, data: packetHash + (try peer.signature(for: packetHash))), from: "radio")
        let real = await realWait.value
        XCTAssertTrue(real)
    }

    // MARK: Whose key

    func testTheKeyIsTheDestinationsOnALinkWeOpened() async throws {
        let remote = Identity()
        let link = Link(destination: Destination(identity: remote, appName: "test", aspects: ["proof"]),
                        identity: Identity())
        let key = await link.peerSigningKey
        XCTAssertEqual(key, remote.signingPublicKey.rawRepresentation)
    }
}
