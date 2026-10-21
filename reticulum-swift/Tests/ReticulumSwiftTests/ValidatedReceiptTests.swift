// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  ValidatedReceiptTests.swift
//  ReticulumSwiftTests
//
//  `registerReceipt(hash:timeout:validating:)`: a receipt that is concluded
//  only by a proof its owner accepts, and that hands over the proof packet.
//  Python reference: PacketReceipt.validate_proof (RNS/Packet.py), which
//  verifies the signature, ignores a proof that fails, and keeps
//  `proof_packet` for the caller.
//

import XCTest
@testable import ReticulumSwift

final class ValidatedReceiptTests: XCTestCase {

    private actor Seen {
        private(set) var proofs: [Packet] = []
        func add(_ packet: Packet) { proofs.append(packet) }
    }

    private func proof(to hash: Data, data: Data) -> Packet {
        Packet(
            header: PacketHeader(
                headerType: .header1, hasContext: false, hasIFAC: false,
                transportType: .broadcast, destinationType: .single,
                packetType: .proof, hopCount: 0),
            destination: hash, transportAddress: nil, context: 0x00, data: data)
    }

    func testARefusedProofLeavesTheReceiptWaitingAndAnAcceptedOneConcludesIt() async throws {
        let transport = ReticulumTransport()
        try await transport.addInterface(MockInterface(id: "radio"))
        let hash = Data(repeating: 0x5A, count: 16)
        let good = Data(repeating: 1, count: 64)
        let seen = Seen()

        await transport.registerReceipt(hash: hash, timeout: 30) { proof in
            await seen.add(proof)
            return proof.data == good
        }

        // Refused: the owner saw it, and goes on waiting.
        await transport.receive(packet: proof(to: hash, data: Data(repeating: 9, count: 64)), from: "radio")
        var proofs = await seen.proofs
        XCTAssertEqual(proofs.count, 1)

        // Accepted: handed over with the interface it arrived on.
        await transport.receive(packet: proof(to: hash, data: good), from: "radio")
        proofs = await seen.proofs
        XCTAssertEqual(proofs.count, 2)
        XCTAssertEqual(proofs.last?.data, good)
        XCTAssertEqual(proofs.last?.receivingInterface, "radio")

        // Concluded: a later proof for the same packet reaches nobody.
        await transport.receive(packet: proof(to: hash, data: Data(repeating: 2, count: 64)), from: "radio")
        proofs = await seen.proofs
        XCTAssertEqual(proofs.count, 2)
    }

    func testARemovedReceiptHearsNothing() async throws {
        let transport = ReticulumTransport()
        try await transport.addInterface(MockInterface(id: "radio"))
        let hash = Data(repeating: 0x5B, count: 16)
        let seen = Seen()

        await transport.registerReceipt(hash: hash, timeout: 30) { proof in
            await seen.add(proof)
            return true
        }
        await transport.removeValidatedReceipt(hash: hash)
        await transport.receive(packet: proof(to: hash, data: Data(repeating: 1, count: 64)), from: "radio")

        let proofs = await seen.proofs
        XCTAssertTrue(proofs.isEmpty)
    }
}
