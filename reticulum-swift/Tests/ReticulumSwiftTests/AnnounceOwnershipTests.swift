// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  AnnounceOwnershipTests.swift
//  ReticulumSwift
//
//  Whether an announce is entitled to the destination it names.
//
//  A valid signature does not answer that question, and this port behaved as
//  though it did. Everything covered by the signature — the keys, the name
//  hash, the random hash, the app data — is supplied by the announcer and
//  signed with the announcer's own key, so anyone can sign a well-formed
//  announce claiming any destination they like. What binds an announce to its
//  destination is that a Reticulum destination hash *is*
//  `truncated_hash(name_hash + identity_hash)`, derived from the keys the
//  announce itself carries.
//
//  Python treats recomputing that as the gate for accepting an announce at all
//  (Identity.py `validate_announce`), and separately refuses a key change for a
//  destination it already knows, on the grounds that the alternative is a
//  silent takeover of somebody else's address.
//

import XCTest
import CryptoKit
@testable import ReticulumSwift

final class AnnounceOwnershipTests: XCTestCase {

    // MARK: - Building announces

    private struct Announce {
        let packet: Packet
        let destination: Data
        let publicKeys: Data
    }

    /// A well-formed, correctly signed announce.
    ///
    /// `claiming` overrides the destination hash in the packet header without
    /// touching anything the signature covers — which is exactly the forgery
    /// the binding check exists to catch, and exactly what a signature-only
    /// validator accepts.
    private func makeAnnounce(
        identity: Identity = Identity(),
        appName: String = "lxmf",
        aspects: [String] = ["delivery"],
        claiming forgedDestination: Data? = nil
    ) throws -> Announce {
        let publicKeys = identity.publicKeys
        let nameHash = Hashing.destinationNameHash(appName: appName, aspects: aspects)
        let realDestination = Destination.hash(
            encryptionPublicKey: Data(publicKeys.prefix(32)),
            signingPublicKey: Data(publicKeys.suffix(32)),
            appName: appName,
            aspects: aspects
        )
        let headerDestination = forgedDestination ?? realDestination
        let randomHash = Data((0..<10).map { _ in UInt8.random(in: 0...255) })

        // Signed over the header's destination, so the signature is genuinely
        // valid for the packet as it stands.
        var signedData = Data()
        signedData.append(headerDestination)
        signedData.append(publicKeys)
        signedData.append(nameHash)
        signedData.append(randomHash)
        let signature = try identity.sign(signedData)

        var payload = Data()
        payload.append(publicKeys)
        payload.append(nameHash)
        payload.append(randomHash)
        payload.append(signature)

        let header = PacketHeader(
            headerType: .header1, hasContext: false, transportType: .broadcast,
            destinationType: .single, packetType: .announce, hopCount: 0
        )
        let packet = Packet(
            header: header, destination: headerDestination, context: 0x00, data: payload
        )
        return Announce(packet: packet, destination: headerDestination, publicKeys: publicKeys)
    }

    // MARK: - The honest case still works

    /// The check must not reject real announces. This is the assertion that
    /// makes the rest of the file meaningful rather than merely strict.
    func testAGenuineAnnounceValidates() throws {
        let announce = try makeAnnounce()
        let parsed = try AnnounceValidator.parseAndValidate(packet: announce.packet)
        XCTAssertEqual(parsed.destinationHash, announce.destination)
    }

    // MARK: - Claiming somebody else's destination

    /// The forgery: a valid signature over a destination the announcer's keys
    /// do not derive.
    ///
    /// Without the binding check this is accepted, its keys are written into
    /// the path table for that destination, and traffic for the real owner is
    /// encrypted to the forger's key.
    func testAnAnnounceCannotClaimADestinationItsKeysDoNotDerive() throws {
        let victim = try makeAnnounce()
        let attacker = try makeAnnounce(claiming: victim.destination)

        XCTAssertNotEqual(attacker.publicKeys, victim.publicKeys,
                          "The point is that these are different identities")

        XCTAssertThrowsError(
            try AnnounceValidator.parseAndValidate(packet: attacker.packet),
            "An announce claiming a destination its own keys do not produce was accepted"
        ) { error in
            guard case AnnounceValidationError.destinationNotOwned = error else {
                return XCTFail("Expected .destinationNotOwned, got \(error)")
            }
        }
    }

    /// And the signature really is valid — so signature checking alone cannot
    /// catch it. Without this, the test above would pass for the wrong reason.
    func testTheForgedAnnouncesSignatureIsGenuinelyValid() throws {
        let victim = try makeAnnounce()
        let attacker = try makeAnnounce(claiming: victim.destination)
        let parsed = try AnnounceValidator.parse(packet: attacker.packet)

        var signedData = Data()
        signedData.append(parsed.destinationHash)
        signedData.append(parsed.publicKeys!)
        signedData.append(parsed.nameHash)
        signedData.append(parsed.randomHash)

        let valid = try Identity.verify(
            signature: parsed.signature!,
            for: signedData,
            publicKey: Data(parsed.publicKeys!.suffix(32))
        )
        XCTAssertTrue(valid, "The forgery is correctly signed; only the binding check rejects it")
    }

    // MARK: - Changing the key of a known destination

    /// A destination already heard under one key must not be re-announced under
    /// another.
    ///
    /// Reaching this needs a *correctly derived* destination whose key differs
    /// from the remembered one — a hash collision, which is what Python says
    /// should never happen and refuses anyway rather than letting whoever
    /// manages it take the address over.
    func testAKnownDestinationRefusesAKeyChange() throws {
        let first = try makeAnnounce()
        let second = try makeAnnounce()

        // Validating the second announce while claiming the first's key is
        // known for it is the collision case, minus the collision.
        XCTAssertThrowsError(
            try AnnounceValidator.validate(
                parsed: try AnnounceValidator.parse(packet: second.packet),
                knownPublicKey: first.publicKeys
            )
        ) { error in
            guard case AnnounceValidationError.publicKeyChanged = error else {
                return XCTFail("Expected .publicKeyChanged, got \(error)")
            }
        }
    }

    /// Re-announcing with the same key is the ordinary case and must pass —
    /// peers announce repeatedly.
    func testAKnownDestinationAcceptsTheSameKeyAgain() throws {
        let announce = try makeAnnounce()
        let parsed = try AnnounceValidator.parse(packet: announce.packet)
        XCTAssertTrue(
            try AnnounceValidator.validate(parsed: parsed, knownPublicKey: announce.publicKeys)
        )
    }

    // MARK: - Through the handler

    /// The handler has to reach the same verdict, since it is what actually
    /// decides whether a path is recorded.
    func testTheHandlerRefusesAnAnnounceThatDoesNotOwnItsDestination() async throws {
        let handler = AnnounceHandler(pathTable: PathTable())
        let victim = try makeAnnounce()
        let attacker = try makeAnnounce(claiming: victim.destination)

        let outcome = await handler.process(packet: attacker.packet, from: "test", interfaceMode: .full)
        guard case .ignored(let reason) = outcome else {
            return XCTFail("A forged announce was recorded rather than ignored: \(outcome)")
        }
        XCTAssertEqual(reason, AnnounceIgnoreReason.destinationNotOwned)
    }

    func testTheHandlerRecordsAGenuineAnnounce() async throws {
        let handler = AnnounceHandler(pathTable: PathTable())
        let announce = try makeAnnounce()

        let outcome = await handler.process(packet: announce.packet, from: "test", interfaceMode: .full)
        if case .ignored(let reason) = outcome {
            XCTFail("A genuine announce was ignored: \(reason)")
        }
    }
}
