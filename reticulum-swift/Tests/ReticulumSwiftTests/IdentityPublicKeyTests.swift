// Copyright (c) 2026 Horsfall Labs LLC All rights reserved.
// Written by Blake Horsfall.

import CryptoKit
import XCTest
@testable import ReticulumSwift

/// The public keys are stored when an identity is made. They have to be the ones
/// its private keys give, however it was made: its address depends on them.
final class IdentityPublicKeyTests: XCTestCase {

    func testPublicKeysAreThoseOfThePrivateKeys() throws {
        let encryption = Curve25519.KeyAgreement.PrivateKey()
        let signing = Curve25519.Signing.PrivateKey()
        let expected = encryption.publicKey.rawRepresentation + signing.publicKey.rawRepresentation

        // The leading byte makes a slice, whose indices don't start at 0.
        let both = (Data([0]) + encryption.rawRepresentation + signing.rawRepresentation).dropFirst()
        let made = [
            Identity(encryptionPrivateKey: encryption, signingPrivateKey: signing),
            try Identity(encryptionPrivateKeyBytes: encryption.rawRepresentation,
                         signingPrivateKeyBytes: signing.rawRepresentation),
            try Identity(privateKeyBytes: both),
            try Identity(publicKeyBytes: expected),
        ]
        for identity in made {
            XCTAssertEqual(identity.publicKeys, expected)
            XCTAssertEqual(identity.hash, Data(SHA256.hash(data: expected)).prefix(16))
        }
        XCTAssertEqual(made.map(\.hasPrivateKeys), [true, true, true, false])
    }

    func testANewIdentityKeepsItsAddressWhenRestored() throws {
        let new = Identity()
        let encryption = try XCTUnwrap(new.encryptionPrivateKey).rawRepresentation
        let signing = try XCTUnwrap(new.signingPrivateKey).rawRepresentation
        XCTAssertEqual(try Identity(privateKeyBytes: encryption + signing).hash, new.hash)
    }
}
