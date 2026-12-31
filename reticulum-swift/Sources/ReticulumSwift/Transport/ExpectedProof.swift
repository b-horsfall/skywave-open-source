// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  ExpectedProof.swift
//  ReticulumSwift
//

import Foundation

/// The proof that would confirm one sent packet: its hash, signed by whoever
/// it was sent to.
///
/// Settled when the packet is sent rather than when a proof comes in, so a
/// proof arriving by any route is held to the key of the device the packet was
/// meant for. Python keeps the same two things on `RNS.PacketReceipt`: `hash`
/// and `destination`.
public struct ExpectedProof: Sendable {

    /// An explicit proof: the packet hash, then its signature.
    static let explicitLength = 96

    /// An implicit proof: the signature alone, Python's default off a link.
    static let implicitLength = 64

    /// Full 32-byte hash of the packet that was sent.
    public let packetHash: Data

    /// The receiver's 32-byte Ed25519 public key. On a link, that is the
    /// link peer's key (`Link.peerSigningKey`).
    public let signingKey: Data

    public init(packetHash: Data, signingKey: Data) {
        self.packetHash = packetHash
        self.signingKey = signingKey
    }

    /// The 16 bytes a proof off a link is addressed to.
    var truncatedHash: Data { Data(packetHash.prefix(TRUNCATED_HASH_LENGTH)) }

    /// Whether `proof`, the data of a PROOF packet, confirms the packet
    /// (`PacketReceipt.validate_proof`).
    func isProven(by proof: Data) -> Bool {
        let signature: Data
        switch proof.count {
        case Self.implicitLength:
            signature = Data(proof)
        case Self.explicitLength:
            guard proof.prefix(32) == packetHash else { return false }
            signature = Data(proof.suffix(Self.implicitLength))
        default:
            return false
        }
        return (try? Identity.verify(signature: signature, for: packetHash, publicKey: signingKey)) ?? false
    }
}
