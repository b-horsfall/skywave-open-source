// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

import Foundation
import Security

/// The packet that tells a transport node which returning connection this is.
///
/// Python: `Transport.synthesize_tunnel`. A node spawns an interface per
/// connection and drops the routes that ran over it when the connection dies.
/// A client that names its tunnel gets them back when it reconnects within
/// `TUNNEL_RECONNECT_WINDOW` (ten minutes), without announcing again and so
/// without spending any of the node's announce allowance.
public enum TunnelSynthesis {

    /// The PLAIN destination `rnstransport.tunnel.synthesize`.
    public static let destinationHash = Destination.plainHash(
        appName: "rnstransport", aspects: ["tunnel", "synthesize"])

    /// `public key (64) | interface hash (32) | random (16) | signature (64)`.
    ///
    /// Without the implementation details RNS 1.6 appends: 1.5.5 and earlier
    /// accept only this exact length, and 1.6.2 treats the rest as optional.
    ///
    /// - Parameters:
    ///   - identity: Must be the same on every connection, or the node sees a
    ///     stranger and restores nothing.
    ///   - interfaceName: What the interface is called; likewise stable.
    public static func packet(identity: Identity, interfaceName: String) throws -> Packet {
        var random = Data(count: 16)
        _ = random.withUnsafeMutableBytes { SecRandomCopyBytes(kSecRandomDefault, 16, $0.baseAddress!) }
        let signed = identity.publicKeys + Hashing.fullHash(Data(interfaceName.utf8)) + random
        let header = PacketHeader(
            headerType: .header1,
            hasContext: false,
            hasIFAC: false,
            transportType: .broadcast,
            destinationType: .plain,
            packetType: .data,
            hopCount: 0
        )
        return Packet(header: header, destination: destinationHash, transportAddress: nil,
                      context: 0x00, data: signed + (try identity.sign(signed)))
    }
}
