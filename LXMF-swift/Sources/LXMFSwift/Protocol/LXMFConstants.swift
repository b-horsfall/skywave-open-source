// Copyright (c) 2026 Torlando Tech LLC.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  LXMFConstants.swift
//  LXMFSwift
//
//  LXMF protocol constants matching Python LXMF exactly.
//
//  Reference: LXMF/LXMessage.py lines 39-94
//

import Foundation

/// LXMF protocol constants.
///
/// These values must match the Python LXMF implementation exactly for
/// byte-perfect interoperability.
///
/// Reference: LXMF/LXMessage.py lines 39-94
public enum LXMFConstants {

    // MARK: - Hash and Signature Lengths

    /// Destination hash length in bytes (truncated hash)
    /// Python: DESTINATION_LENGTH = RNS.Identity.TRUNCATED_HASHLENGTH//8 = 16
    public static let DESTINATION_LENGTH = 16

    /// Ed25519 signature length in bytes
    /// Python: SIGNATURE_LENGTH = RNS.Identity.SIGLENGTH//8 = 64
    public static let SIGNATURE_LENGTH = 64

    /// The field a ticket travels in: `[expires, ticket]`.
    /// Python: FIELD_TICKET = 0x0C (LXMF.py)
    public static let FIELD_TICKET: UInt8 = 0x0C

    /// Names the custom data a message carries, for the apps that know it.
    /// Python: FIELD_CUSTOM_TYPE = 0xFB (LXMF.py)
    public static let FIELD_CUSTOM_TYPE: UInt8 = 0xFB

    /// The writer's 64 public-key bytes, on a message to somebody who has not
    /// answered yet. Hail extension; other clients skip a field they don't
    /// know. Without it, whoever gets a first message through the mailbox can
    /// neither check who signed it nor encrypt an answer until the writer
    /// announces, and the writer may have closed the app.
    public static let FIELD_SENDER_KEYS: UInt8 = 0xA1

    /// Ticket hash length in bytes (for propagation nodes)
    /// Python: TICKET_LENGTH = RNS.Identity.TRUNCATED_HASHLENGTH//8 = 16
    public static let TICKET_LENGTH = 16

    // MARK: - Ticket Timing (for propagation)

    /// Default ticket expiry: 3 weeks in seconds
    public static let TICKET_EXPIRY = 21 * 24 * 60 * 60

    /// Grace period for timekeeping inaccuracies: 5 days
    public static let TICKET_GRACE = 5 * 24 * 60 * 60

    /// Auto-renew tickets when less than 14 days to expiry
    public static let TICKET_RENEW = 14 * 24 * 60 * 60

    /// Ticket refresh check interval: 1 day
    public static let TICKET_INTERVAL = 1 * 24 * 60 * 60

    /// Proof-of-work cost for ticket generation
    public static let COST_TICKET = 0x100

    // MARK: - LXMF Overhead Calculation

    /// Timestamp field size in bytes (Double = 8 bytes)
    /// Python: TIMESTAMP_SIZE = 8
    public static let TIMESTAMP_SIZE = 8

    /// MessagePack structure overhead in bytes
    /// Python: STRUCT_OVERHEAD = 8
    public static let STRUCT_OVERHEAD = 8

    /// Total LXMF overhead per message in bytes
    /// Breakdown: 16 (dest) + 16 (source) + 64 (signature) + 8 (timestamp) + 8 (struct) = 112
    /// Python: LXMF_OVERHEAD = 2*DESTINATION_LENGTH + SIGNATURE_LENGTH + TIMESTAMP_SIZE + STRUCT_OVERHEAD
    public static let LXMF_OVERHEAD = 112

    // MARK: - Maximum Content Sizes

    /// Maximum data unit for encrypted RNS packets
    /// Python: ENCRYPTED_PACKET_MDU = RNS.Packet.ENCRYPTED_MDU + TIMESTAMP_SIZE
    /// With MTU=500, RNS.Packet.ENCRYPTED_MDU = 391, so this = 399
    public static let ENCRYPTED_PACKET_MDU = 399

    /// Maximum content size in single opportunistic packet
    /// We infer destination hash from packet header, so we add DESTINATION_LENGTH back.
    /// Python: ENCRYPTED_PACKET_MAX_CONTENT = ENCRYPTED_PACKET_MDU - LXMF_OVERHEAD + DESTINATION_LENGTH
    /// = 399 - 112 + 16 = 303
    ///
    /// NOTE: Python implementation has a comment saying 295 bytes, but the calculation
    /// yields 303. Using the calculated value to match actual behavior.
    public static let ENCRYPTED_PACKET_MAX_CONTENT = 303

    /// Maximum data unit for packets over established links
    /// Python: LINK_PACKET_MDU = RNS.Link.MDU = 431
    public static let LINK_PACKET_MDU = 431

    /// Maximum content size in single packet over link
    /// Python: LINK_PACKET_MAX_CONTENT = LINK_PACKET_MDU - LXMF_OVERHEAD
    /// = 431 - 112 = 319
    public static let LINK_PACKET_MAX_CONTENT = 319

    /// Maximum content size for resource-based transfers
    /// Python: No explicit limit, uses Int.max
    public static let RESOURCE_MAX_CONTENT = Int.max

    /// Maximum data unit for plain (unencrypted) packets
    /// Python: PLAIN_PACKET_MDU = RNS.Packet.PLAIN_MDU = 464
    public static let PLAIN_PACKET_MDU = 464

    /// Maximum content size in plain packet
    /// Python: PLAIN_PACKET_MAX_CONTENT = PLAIN_PACKET_MDU - LXMF_OVERHEAD + DESTINATION_LENGTH
    /// = 464 - 112 + 16 = 368
    public static let PLAIN_PACKET_MAX_CONTENT = 368

    // MARK: - Link Establishment

    /// Timeout for link establishment in seconds, when the hop count is unknown.
    ///
    /// Reference: RNS Link.ESTABLISHMENT_TIMEOUT_PER_HOP = 6 seconds
    public static let LINK_ESTABLISHMENT_TIMEOUT: TimeInterval = 30.0

    /// RNS `Reticulum.DEFAULT_PER_HOP_TIMEOUT` (Reticulum.py:142).
    public static let PER_HOP_TIMEOUT: TimeInterval = 6.0

    /// How long to wait for a link to a destination this many hops away.
    ///
    /// Python computes this per link rather than using one number
    /// (`RNS/Link.py:282-283`):
    ///
    /// ```python
    /// self.establishment_timeout  = get_first_hop_timeout(destination.hash)
    /// self.establishment_timeout += ESTABLISHMENT_TIMEOUT_PER_HOP * max(1, hops_to(destination.hash))
    /// ```
    ///
    /// The port used a flat 30 s, and the comment above it cited the very
    /// constant the formula is built from — so the shape was known and not
    /// applied. Flat is wrong in both directions: it waits 30 s on a one-hop
    /// BLE peer in the same room, where Python waits 12, and it gives up at 30
    /// on an eight-hop path where Python allows 54.
    ///
    /// The first-hop term is `DEFAULT_PER_HOP_TIMEOUT` here rather than the
    /// bitrate-derived estimate Python can make: `get_first_hop_timeout` falls
    /// back to exactly this constant when no path is known, and the interface
    /// bitrate is not plumbed to this layer. It is the same number Python uses
    /// in the case it cannot measure either.
    public static func linkEstablishmentTimeout(hops: Int) -> TimeInterval {
        PER_HOP_TIMEOUT + PER_HOP_TIMEOUT * TimeInterval(max(1, hops))
    }

    // MARK: - Encryption Descriptions

    /// AES-128 encryption description
    public static let ENCRYPTION_DESCRIPTION_AES = "AES-128"

    /// Curve25519 ECDH encryption description
    public static let ENCRYPTION_DESCRIPTION_EC = "Curve25519"

    /// Unencrypted message description
    public static let ENCRYPTION_DESCRIPTION_UNENCRYPTED = "Unencrypted"
}
