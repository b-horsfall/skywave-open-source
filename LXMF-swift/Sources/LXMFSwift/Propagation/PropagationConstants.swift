// Copyright (c) 2026 Torlando Tech LLC.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  PropagationConstants.swift
//  LXMFSwift
//
//  Constants for LXMF propagation node operations.
//
//  Reference: LXMF/LXMRouter.py propagation constants
//

import Foundation

/// Constants for propagation node operations.
public enum PropagationConstants {

    // MARK: - Link Request Paths

    /// Path for 3-step sync protocol (LIST/WANT/ACK).
    public static let SYNC_PATH = "/get"

    /// Path for sending messages to a propagation node.
    public static let OFFER_PATH = "/offer"

    // MARK: - Destination Aspect

    /// Destination aspect for propagation nodes.
    /// Full destination name: "lxmf.propagation"
    public static let PROPAGATION_ASPECT = "propagation"

    // MARK: - Timeouts

    /// Overall sync operation timeout in seconds.
    public static let SYNC_TIMEOUT: TimeInterval = 120

    /// Link establishment timeout for propagation links.
    public static let LINK_TIMEOUT: TimeInterval = 30

    // MARK: - Transfer Limits

    /// Default maximum messages per transfer (in KB). Matches Python's DELIVERY_LIMIT.
    public static let DEFAULT_PER_TRANSFER_LIMIT = 1000

    /// Default maximum messages per sync request if not announced.
    public static let DEFAULT_PER_SYNC_LIMIT = 20

    // MARK: - LXMPeer signaling constants
    //
    // Mirrors python `LXMPeer` (LXMF/LXMPeer.py:13-29). Sent by the
    // propagation node as a single-element msgpack array `[code]` over
    // the propagation link's packet-callback channel. The iOS port
    // installs that callback in `LXMRouter+Propagation.swift`'s
    // `getOrEstablishPropagationLink` and routes msgpack-decoded
    // codes through `handlePropagationSignalingPacket` there.

    /// Propagation node rejected the message because the propagation
    /// stamp didn't meet the node's required cost.
    /// Python ref: `LXMPeer.ERROR_INVALID_STAMP = 0xf5`
    public static let ERROR_INVALID_STAMP: UInt8 = 0xf5

    // The refusal codes a node can answer a LIST or GET request with, rather
    // than with a list. Python ref: LXMF/LXMPeer.py:24-31, and
    // `message_list_response` (LXMRouter.py:1563-1572), which branches on these
    // *before* trying to read the response as a list.
    //
    // This port had no such branch: `parseTransientIdList` returns `[]` for
    // anything that is not an array of binaries, so a node refusing the request
    // and a node with an empty mailbox produced the same value and the same
    // "sync complete, 0 new messages". A user locked out of their own node was
    // told there was no mail.

    /// The node could not identify the requester. In practice: `link.identify`
    /// did not complete, which this port treats as non-fatal and logs.
    public static let ERROR_NO_IDENTITY: UInt8 = 0xf0

    /// The node knows who you are and will not serve you — you are not on its
    /// allowed list.
    public static let ERROR_NO_ACCESS: UInt8 = 0xf1

    public static let ERROR_INVALID_KEY: UInt8 = 0xf3
    public static let ERROR_INVALID_DATA: UInt8 = 0xf4
    public static let ERROR_THROTTLED: UInt8 = 0xf6
    public static let ERROR_NOT_FOUND: UInt8 = 0xfd
    public static let ERROR_TIMEOUT: UInt8 = 0xfe

    /// A node's refusal, as a sentence for the user.
    ///
    /// Returns nil when the response is not a refusal code at all, which is the
    /// ordinary case — a real list.
    public static func refusalReason(forCode code: UInt64) -> String? {
        switch UInt8(exactly: code) {
        case ERROR_NO_IDENTITY:
            return "The node could not identify this device, so it would not hand over any mail."
        case ERROR_NO_ACCESS:
            return "The node refused access. Its operator has to add this address to the node's allowed list."
        case ERROR_INVALID_KEY:
            return "The node rejected this device's key."
        case ERROR_INVALID_DATA:
            return "The node rejected the request as malformed."
        case ERROR_INVALID_STAMP:
            return "The node requires a stamp this message did not carry."
        case ERROR_THROTTLED:
            return "The node is rate-limiting this device. Try again later."
        case ERROR_NOT_FOUND:
            return "The node has no mailbox for this address."
        case ERROR_TIMEOUT:
            return "The node timed out while answering."
        default:
            return nil
        }
    }
}
