// Copyright (c) 2026 Torlando Tech LLC.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  LXMFErrors.swift
//  LXMFSwift
//
//  LXMF error types for message operations.
//

import Foundation

/// Errors that can occur during LXMF message operations.
public enum LXMFError: Error, Sendable {

    /// Proof of work could not be produced for the announced cost.
    ///
    /// Raised rather than shipping the 32 zero bytes the stamper used to return
    /// when it refused: a peer rejects those with ERROR_INVALID_STAMP, and the
    /// sender learned nothing. Carries the cost, because "the node is asking
    /// for something impossible" and "we were cancelled mid-proof" are very
    /// different problems and the number tells them apart.
    case stampGenerationFailed(cost: Double)

    /// The announced cost is more proof of work than this device will do for
    /// one message without being asked (`LXStamper.MAX_UNATTENDED_COST`).
    /// `mailbox` is true when the cost is the propagation node's rather than
    /// the recipient's.
    case stampCostTooHigh(cost: Double, mailbox: Bool)
    /// Failed to unpack LXMF message from wire format
    case unpackFailed(String)

    /// Message signature validation failed
    case invalidSignature

    /// No source identity for signing outbound message
    case noSourceIdentity

    /// Invalid message format during unpacking
    case invalidMessageFormat(String)

    /// Proof-of-work stamp validation failed
    case stampValidationFailed

    /// No path available to destination
    case noPath

    /// Link establishment or operation failed
    case linkFailed(String)

    /// Maximum retry attempts exceeded
    case maxAttemptsExceeded

    /// Invalid message state transition
    case invalidStateTransition(from: LXMessageState, to: LXMessageState)

    /// Content exceeds maximum size for delivery method
    case contentTooLarge(size: Int, maxSize: Int, method: LXDeliveryMethod)

    /// Invalid destination hash
    case invalidDestination

    /// Invalid source identity
    case invalidSource

    /// Message encoding failed
    case encodingFailed(String)

    /// Message decoding failed
    case decodingFailed(String)

    /// Required field missing from message
    case missingField(String)

    /// Database operation failed
    case databaseError(String)

    /// Message not packed (must call pack() first)
    case notPacked

    /// The encrypted message is larger than its medium can carry. Raised for
    /// a paper message over `LXMRouter.PAPER_MDU` (LXMessage.py:463).
    case messageTooLarge(size: Int, limit: Int)

    /// Propagation node not configured
    case propagationNodeNotSet

    /// Propagation delivery or sync failed
    case propagationFailed(String)

    /// Sync from propagation node failed
    case syncFailed(String)
}

extension LXMFError: LocalizedError {
    /// "16" for a whole cost, "8.5" for a fractional one.
    static func costText(_ cost: Double) -> String {
        cost == cost.rounded() && abs(cost) < 1e15 ? String(Int(cost)) : String(cost)
    }

    public var errorDescription: String? {
        switch self {
        case .unpackFailed(let detail):
            return "Failed to unpack LXMF message: \(detail)"
        case .invalidSignature:
            return "Message signature validation failed"
        case .noSourceIdentity:
            return "No source identity available for signing message"
        case .invalidMessageFormat(let detail):
            return "Invalid message format: \(detail)"
        case .stampValidationFailed:
            return "Proof-of-work stamp validation failed"
        case .stampGenerationFailed(let cost):
            return "Could not produce proof of work at the cost this peer asks for (\(Self.costText(cost)))"
        case .stampCostTooHigh(let cost, let mailbox):
            return mailbox
                ? "Your mailbox asks for more work than Hail will do for one message (cost \(Self.costText(cost))). Choose another mailbox under Mail Sync."
                : "This person's inbox asks for more work than Hail will do for one message (cost \(Self.costText(cost)))."
        case .noPath:
            return "No path available to destination"
        case .linkFailed(let detail):
            return "Link operation failed: \(detail)"
        case .maxAttemptsExceeded:
            return "Maximum delivery attempts exceeded"
        case .invalidStateTransition(let from, let to):
            return "Invalid state transition from \(from) to \(to)"
        case .contentTooLarge(let size, let maxSize, let method):
            return "Content size \(size) exceeds maximum \(maxSize) for \(method) delivery"
        case .invalidDestination:
            return "Invalid destination hash"
        case .invalidSource:
            return "Invalid source identity"
        case .encodingFailed(let detail):
            return "Message encoding failed: \(detail)"
        case .decodingFailed(let detail):
            return "Message decoding failed: \(detail)"
        case .missingField(let field):
            return "Required field missing: \(field)"
        case .databaseError(let detail):
            return "Database operation failed: \(detail)"
        case .messageTooLarge(let size, let limit):
            return "Message is too large: \(size) bytes, and the limit is \(limit)"
        case .notPacked:
            return "Message not packed (must call pack() first)"
        case .propagationNodeNotSet:
            return "Propagation node not configured"
        case .propagationFailed(let detail):
            return "Propagation delivery failed: \(detail)"
        case .syncFailed(let detail):
            return "Sync from propagation node failed: \(detail)"
        }
    }
}
