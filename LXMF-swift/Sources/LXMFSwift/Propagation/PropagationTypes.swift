// Copyright (c) 2026 Torlando Tech LLC.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  PropagationTypes.swift
//  LXMFSwift
//
//  Types for LXMF propagation node support.
//  Defines state machine, transfer state, and node info parsing.
//
//  Reference: LXMF/LXMPeer.py, LXMF/LXMRouter.py propagation announce handling
//

import Foundation
import ReticulumSwift

// MARK: - Propagation State

/// State machine for propagation sync operations.
public enum PropagationState: String, Sendable {
    case idle
    case pathRequested
    case linkEstablishing
    case linkEstablished
    case requestSent
    case receiving
    case responseReceived
    case complete

    // Error states
    case noPath
    case linkFailed
    case transferFailed
}

// MARK: - Propagation Transfer State

/// Observable transfer state for UI binding during sync operations.
public struct PropagationTransferState: Sendable {
    /// Current state of the sync operation.
    public var state: PropagationState = .idle

    /// Total messages available on the propagation node.
    public var totalMessages: Int = 0

    /// Messages received so far in current sync.
    public var receivedMessages: Int = 0

    /// Messages the last completed sync was offered, did not already hold and
    /// did not bring down: over the size limit, or past the count limit.
    public var leftOnNode: Int = 0

    /// What a sync left behind: everything offered that was neither already
    /// held nor received.
    static func left(offered: Int, held: Int, received: Int) -> Int {
        max(0, offered - held - received)
    }

    /// Transfer progress (0.0 to 1.0).
    public var progress: Double {
        guard totalMessages > 0 else { return 0.0 }
        return Double(receivedMessages) / Double(totalMessages)
    }

    /// Timestamp of the last successful sync.
    public var lastSync: Date?

    /// Error description if sync failed.
    public var errorDescription: String?

    /// Whether a sync is currently in progress.
    public var isSyncing: Bool {
        switch state {
        case .idle, .complete, .noPath, .linkFailed, .transferFailed:
            return false
        default:
            return true
        }
    }

    public init() {}
}

// MARK: - Propagation Node Info

/// Parsed propagation node information from announce appData.
///
/// Python LXMF propagation nodes announce with a 7-element msgpack array:
/// `[enabled, timebase, isPropagationNode, perTransferLimit, perSyncLimit, stampCost, metadata]`
///
/// Element [5] may be a single int (stamp cost) or array `[stampCost, flexibility, peeringCost]`.
/// Element [6] is a metadata dict containing `{PN_META_NAME(0x01): name_bytes}`.
///
/// Reference: LXMF/LXMRouter.py propagation_announce_handler, LXMF/LXMF.py pn_name_from_app_data
public struct PropagationNodeInfo: Sendable {
    /// Whether the propagation node is enabled.
    public let enabled: Bool

    /// Node's timebase (Unix timestamp for sync reference).
    public let timebase: Double

    /// Whether this is a propagation node (element [2]).
    public let isPropagationNode: Bool

    /// Maximum messages per transfer.
    public let perTransferLimit: Int

    /// Maximum messages per sync request.
    public let perSyncLimit: Int

    /// Stamp cost required for message submission (0 = no stamp required).
    /// Fractional since LXMF 1.3 (element [7], else [5][0]).
    public let stampCost: Double

    /// Stamp flexibility (acceptable variance in stamp difficulty).
    public let stampFlexibility: Double

    /// Display name from metadata dict (element [6], key PN_META_NAME = 0x01).
    public let displayName: String?

    /// The node's LXMF version (metadata `PN_META_VERSION`, 0x00), when stated.
    public var version: String? = nil

    /// Python LXMF constant: key for propagation node name in metadata dict.
    private static let PN_META_NAME: UInt64 = 0x01
    private static let PN_META_VERSION: UInt64 = 0x00

    /// Parse propagation node info from announce appData.
    ///
    /// The appData is a msgpack-encoded array. Element [2] being true
    /// indicates this is a propagation node.
    ///
    /// - Parameter appData: Raw announce application data
    /// - Returns: Parsed info if this is a propagation node, nil otherwise
    public static func parse(from appData: Data) -> PropagationNodeInfo? {
        guard let value = try? unpackLXMF(appData),
              case .array(let elements) = value,
              elements.count >= 3 else {
            return nil
        }

        // Element [2] must be true to indicate propagation node
        guard case .bool(let isPropNode) = elements[2], isPropNode else {
            return nil
        }

        // Element [0] is a legacy field (always False in current Python LXMF).
        // The actual enabled state is element [2] (isPropagationNode), already checked above.
        let enabled = isPropNode

        // Parse timebase
        let timebase: Double
        if case .double(let t) = elements[1] {
            timebase = t
        } else if case .uint(let t) = elements[1] {
            timebase = Double(t)
        } else if case .int(let t) = elements[1] {
            timebase = Double(t)
        } else {
            timebase = 0
        }

        // Parse optional fields with defaults
        // lxmd reads both limits from its config with `as_float`, so a stock
        // node announces them as msgpack floats (25000.0, 256.0). Reading
        // only integers dropped every real node to the 1000 KB default.
        // Capped at 1 TB: the number comes off the network, and readers
        // multiply it by 1,000 to get bytes.
        let maxAnnouncedLimit = 1_000_000_000.0
        let perTransferLimit: Int
        if elements.count > 3, let l = LXMRouter.number(elements[3]), l.isFinite, l >= 0 {
            perTransferLimit = Int(min(l, maxAnnouncedLimit))
        } else {
            perTransferLimit = PropagationConstants.DEFAULT_PER_TRANSFER_LIMIT
        }

        let perSyncLimit: Int
        if elements.count > 4, let l = LXMRouter.number(elements[4]), l.isFinite, l >= 0 {
            perSyncLimit = Int(min(l, maxAnnouncedLimit))
        } else {
            perSyncLimit = PropagationConstants.DEFAULT_PER_SYNC_LIMIT
        }

        // Element [5]: [stamp_cost, flexibility, peering_cost], whole numbers
        // (ceil) since LXMF 1.3; a bare number in older nodes. Element [7], when
        // present, carries the same three as real fractional costs and wins
        // (LXMF.py `pn_stamp_cost_from_app_data`). Python's
        // `pn_announce_data_is_valid` refuses the whole announce when [7] is
        // present but not three numbers, and so does this.
        let number = LXMRouter.number
        var stampCost = 0.0
        var stampFlexibility = 0.0
        if elements.count > 5, case .array(let costs) = elements[5] {
            stampCost = costs.count > 0 ? number(costs[0]) ?? 0 : 0
            stampFlexibility = costs.count > 1 ? number(costs[1]) ?? 0 : 0
        } else if elements.count > 5, let c = number(elements[5]) {
            stampCost = c
        }
        if elements.count > 7 {
            guard case .array(let real) = elements[7], real.count >= 3,
                  let c = number(real[0]), let f = number(real[1]), number(real[2]) != nil else {
                return nil
            }
            stampCost = c
            stampFlexibility = f
        }
        // Python clamps to [0, STAMP_COST_CAP] (`get_outbound_propagation_cost`).
        stampCost = Stamps.quantizeCost(min(max(stampCost, 0), Stamps.costCap))

        // Element [6] is metadata dict containing {PN_META_NAME: name_bytes}
        let displayName: String?
        if elements.count > 6, case .map(let metadata) = elements[6] {
            let nameKey = LXMFMessagePackValue.uint(PN_META_NAME)
            if let nameVal = metadata[nameKey] {
                switch nameVal {
                case .binary(let d):
                    displayName = String(data: d, encoding: .utf8)
                case .string(let s):
                    displayName = s
                default:
                    displayName = nil
                }
            } else {
                displayName = nil
            }
        } else {
            displayName = nil
        }

        var version: String?
        if elements.count > 6, case .map(let metadata) = elements[6] {
            switch metadata[LXMFMessagePackValue.uint(PN_META_VERSION)] {
            case .string(let s): version = s
            case .binary(let d): version = String(data: d, encoding: .utf8)
            default: version = nil
            }
        }

        var info = PropagationNodeInfo(
            enabled: enabled,
            timebase: timebase,
            isPropagationNode: isPropNode,
            perTransferLimit: perTransferLimit,
            perSyncLimit: perSyncLimit,
            stampCost: stampCost,
            stampFlexibility: stampFlexibility,
            displayName: displayName
        )
        info.version = version
        return info
    }
}
