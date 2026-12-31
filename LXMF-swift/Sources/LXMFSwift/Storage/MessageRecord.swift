// Copyright (c) 2026 Torlando Tech LLC.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  MessageRecord.swift
//  LXMFSwift
//
//  GRDB record for persisting LXMF messages to SQLite.
//  Stores all LXMessage fields including packed wire format for retransmission.
//

import Foundation
import GRDB

/// Database record for LXMF messages.
///
/// Persists all fields from LXMessage including the packed wire format.
/// Supports conversion to/from LXMessage for storage and retrieval.
public struct MessageRecord: Codable, FetchableRecord, PersistableRecord {
    public static let databaseTableName = "messages"

    // MARK: - Database Columns

    /// Message ID (hash, 32 bytes)
    public var messageId: Data

    /// Conversation destination hash (16 bytes)
    public var conversationHash: Data

    /// Message destination hash (16 bytes)
    public var destinationHash: Data

    /// Message source hash (16 bytes)
    public var sourceHash: Data

    /// Ed25519 signature (64 bytes)
    public var signature: Data

    /// Message timestamp (Unix time)
    public var timestamp: Double

    /// Message title (can be empty)
    public var title: Data

    /// Message content
    public var content: Data

    /// Fields dictionary (MessagePack encoded, optional)
    public var fields: Data?

    /// Proof-of-work stamp (optional)
    public var stamp: Data?

    /// Message state (UInt8 raw value)
    public var state: UInt8

    /// Delivery method (UInt8 raw value)
    public var method: UInt8

    /// Number of delivery attempts
    public var deliveryAttempts: Int

    /// Send/receive progress (0.0 to 1.0)
    public var progress: Double

    /// True if incoming message, false if outbound
    public var incoming: Bool

    /// RSSI (signal strength, optional)
    public var rssi: Double?

    /// SNR (signal-to-noise ratio, optional)
    public var snr: Double?

    /// Link quality (optional)
    public var q: Double?

    /// Ratchet ID (optional)
    public var ratchetId: Data?

    /// Human-readable name of the interface that received this message
    public var receivingInterface: String?

    /// ID of the message this is a reply to (optional)
    public var replyToId: String?

    /// JSON-encoded reactions for this message (optional)
    public var reactionsJson: String?

    /// Packed LXMF wire format (for retransmission)
    /// Whether the signature verified when this message arrived.
    ///
    /// `nil` for rows written before the column existed — genuinely unknown,
    /// rather than either answer. Outbound messages are signed by this device,
    /// so they record `true`.
    public var signatureVerified: Bool?

    /// Route, as this device saw it. Skywave patch, local only; see the
    /// matching properties on `LXMessage`. Nil for rows from before v10.
    public var hops: Int?
    public var sentInterface: String?
    public var sentRelay: Data?
    public var mailboxNode: Data?

    /// When it was read, in Unix time. Skywave patch, local only. On an
    /// incoming message, when it was read here; on an outgoing one, when its
    /// recipient said they read it. Nil for unread, and for rows from before
    /// v11.
    public var readAt: Double?

    public var packedLxmf: Data

    /// Record creation timestamp
    public var createdAt: Double

    /// Record update timestamp
    public var updatedAt: Double

    // MARK: - Column Mapping (snake_case to camelCase)

    enum CodingKeys: String, CodingKey {
        case messageId = "message_id"
        case conversationHash = "conversation_hash"
        case destinationHash = "destination_hash"
        case sourceHash = "source_hash"
        case signature
        case timestamp
        case title
        case content
        case fields
        case stamp
        case state
        case method
        case deliveryAttempts = "delivery_attempts"
        case progress
        case incoming
        case rssi
        case snr
        case q
        case ratchetId = "ratchet_id"
        case receivingInterface = "receiving_interface"
        case replyToId = "reply_to_id"
        case reactionsJson = "reactions_json"
        // Missing here while the property and the v8 migration both existed.
        //
        // With an explicit `CodingKeys`, Swift's synthesised `Encodable` skips
        // any property with no case and `Decodable` leaves the optional at nil —
        // silently, with no error anywhere. So `signature_verified` was created
        // as a column, never written, and read back nil for every row: the one
        // fact the migration was added to record was the one thing it did not
        // record, and the transcript reported "not recorded" for messages whose
        // signature had in fact been checked.
        case signatureVerified = "signature_verified"
        case hops
        case sentInterface = "sent_interface"
        case sentRelay = "sent_relay"
        case mailboxNode = "mailbox_node"
        case readAt = "read_at"
        case packedLxmf = "packed_lxmf"
        case createdAt = "created_at"
        case updatedAt = "updated_at"
    }

    // MARK: - Initialization

    /// Create record from LXMessage.
    ///
    /// - Parameter message: LXMessage to persist
    /// - Throws: LXMFError if message not packed or missing required fields
    public init(from message: LXMessage) throws {
        guard let packed = message.packed else {
            throw LXMFError.invalidMessageFormat("Message must be packed before persisting")
        }

        self.messageId = message.hash
        self.destinationHash = message.destinationHash
        self.sourceHash = message.sourceHash
        self.signature = message.signature
        self.timestamp = message.timestamp
        self.title = message.title
        self.content = message.content
        self.stamp = message.stamp
        self.state = message.state.rawValue
        self.method = message.method.rawValue
        self.incoming = message.incoming
        // Recorded at the moment it is known. An outbound message was signed by
        // this device, so `signatureValidated` is false on it for want of
        // anything to check rather than because a check failed — `true` is the
        // honest reading there.
        self.signatureVerified = message.incoming ? message.signatureValidated : true
        self.packedLxmf = packed

        // Conversation hash is destination for incoming, source for outbound
        self.conversationHash = message.incoming ? message.sourceHash : message.destinationHash

        // Fields are already stored in packedLxmf wire format.
        // We restore the complete message from packedLxmf in toLXMessage(),
        // so we don't need to separately serialize the fields dictionary.
        // This column is retained for potential future use in database queries.
        self.fields = nil

        self.deliveryAttempts = message.deliveryAttempts
        self.progress = 0.0
        self.rssi = message.rssi
        self.snr = message.snr
        self.q = message.q
        self.ratchetId = nil
        self.receivingInterface = message.receivingInterface
        self.hops = message.hops
        self.sentInterface = message.sentInterface
        self.sentRelay = message.sentRelay
        self.mailboxNode = message.mailboxNode
        self.readAt = nil  // Written separately, by markIncomingRead and markOutgoingRead

        // Extract reply_to from FIELD_APP_DATA (field 0x10)
        if let appData = message.fields?[LXMessage.FIELD_APP_DATA] as? [String: Any],
           let replyTo = appData["reply_to"] as? String {
            self.replyToId = replyTo
        } else {
            self.replyToId = nil
        }
        self.reactionsJson = nil  // Accumulated separately via updateReactions

        let now = Date().timeIntervalSince1970
        self.createdAt = now
        self.updatedAt = now
    }

    // MARK: - Conversion

    /// Convert record back to LXMessage.
    ///
    /// - Returns: LXMessage reconstructed from record
    /// - Throws: LXMFError if unpacking fails
    public func toLXMessage() throws -> LXMessage {
        // Unpack from stored wire format
        var message = try LXMessage.unpackFromBytes(packedLxmf)

        // Restore state (may have changed from original)
        guard let restoredState = LXMessageState(rawValue: state) else {
            throw LXMFError.invalidMessageFormat("Invalid state value: \(state)")
        }
        message.state = restoredState

        // Restore method
        guard let restoredMethod = LXDeliveryMethod(rawValue: method) else {
            throw LXMFError.invalidMessageFormat("Invalid method value: \(method)")
        }
        message.method = restoredMethod

        // Restore incoming flag (unpackFromBytes hardcodes incoming=true)
        message.incoming = incoming

        // The date it is sorted by, not the one the sender wrote, when that was
        // later than its arrival. The packed bytes and the hash keep theirs.
        if incoming { message.timestamp = timestamp }

        // Restore delivery attempts (prevents infinite retry across restarts)
        message.deliveryAttempts = deliveryAttempts

        // The route is not in the packed bytes, so it comes back from here.
        message.receivingInterface = receivingInterface
        message.hops = hops
        message.sentInterface = sentInterface
        message.sentRelay = sentRelay
        message.mailboxNode = mailboxNode

        return message
    }
}
