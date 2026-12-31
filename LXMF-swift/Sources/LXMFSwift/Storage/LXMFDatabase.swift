// Copyright (c) 2026 Torlando Tech LLC.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  LXMFDatabase.swift
//  LXMFSwift
//
//  SQLite database for persisting LXMF messages and conversations using GRDB.
//  Configured with WAL mode for concurrent access between app and Network Extension.
//

import Foundation
import GRDB
import os.log

private let databaseLogger = Logger(subsystem: "net.reticulum.lxmf", category: "LXMFDatabase")

/// Actor for thread-safe LXMF message database operations.
///
/// Manages SQLite database with WAL mode for concurrent access.
/// Stores messages with full wire format for retransmission.
public actor LXMFDatabase {
    // MARK: - Properties

    private let dbPool: DatabasePool

    // MARK: - Initialization

    /// Create or open LXMF database.
    ///
    /// - Parameter path: Database file path
    /// - Throws: DatabaseError if initialization fails
    public init(path: String) throws {
        // Configure database
        var config = Configuration()
        // Wait up to 5 seconds for a lock, from the first statement of each
        // connection on. Set by a statement below, it came after WAL mode, and
        // opening failed while another connection to the file was closing.
        config.busyMode = .timeout(5)
        config.prepareDatabase { db in
            // Enable WAL mode for concurrent reads during writes
            try db.execute(sql: "PRAGMA journal_mode=WAL")
            // Set synchronous mode to NORMAL for better performance
            try db.execute(sql: "PRAGMA synchronous=NORMAL")
        }

        // Create database pool (allows concurrent reads during writes in WAL mode)
        dbPool = try DatabasePool(path: path, configuration: config)

        // Run migrations
        var migrator = DatabaseMigrator()

        // v1: Initial schema
        migrator.registerMigration("v1_initial") { db in
            // Create conversations table
            try db.create(table: "conversations") { t in
                t.column("destination_hash", .blob).primaryKey().notNull()
                t.column("display_name", .text)
                t.column("last_message_timestamp", .double)
                t.column("last_message_preview", .text)
                t.column("unread_count", .integer).defaults(to: 0)
                t.column("is_unread", .integer).defaults(to: 0)
                t.column("created_at", .double).notNull()
                t.column("updated_at", .double).notNull()
            }

            // Create messages table
            try db.create(table: "messages") { t in
                t.column("message_id", .blob).primaryKey().notNull()
                t.column("conversation_hash", .blob).notNull()
                    .references("conversations", column: "destination_hash", onDelete: .cascade)
                t.column("destination_hash", .blob).notNull()
                t.column("source_hash", .blob).notNull()
                t.column("signature", .blob).notNull()
                t.column("timestamp", .double).notNull()
                t.column("title", .blob)
                t.column("content", .blob).notNull()
                t.column("fields", .blob)
                t.column("stamp", .blob)
                t.column("state", .integer).notNull()
                t.column("method", .integer).notNull()
                t.column("delivery_attempts", .integer).defaults(to: 0)
                t.column("progress", .double).defaults(to: 0.0)
                t.column("incoming", .integer).notNull()
                t.column("rssi", .double)
                t.column("snr", .double)
                t.column("q", .double)
                t.column("ratchet_id", .blob)
                t.column("packed_lxmf", .blob).notNull()
                t.column("created_at", .double).notNull()
                t.column("updated_at", .double).notNull()
            }

            // Create indexes for fast queries
            try db.create(index: "idx_messages_conversation_timestamp",
                         on: "messages",
                         columns: ["conversation_hash", "timestamp"])
            try db.create(index: "idx_messages_state",
                         on: "messages",
                         columns: ["state"])
            try db.create(index: "idx_messages_timestamp",
                         on: "messages",
                         columns: ["timestamp"])
            try db.create(index: "idx_conversations_last_timestamp",
                         on: "conversations",
                         columns: ["last_message_timestamp"])
        }

        // v2: Add is_favorite column to conversations
        migrator.registerMigration("v2_add_favorite") { db in
            try db.alter(table: "conversations") { t in
                t.add(column: "is_favorite", .integer).defaults(to: 0)
            }
        }

        // v3: Add icon appearance columns to conversations
        migrator.registerMigration("v3_add_icon_appearance") { db in
            try db.alter(table: "conversations") { t in
                t.add(column: "icon_name", .text)
                t.add(column: "icon_fg_color", .text)
                t.add(column: "icon_bg_color", .text)
            }
        }

        // v4: Add receiving_interface column to messages
        migrator.registerMigration("v4_add_receiving_interface") { db in
            try db.alter(table: "messages") { t in
                t.add(column: "receiving_interface", .text)
            }
        }

        // v5: Add is_pinned column to conversations
        migrator.registerMigration("v5_add_pinned") { db in
            try db.alter(table: "conversations") { t in
                t.add(column: "is_pinned", .integer).defaults(to: 0)
            }
        }

        // v6: Add reply and reaction columns to messages
        migrator.registerMigration("v6_add_replies_reactions") { db in
            try db.alter(table: "messages") { t in
                t.add(column: "reply_to_id", .text)
                t.add(column: "reactions_json", .text)
            }
            try db.create(index: "idx_messages_reply_to", on: "messages", columns: ["reply_to_id"])
        }

        // v7: The delivered transient-ID cache, on disk.
        //
        // Python keeps `locally_delivered_transient_ids` in a msgpack file it
        // loads at startup and expires at MESSAGE_EXPIRY * 6 — 180 days. This
        // port kept it in a dictionary that died with the process and expired
        // after an hour, so a message re-delivered after a relaunch, or an hour
        // later, arrived as new.
        migrator.registerMigration("v7_delivered_transient_ids") { db in
            try db.create(table: "delivered_transient_ids") { t in
                t.column("transient_id", .blob).primaryKey().notNull()
                t.column("delivered_at", .double).notNull()
            }
            try db.create(index: "idx_delivered_transient_ids_at",
                          on: "delivered_transient_ids",
                          columns: ["delivered_at"])
        }

        // v8: whether each message's signature actually verified on arrival.
        //
        // Nullable, and the nullability is the point. `loadMessages` reported
        // every replayed message as `signatureVerified: true`, under a comment
        // claiming failures were "flagged in the record itself" — there was no
        // such column, so a message whose signature failed read VERIFIED after
        // any relaunch. Rows written before this migration genuinely do not
        // know, and NULL says so; claiming either answer for them would be the
        // same mistake in a new place.
        migrator.registerMigration("v8_signature_verified") { db in
            try db.alter(table: "messages") { t in
                t.add(column: "signature_verified", .boolean)
            }
        }

        // v9: take group messages back out of one-to-one conversation summaries.
        //
        // Before `updateConversationForMessage` learned to skip them, every
        // group fan-out leg and invite overwrote the member's preview and
        // timestamp — so a database from those builds shows a group's last
        // message as the last thing said privately to each member. Once, and
        // from the messages themselves, so it needs no record of what was there
        // before.
        migrator.registerMigration("v9_group_messages_leave_conversation_summaries") { db in
            try LXMFDatabase.restoreSummariesOverwrittenByGroupMessages(in: db)
        }

        // v10: the route a message took, as this device saw it.
        //
        // Hail patch. Local only: none of this is in the packed message.
        // Nullable throughout, because rows from before it do not know.
        migrator.registerMigration("v10_message_route") { db in
            try db.alter(table: "messages") { t in
                t.add(column: "hops", .integer)
                t.add(column: "sent_interface", .text)
                t.add(column: "sent_relay", .blob)
                t.add(column: "mailbox_node", .blob)
            }
        }

        // Hail patch: which sent messages this device is still owed a proof
        // for. Zero for every row from before it, which cannot be told apart
        // from one a mailbox holds or another device sent.
        migrator.registerMigration("v11_awaiting_proof") { db in
            try db.alter(table: "messages") { t in
                t.add(column: "awaiting_proof", .integer).notNull().defaults(to: 0)
            }
        }

        // Hail patch: received messages dated after they arrived, from
        // before `saveMessage` stopped taking the sender's word for it.
        migrator.registerMigration("v12_received_dates_not_in_future") { db in
            try LXMFDatabase.correctFutureDates(in: db)
        }

        // v13: when a message was read, here or at the other end.
        //
        // Hail patch. Nullable, and not backfilled: rows from before it do
        // not know.
        migrator.registerMigration("v13_message_read_at") { db in
            try db.alter(table: "messages") { t in
                t.add(column: "read_at", .double)
            }
        }

        // v14: a position update the map refused, so the chat shows it.
        //
        // Hail patch. Null for every other message. See `keepInChat`.
        migrator.registerMigration("v14_position_in_chat") { db in
            try db.alter(table: "messages") { t in
                t.add(column: "position_in_chat", .integer)
            }
        }

        // v15: a received message the app has not had yet.
        //
        // Hail patch. Zero for every row from before it: those were handed
        // over, or it is long too late. The index holds only the ones waiting.
        migrator.registerMigration("v15_awaiting_app") { db in
            try db.alter(table: "messages") { t in
                t.add(column: "awaiting_app", .integer).notNull().defaults(to: 0)
            }
            try db.execute(sql: """
                CREATE INDEX idx_messages_awaiting_app ON messages(timestamp) WHERE awaiting_app = 1
                """)
        }

        try migrator.migrate(dbPool)
    }

    /// Date every received message no later than it arrived, and recompute the
    /// summary of each conversation that had one.
    static func correctFutureDates(in db: Database) throws {
        let wrong = "incoming = 1 AND (timestamp > created_at OR timestamp <= 0)"
        let conversations = try Data.fetchAll(
            db, sql: "SELECT DISTINCT conversation_hash FROM messages WHERE \(wrong)")
        guard !conversations.isEmpty else { return }
        try db.execute(sql: "UPDATE messages SET timestamp = created_at WHERE \(wrong)")

        for hash in conversations {
            guard var conversation = try ConversationRecord
                .filter(Column("destination_hash") == hash).fetchOne(db) else { continue }
            let records = try MessageRecord
                .filter(Column("conversation_hash") == hash)
                .order(Column("timestamp").desc)
                .fetchCursor(db)
            var newest: Double?
            while let record = try records.next() {
                guard !record.isGroupMessage else { continue }
                newest = newest ?? record.timestamp
                // As the live path: an empty body keeps the last readable one.
                if let text = String(data: record.content, encoding: .utf8), !text.isEmpty {
                    conversation.lastMessagePreview = String(text.prefix(100))
                    break
                }
            }
            guard let newest else { continue }
            conversation.lastMessageTimestamp = newest
            try conversation.update(db)
        }
    }

    /// Recompute any conversation summary a group message wrote.
    ///
    /// Only rows whose newest message is a group leg are touched; for every
    /// other row the stored summary already came from a message that belongs
    /// there. Unread counts are left alone: nothing records which messages were
    /// read, so the only honest correction is for a row with no one-to-one
    /// message at all, where every unread was a group leg.
    static func restoreSummariesOverwrittenByGroupMessages(in db: Database) throws {
        for var conversation in try ConversationRecord.fetchAll(db) {
            let records = try MessageRecord
                .filter(Column("conversation_hash") == conversation.destinationHash)
                .order(Column("timestamp").desc)
                .fetchCursor(db)

            var newestIsGroup: Bool?
            var timestamp: Double?
            var preview: String?
            while let record = try records.next() {
                let isGroup = record.isGroupMessage
                if newestIsGroup == nil { newestIsGroup = isGroup }
                guard newestIsGroup == true else { break }
                guard !isGroup else { continue }
                if timestamp == nil { timestamp = record.timestamp }
                // The live path skips messages with nothing to show, to keep
                // the last readable preview, so the rebuild does too.
                if let shown = record.preview {
                    preview = shown
                    break
                }
            }
            guard newestIsGroup == true else { continue }

            conversation.lastMessagePreview = preview
            if let timestamp {
                conversation.lastMessageTimestamp = timestamp
            } else if conversation.displayName == nil {
                // Nothing but group traffic ever passed through this row: it
                // is the placeholder the live path now creates, and hidden the
                // same way.
                conversation.lastMessageTimestamp = 0
                conversation.unreadCount = 0
                conversation.isUnread = 0
            }
            try conversation.update(db)
        }
    }

    // MARK: - Delivered transient IDs

    /// Every transient ID still inside the retention window.
    ///
    /// Read once at router start and held in memory thereafter — the hot path
    /// is a membership test on every inbound message and on every entry of a
    /// propagation LIST, and neither wants a query.
    public func loadDeliveredTransientIDs(notBefore: Date) async throws -> [Data: Date] {
        try await dbPool.read { db in
            let rows = try Row.fetchAll(
                db,
                sql: "SELECT transient_id, delivered_at FROM delivered_transient_ids WHERE delivered_at >= ?",
                arguments: [notBefore.timeIntervalSince1970]
            )
            var result: [Data: Date] = [:]
            for row in rows {
                let id: Data = row["transient_id"]
                let at: Double = row["delivered_at"]
                result[id] = Date(timeIntervalSince1970: at)
            }
            return result
        }
    }

    /// Record one delivered transient ID.
    ///
    /// `INSERT OR REPLACE` rather than `INSERT`: the same id can legitimately be
    /// offered again, and refreshing its timestamp is what keeps a message that
    /// is still circulating from ageing out of the cache while it is still
    /// being offered.
    public func recordDeliveredTransientID(_ id: Data, at: Date) async throws {
        try await dbPool.write { db in
            try db.execute(
                sql: "INSERT OR REPLACE INTO delivered_transient_ids (transient_id, delivered_at) VALUES (?, ?)",
                arguments: [id, at.timeIntervalSince1970]
            )
        }
    }

    /// Drop everything older than the retention window.
    public func pruneDeliveredTransientIDs(before: Date) async throws {
        try await dbPool.write { db in
            try db.execute(
                sql: "DELETE FROM delivered_transient_ids WHERE delivered_at < ?",
                arguments: [before.timeIntervalSince1970]
            )
        }
    }

    // MARK: - Message Operations

    /// Save message to database.
    ///
    /// Creates or updates conversation record based on message.
    ///
    /// - Parameter message: LXMessage to save (must be packed)
    /// - Parameter awaitingApp: The app has yet to be handed this one. Undone
    ///   by `markHandedToApp`; see `messagesAwaitingApp`.
    /// - Throws: DatabaseError or LXMFError if save fails
    public func saveMessage(_ message: LXMessage, awaitingApp: Bool = false) throws {
        // A sender's clock may be wrong, or not a clock at all. Sorted by a date
        // ahead of its arrival, one message sat at the bottom of the thread and
        // the top of the list for good.
        var message = message
        if message.incoming {
            message.timestamp = LXMessage.receivedDate(claimed: message.timestamp, at: Date())
        }
        try dbPool.write { db in
            // Update/create conversation FIRST (foreign key requires it)
            try self.updateConversationForMessage(message, in: db)

            // Create message record
            var record = try MessageRecord(from: message)

            // The route columns are written once, by `updateMessageRoute`, and
            // the router's in-memory copy of a pending message does not carry
            // them. Re-saving that copy must not wipe what was recorded.
            let existing = try MessageRecord
                .filter(Column("message_id") == message.hash)
                .fetchOne(db)
            if let existing {
                record.hops = record.hops ?? existing.hops
                record.sentInterface = record.sentInterface ?? existing.sentInterface
                record.sentRelay = record.sentRelay ?? existing.sentRelay
                record.mailboxNode = record.mailboxNode ?? existing.mailboxNode
                record.receivingInterface = record.receivingInterface ?? existing.receivingInterface
                // Saved again later, it still arrived when it first did.
                if record.incoming { record.timestamp = min(record.timestamp, existing.timestamp) }
                // The router's copy may be older than the proof.
                if !existing.incoming, existing.state == LXMessageState.delivered.rawValue { record.state = existing.state }
                record.readAt = record.readAt ?? existing.readAt
            }

            // Save message (insert or replace)
            try record.save(db)

            if awaitingApp, existing == nil {
                try db.execute(sql: "UPDATE messages SET awaiting_app = 1 WHERE message_id = ?",
                               arguments: [message.hash])
            }
        }
    }

    /// The ids of the received messages that were saved and never handed to
    /// the app, oldest first: it was killed, or crashed, in between.
    public func messagesAwaitingApp() throws -> [Data] {
        try dbPool.read { db in
            try Data.fetchAll(db, sql: """
                SELECT message_id FROM messages WHERE awaiting_app = 1 ORDER BY timestamp ASC
                """)
        }
    }

    /// The app has this message now.
    public func markHandedToApp(id: Data) throws {
        try dbPool.write { db in
            try db.execute(sql: "UPDATE messages SET awaiting_app = 0 WHERE message_id = ? AND awaiting_app = 1",
                           arguments: [id])
        }
    }

    /// Whether a failed save is the message's own fault: a value the table
    /// refuses, which it will refuse every time. Anything else (a full disk, a
    /// locked file) may pass, and the same message can be saved later.
    static func isRefusal(_ error: Error) -> Bool {
        guard let error = error as? DatabaseError else { return false }
        return [.SQLITE_CONSTRAINT, .SQLITE_MISMATCH, .SQLITE_TOOBIG]
            .contains(error.resultCode)
    }

    /// Whether a save failed only because something else held the file.
    static func isLocked(_ error: Error) -> Bool {
        guard let error = error as? DatabaseError else { return false }
        return [.SQLITE_BUSY, .SQLITE_LOCKED].contains(error.resultCode)
    }

    /// Get message by ID.
    ///
    /// - Parameter id: Message hash (32 bytes)
    /// - Returns: LXMessage if found, nil otherwise
    /// - Throws: DatabaseError or LXMFError if retrieval fails
    public func getMessage(id: Data) throws -> LXMessage? {
        try dbPool.read { db in
            guard let record = try MessageRecord
                .filter(Column("message_id") == id)
                .fetchOne(db) else {
                return nil
            }
            return try record.toLXMessage()
        }
    }

    /// Check if message exists.
    ///
    /// - Parameter id: Message hash (32 bytes)
    /// - Returns: True if message exists
    /// - Throws: DatabaseError
    public func hasMessage(id: Data) throws -> Bool {
        try dbPool.read { db in
            try MessageRecord
                .filter(Column("message_id") == id)
                .fetchCount(db) > 0
        }
    }

    /// Whether anything received from this person is kept.
    public func hasIncomingMessage(in conversation: Data) throws -> Bool {
        try dbPool.read { db in
            try !MessageRecord
                .filter(Column("conversation_hash") == conversation && Column("incoming") == true)
                .isEmpty(db)
        }
    }

    /// Get messages for conversation.
    ///
    /// Returns messages ordered by timestamp descending (newest first).
    ///
    /// - Parameters:
    ///   - hash: Conversation destination hash (16 bytes)
    ///   - limit: Maximum number of messages to return
    ///   - offset: Number of messages to skip
    /// - Returns: Array of LXMessage
    /// - Throws: DatabaseError or LXMFError
    public func getMessages(forConversation hash: Data, limit: Int = 50, offset: Int = 0) throws -> [LXMessage] {
        try dbPool.read { db in
            let records = try MessageRecord
                .filter(Column("conversation_hash") == hash)
                .order(Column("timestamp").desc)
                .limit(limit, offset: offset)
                .fetchAll(db)

            return try records.map { try $0.toLXMessage() }
        }
    }

    /// Update message state.
    ///
    /// A sent message that was delivered stays delivered. The recipient's proof
    /// can be written while the router still has an earlier state to write, and
    /// that write used to turn Delivered back into Sent, seen when the app was
    /// next opened.
    ///
    /// - Parameters:
    ///   - id: Message hash (32 bytes)
    ///   - state: New state
    /// - Throws: DatabaseError
    public func updateMessageState(id: Data, state: LXMessageState) throws {
        try dbPool.write { db in
            try db.execute(
                sql: "UPDATE messages SET state = ?, updated_at = ? WHERE message_id = ? AND (incoming = 1 OR state <> ?)",
                arguments: [state.rawValue, Date().timeIntervalSince1970, id, LXMessageState.delivered.rawValue]
            )
        }
    }

    /// Update the delivery method a stored message records.
    ///
    /// Hail patch: a direct message handed to the propagation node in
    /// flight (`LXMRouter.handToPropagation`) kept `method = direct` in its
    /// row, because every later write is state-only. After a relaunch the
    /// row therefore read as a direct send still waiting, not as one in a
    /// mailbox (Hail #183).
    public func updateMessageMethod(id: Data, method: LXDeliveryMethod) throws {
        try dbPool.write { db in
            try db.execute(
                sql: "UPDATE messages SET method = ?, updated_at = ? WHERE message_id = ?",
                arguments: [method.rawValue, Date().timeIntervalSince1970, id]
            )
        }
    }

    /// Record the route an outbound message left on.
    ///
    /// Hail patch. Written when the message leaves, from the path table
    /// as it stood at that moment; a nil argument leaves its column alone.
    public func updateMessageRoute(
        id: Data,
        hops: Int?,
        sentInterface: String?,
        sentRelay: Data?,
        mailboxNode: Data?
    ) throws {
        try dbPool.write { db in
            try db.execute(
                sql: """
                    UPDATE messages SET
                        hops = COALESCE(?, hops),
                        sent_interface = COALESCE(?, sent_interface),
                        sent_relay = COALESCE(?, sent_relay),
                        mailbox_node = COALESCE(?, mailbox_node),
                        updated_at = ?
                    WHERE message_id = ?
                    """,
                arguments: [hops, sentInterface, sentRelay, mailboxNode,
                            Date().timeIntervalSince1970, id]
            )
        }
    }

    /// Get all conversations.
    ///
    /// Returns conversations ordered by last message timestamp descending.
    ///
    /// - Parameters:
    ///   - limit: Maximum number of conversations to return, or nil for every one.
    ///     Hail patch: this defaulted to 100, and callers that asked for
    ///     "all conversations" silently lost the older ones.
    ///   - offset: Number of conversations to skip
    /// - Returns: Array of ConversationRecord
    /// - Throws: DatabaseError
    public func getConversations(limit: Int? = nil, offset: Int = 0) throws -> [ConversationRecord] {
        try dbPool.read { db in
            try ConversationRecord
                .order(Column("last_message_timestamp").desc)
                // SQLite reads a negative limit as no limit.
                .limit(limit ?? -1, offset: offset)
                .fetchAll(db)
        }
    }

    /// Every conversation this device has sent a one-to-one message in.
    ///
    /// Hail addition. Group legs are stored in the member's conversation
    /// too and do not count: sending to a group is not writing to its members.
    public func conversationsWithSentMessages() throws -> [Data] {
        try dbPool.read { db in
            try Data.fetchAll(db, sql: "SELECT destination_hash FROM conversations").filter { hash in
                let sent = try MessageRecord
                    .filter(Column("conversation_hash") == hash && Column("incoming") == 0)
                    .order(Column("timestamp").desc)
                    .fetchCursor(db)
                while let record = try sent.next() {
                    if !record.isGroupMessage { return true }
                }
                return false
            }
        }
    }

    /// Get single conversation by destination hash.
    ///
    /// - Parameter hash: Destination hash (16 bytes)
    /// - Returns: ConversationRecord if found, nil otherwise
    /// - Throws: DatabaseError
    public func getConversation(hash: Data) throws -> ConversationRecord? {
        try dbPool.read { db in
            try ConversationRecord
                .filter(Column("destination_hash") == hash)
                .fetchOne(db)
        }
    }

    /// Mark conversation as read.
    ///
    /// Resets unread count and is_unread flag, updates timestamp.
    ///
    /// - Parameter hash: Destination hash (16 bytes)
    /// - Throws: DatabaseError
    public func markConversationRead(hash: Data) throws {
        try dbPool.write { db in
            try db.execute(
                sql: """
                    UPDATE conversations
                    SET unread_count = 0, is_unread = 0, updated_at = ?
                    WHERE destination_hash = ?
                    """,
                arguments: [Date().timeIntervalSince1970, hash]
            )
        }
    }

    /// Set the unread count for a conversation (e.g. mark as unread with count=1).
    public func setUnreadCount(hash: Data, count: Int) throws {
        try dbPool.write { db in
            try db.execute(
                sql: """
                    UPDATE conversations
                    SET unread_count = ?, is_unread = ?, updated_at = ?
                    WHERE destination_hash = ?
                    """,
                arguments: [count, count > 0 ? 1 : 0, Date().timeIntervalSince1970, hash]
            )
        }
    }

    /// Delete conversation and all its messages.
    ///
    /// Messages are automatically deleted via CASCADE foreign key constraint.
    ///
    /// - Parameter hash: Destination hash (16 bytes)
    /// - Throws: DatabaseError
    public func deleteConversation(hash: Data) throws {
        try dbPool.write { db in
            try db.execute(
                sql: "DELETE FROM conversations WHERE destination_hash = ?",
                arguments: [hash]
            )
        }
    }

    /// Delete a single message by its ID hash.
    ///
    /// - Parameter messageId: Message hash (32 bytes)
    /// - Throws: DatabaseError
    public func deleteMessage(id messageId: Data) throws {
        try dbPool.write { db in
            try db.execute(
                sql: "DELETE FROM messages WHERE message_id = ?",
                arguments: [messageId]
            )
        }
    }

    /// Hail: take the time and preview another of the owner's devices has for a
    /// conversation. `ensureConversation` stamps a new row with "now", which
    /// would put every copied chat at the top of the list with no preview.
    public func adoptSummary(hash: Data, timestamp: Double, preview: String?) throws {
        try dbPool.write { db in
            guard var conversation = try ConversationRecord
                .filter(Column("destination_hash") == hash)
                .fetchOne(db) else { return }
            let newest = try MessageRecord
                .filter(Column("conversation_hash") == hash)
                .order(Column("timestamp").desc)
                .fetchCursor(db)
            while let record = try newest.next() {
                guard !record.isGroupMessage else { continue }
                // Something newer is here already.
                if record.timestamp > timestamp { return }
                break
            }
            conversation.lastMessageTimestamp = timestamp
            conversation.lastMessagePreview = preview
            try conversation.update(db)
        }
    }

    /// Ensure a conversation exists for a destination.
    ///
    /// Creates a new conversation record if one doesn't exist.
    /// If conversation already exists, updates the display name if provided and not already set.
    ///
    /// - Parameters:
    ///   - hash: Destination hash (16 bytes)
    ///   - displayName: Display name for the conversation (optional)
    /// - Throws: DatabaseError
    public func ensureConversation(hash: Data, displayName: String?) throws {
        try dbPool.write { db in
            if var conversation = try ConversationRecord
                .filter(Column("destination_hash") == hash)
                .fetchOne(db) {
                var changed = false
                // Update display name if not already set and we have one
                if conversation.displayName == nil, let displayName = displayName {
                    conversation.displayName = displayName
                    changed = true
                }
                // A row that exists only because group traffic passed through
                // it has no timestamp, and is hidden for that reason. Somebody
                // starting a conversation with a group member has now asked
                // for it, so it gets the "now" a new row would have had.
                if conversation.lastMessageTimestamp == 0 {
                    conversation.lastMessageTimestamp = Date().timeIntervalSince1970
                    changed = true
                }
                if changed {
                    conversation.updatedAt = Date().timeIntervalSince1970
                    try conversation.update(db)
                }
            } else {
                // Create new conversation
                let conversation = ConversationRecord(
                    destinationHash: hash,
                    displayName: displayName,
                    lastMessageTimestamp: Date().timeIntervalSince1970,
                    lastMessagePreview: nil,
                    unreadCount: 0
                )
                try conversation.insert(db)
            }
        }
    }

    /// Set pinned status for a conversation.
    ///
    /// - Parameters:
    ///   - hash: Destination hash (16 bytes)
    ///   - isPinned: Whether to pin the conversation
    /// - Throws: DatabaseError
    public func setPinned(hash: Data, isPinned: Bool) throws {
        try dbPool.write { db in
            try db.execute(
                sql: """
                    UPDATE conversations
                    SET is_pinned = ?, updated_at = ?
                    WHERE destination_hash = ?
                    """,
                arguments: [isPinned ? 1 : 0, Date().timeIntervalSince1970, hash]
            )
        }
    }

    /// Update display name for a conversation.
    ///
    /// - Parameters:
    ///   - hash: Destination hash (16 bytes)
    ///   - displayName: New display name (nil to clear)
    /// - Throws: DatabaseError
    public func updateDisplayName(hash: Data, displayName: String?) throws {
        try dbPool.write { db in
            try db.execute(
                sql: """
                    UPDATE conversations
                    SET display_name = ?, updated_at = ?
                    WHERE destination_hash = ?
                    """,
                arguments: [displayName, Date().timeIntervalSince1970, hash]
            )
        }
    }

    /// Set favorite status for a conversation.
    ///
    /// - Parameters:
    ///   - hash: Destination hash (16 bytes)
    ///   - isFavorite: Whether to mark as favorite
    /// - Throws: DatabaseError
    public func setFavorite(hash: Data, isFavorite: Bool) throws {
        try dbPool.write { db in
            try db.execute(
                sql: """
                    UPDATE conversations
                    SET is_favorite = ?, updated_at = ?
                    WHERE destination_hash = ?
                    """,
                arguments: [isFavorite ? 1 : 0, Date().timeIntervalSince1970, hash]
            )
        }
    }

    /// Update conversation for message.
    ///
    /// Creates conversation if it doesn't exist, updates if it does.
    ///
    /// - Parameter message: Message to update conversation for
    /// - Throws: DatabaseError
    public func updateConversation(for message: LXMessage) throws {
        try dbPool.write { db in
            try updateConversationForMessage(message, in: db)
        }
    }

    /// Get raw message records for conversation (no LXMessage unpacking).
    ///
    /// Returns lightweight MessageRecord structs directly from database,
    /// avoiding expensive MessagePack decode + SHA256 + Ed25519 verification.
    /// Use this for UI display paths where only metadata is needed.
    ///
    /// - Parameters:
    ///   - hash: Conversation destination hash (16 bytes)
    ///   - limit: Maximum number of records to return
    ///   - offset: Number of records to skip
    ///   - withPositionUpdates: false leaves out `LXMessage.isPositionUpdate`.
    /// - Returns: Array of MessageRecord
    /// - Throws: DatabaseError
    public func getMessageRecords(forConversation hash: Data, limit: Int = 200, offset: Int = 0,
                                  withPositionUpdates: Bool = true) throws -> [MessageRecord] {
        try dbPool.read { db in
            var rows = MessageRecord.filter(Column("conversation_hash") == hash)
            if !withPositionUpdates { rows = rows.filter(sql: LXMessage.isNotPositionUpdateSQL) }
            return try rows
                .order(Column("timestamp").desc)
                .limit(limit, offset: offset)
                .fetchAll(db)
        }
    }

    /// Show a received position update in its conversation after all, and
    /// count it as unread: the map did not take it, and it would be nowhere.
    public func keepInChat(positionUpdate message: LXMessage) throws {
        guard message.isPositionUpdate else { return }
        try dbPool.write { db in
            try db.execute(sql: """
                UPDATE messages SET position_in_chat = 1
                WHERE message_id = ? AND incoming = 1 AND position_in_chat IS NULL
                """, arguments: [message.hash])
            guard db.changesCount > 0 else { return }
            var stored = message
            // Dated no later than it arrived. See `saveMessage`.
            stored.timestamp = try Double.fetchOne(
                db, sql: "SELECT timestamp FROM messages WHERE message_id = ?", arguments: [message.hash]) ?? message.timestamp
            try self.updateConversationForMessage(stored, in: db, keepingPosition: true)
        }
    }

    /// What can be told about a stored message without reading its bytes.
    public struct MessageHead: Sendable {
        public let messageId: Data
        public let timestamp: Double
        /// The bytes that are neither words, title nor overhead: its fields.
        public let fieldsLength: Int
        /// Only for a message under `smallMessage`. Reading any column that is
        /// stored after a big one makes SQLite walk through all of it.
        public let small: (incoming: Bool, content: Data)?
    }

    /// Packed, in bytes. A position with its text is about 300.
    public static let smallMessage = 1_000

    /// The newest messages of a conversation, newest first, without the bytes
    /// of any: a page can hold many files. Leaves out position updates.
    public func getMessageHeads(forConversation hash: Data, limit: Int, offset: Int = 0) throws -> [MessageHead] {
        try dbPool.read { db in
            try Row.fetchAll(db, sql: """
                SELECT message_id, timestamp, length(packed_lxmf) AS packed,
                       length(content) + ifnull(length(title), 0) AS words,
                       CASE WHEN length(packed_lxmf) < \(Self.smallMessage) THEN incoming END AS incoming,
                       CASE WHEN length(packed_lxmf) < \(Self.smallMessage) THEN content END AS content
                FROM messages
                WHERE conversation_hash = ? AND \(LXMessage.isNotPositionUpdateSQL)
                ORDER BY timestamp DESC LIMIT ? OFFSET ?
                """, arguments: [hash, limit, offset]).map { row in
                let packed: Int = row["packed"], words: Int = row["words"]
                let incoming: Bool? = row["incoming"]
                return MessageHead(messageId: row["message_id"], timestamp: row["timestamp"],
                                   fieldsLength: packed - LXMFConstants.LXMF_OVERHEAD - words,
                                   small: incoming.map { ($0, row["content"]) })
            }
        }
    }

    /// The newest messages of all conversations from before a moment, newest
    /// first, without position updates.
    public func newestMessageIDs(before moment: Date, limit: Int, offset: Int = 0) throws -> [Data] {
        try dbPool.read { db in
            try Data.fetchAll(db, sql: """
                SELECT message_id FROM messages WHERE timestamp < ? AND \(LXMessage.isNotPositionUpdateSQL)
                ORDER BY timestamp DESC LIMIT ? OFFSET ?
                """, arguments: [moment.timeIntervalSince1970, limit, offset])
        }
    }

    /// The whole of these messages, in no particular order.
    public func getMessageRecords(ids: [Data]) throws -> [MessageRecord] {
        try dbPool.read { db in try MessageRecord.filter(ids.contains(Column("message_id"))).fetchAll(db) }
    }

    /// Load pending outbound messages.
    ///
    /// Returns messages in OUTBOUND state for router to send. A row that
    /// cannot be read is logged and skipped, so it holds up only itself.
    ///
    /// - Returns: Array of LXMessage
    /// - Throws: DatabaseError
    public func loadPendingOutbound() throws -> [LXMessage] {
        try readableMessages(inState: .outbound, order: "timestamp ASC")
    }

    /// Put back in the queue what was stored in the middle of a send, and mark
    /// `.failed` what is too old for it. The process that was sending is gone,
    /// so nothing else will ever move these rows.
    ///
    /// Only for a router that is starting. One that used up its attempts gets
    /// at least one more, like a message whose proof never came.
    public func reopenInterruptedSends(notBefore: Date, attemptLimit: Int) throws {
        try dbPool.write { db in
            for (state, condition) in [(LXMessageState.outbound, "timestamp >= ?"), (.failed, "timestamp < ?")] {
                try db.execute(
                    sql: """
                        UPDATE messages SET state = ?, delivery_attempts = min(delivery_attempts, ?), updated_at = ?
                        WHERE state = ? AND incoming = 0 AND \(condition)
                        """,
                    arguments: [state.rawValue, attemptLimit - 1, Date().timeIntervalSince1970,
                                LXMessageState.sending.rawValue, notBefore.timeIntervalSince1970])
            }
        }
    }

    /// Messages sent straight to their recipient whose delivery proof never
    /// came, written no earlier than `notBefore`. Oldest first.
    ///
    /// Only what this device sent and was itself waiting on
    /// (`markAwaitingProof`): a message copied here from the person's other
    /// device also reads `.sent`, and is that device's to send again.
    public func loadUnprovenOutbound(notBefore: Date) throws -> [LXMessage] {
        try readableMessages(inState: .sent, order: "timestamp ASC",
                             and: "awaiting_proof = 1 AND timestamp >= ?",
                             [notBefore.timeIntervalSince1970])
    }

    /// Every outgoing message in a state that can be read, the rest logged and
    /// left where they are. One bad row used to throw away the whole list.
    private func readableMessages(inState state: LXMessageState, order: String,
                                  and condition: String = "1",
                                  _ arguments: StatementArguments = []) throws -> [LXMessage] {
        try dbPool.read { db in
            let rows = try Row.fetchAll(
                db, sql: "SELECT * FROM messages WHERE state = ? AND \(condition) ORDER BY \(order)",
                arguments: [state.rawValue] + arguments)
            return rows.compactMap { row in
                do {
                    return try MessageRecord(row: row).toLXMessage()
                } catch {
                    let id = Data.fromDatabaseValue(row["message_id"])?.prefix(4)
                        .map { String(format: "%02x", $0) }.joined() ?? "?"
                    databaseLogger.error("Skipped a message that could not be read, \(id, privacy: .public): \(error, privacy: .public)")
                    return nil
                }
            }
        }
    }

    /// Record that a message went straight to its recipient and its proof is
    /// outstanding, with the attempts it has used, so that a relaunch can try
    /// it again within the same budget. A proof that has already come stands.
    public func markAwaitingProof(id: Data, state: LXMessageState, attempts: Int) throws {
        try dbPool.write { db in
            try db.execute(
                sql: """
                    UPDATE messages SET state = ?, awaiting_proof = 1, delivery_attempts = ?, updated_at = ?
                    WHERE message_id = ? AND state <> ?
                    """,
                arguments: [state.rawValue, attempts, Date().timeIntervalSince1970, id,
                            LXMessageState.delivered.rawValue])
        }
    }

    /// Record how many attempts a message has used, and nothing else. The
    /// packed message can be tens of megabytes and is not written again.
    public func updateDeliveryAttempts(id: Data, attempts: Int) throws {
        try dbPool.write { db in
            try db.execute(sql: "UPDATE messages SET delivery_attempts = ? WHERE message_id = ?",
                           arguments: [attempts, id])
        }
    }

    /// Record that a mailbox took a message. No proof of delivery will come
    /// for it, whatever an earlier direct try was waiting for. One that has
    /// already come stands, and so does the mailbox's own refusal: sending the
    /// message again starts by storing it as waiting.
    public func markInMailbox(id: Data) throws {
        try dbPool.write { db in
            try db.execute(
                sql: "UPDATE messages SET state = ?, awaiting_proof = 0, updated_at = ? WHERE message_id = ? AND state NOT IN (?, ?)",
                arguments: [LXMessageState.sent.rawValue, Date().timeIntervalSince1970, id,
                            LXMessageState.delivered.rawValue, LXMessageState.rejected.rawValue])
        }
    }

    /// The states of the newest outbound messages that have a verdict:
    /// delivered, failed or rejected. In flight, sent-without-proof and
    /// cancelled are left out. Newest first.
    public func recentOutboundOutcomes(limit: Int) async throws -> [LXMessageState] {
        let settled = [LXMessageState.delivered, .failed, .rejected].map(\.rawValue)
        return try await dbPool.read { db in
            try UInt8.fetchAll(db, sql: """
                SELECT state FROM messages
                WHERE incoming = 0 AND state IN (?, ?, ?)
                ORDER BY timestamp DESC LIMIT ?
                """, arguments: StatementArguments(settled.map { Int($0) } + [limit]))
        }.compactMap(LXMessageState.init(rawValue:))
    }

    /// Load failed outbound messages.
    ///
    /// Returns messages in FAILED state for retry or inspection.
    ///
    /// - Returns: Array of LXMessage
    /// - Throws: DatabaseError
    public func loadFailedOutbound() throws -> [LXMessage] {
        try readableMessages(inState: .failed, order: "timestamp DESC")
    }

    // MARK: - Reply & Reaction Operations

    /// Update reply-to ID for a message.
    ///
    /// - Parameters:
    ///   - messageId: Message hash (32 bytes)
    ///   - replyToId: The message ID being replied to
    /// - Throws: DatabaseError
    public func updateReplyToId(messageId: Data, replyToId: String) throws {
        try dbPool.write { db in
            try db.execute(
                sql: "UPDATE messages SET reply_to_id = ?, updated_at = ? WHERE message_id = ?",
                arguments: [replyToId, Date().timeIntervalSince1970, messageId]
            )
        }
    }

    /// Update reactions JSON for a message.
    ///
    /// - Parameters:
    ///   - messageId: Message hash (32 bytes)
    ///   - reactionsJson: JSON string encoding the reactions
    /// - Throws: DatabaseError
    public func updateReactions(messageId: Data, reactionsJson: String) throws {
        try dbPool.write { db in
            try db.execute(
                sql: "UPDATE messages SET reactions_json = ?, updated_at = ? WHERE message_id = ?",
                arguments: [reactionsJson, Date().timeIntervalSince1970, messageId]
            )
        }
    }

    /// Get reactions JSON for a message.
    ///
    /// - Parameter messageId: Message hash (32 bytes)
    /// - Returns: JSON string if reactions exist, nil otherwise
    /// - Throws: DatabaseError
    public func getReactionsJson(messageId: Data) throws -> String? {
        try dbPool.read { db in
            try String.fetchOne(db,
                sql: "SELECT reactions_json FROM messages WHERE message_id = ?",
                arguments: [messageId]
            )
        }
    }

    /// Get a single message record by ID (no LXMessage unpacking).
    ///
    /// - Parameter id: Message hash (32 bytes)
    /// - Returns: MessageRecord if found, nil otherwise
    /// - Throws: DatabaseError
    public func getMessageRecord(id: Data) throws -> MessageRecord? {
        try dbPool.read { db in
            try MessageRecord
                .filter(Column("message_id") == id)
                .fetchOne(db)
        }
    }

    // MARK: - Read receipts (Hail patch)

    /// Mark every incoming message in a conversation read, and return the ones
    /// that were not read before, newest first and `limit` at most.
    ///
    /// All of them are marked however many are returned: a long history read
    /// for the first time is not read again message by message.
    ///
    /// - Parameter last: only messages dated up to this, for a thread that was
    ///   read on another device before something newer came.
    @discardableResult
    public func markIncomingRead(
        conversation hash: Data, upTo last: Double = .greatestFiniteMagnitude, at when: Date, limit: Int
    ) throws -> [MessageRecord] {
        // Looked for before the write: it reads through the whole conversation,
        // pictures included, and nothing can be saved while a write goes on.
        let (unread, ids) = try dbPool.read { db in
            let unread = try MessageRecord
                .filter(Column("conversation_hash") == hash)
                .filter(Column("incoming") == true)
                .filter(Column("read_at") == nil)
                .filter(Column("timestamp") <= last)
                .order(Column("timestamp").desc)
                .limit(limit)
                .fetchAll(db)
            guard unread.count >= limit else { return (unread, unread.map(\.messageId)) }
            return (unread, try Data.fetchAll(
                db,
                sql: """
                    SELECT message_id FROM messages
                    WHERE conversation_hash = ? AND incoming = 1 AND read_at IS NULL AND timestamp <= ?
                    """,
                arguments: [hash, last]))
        }
        guard !ids.isEmpty else { return [] }
        try dbPool.write { db in
            for id in ids {
                try db.execute(sql: "UPDATE messages SET read_at = ? WHERE message_id = ? AND read_at IS NULL",
                               arguments: [when.timeIntervalSince1970, id])
            }
        }
        return unread
    }

    /// Record when one received message was read, when that was elsewhere.
    public func markRead(messageId: Data, at when: Date) throws {
        try dbPool.write { db in
            try db.execute(
                sql: "UPDATE messages SET read_at = ? WHERE message_id = ? AND incoming = 1 AND read_at IS NULL",
                arguments: [when.timeIntervalSince1970, messageId]
            )
        }
    }

    /// Record that `recipient` read messages this device sent them, named by
    /// the first bytes of their hashes. Returns the rows it changed, as they
    /// were before.
    ///
    /// A prefix that matches nothing, a message sent to somebody else, and one
    /// already known to be read are all passed over: the names come from the
    /// other end.
    ///
    /// Each is found by its place in the index on ids. Compared with every
    /// message of the conversation, pictures read through each time, a dozen
    /// names can take seconds, and a message that comes in meanwhile cannot be
    /// saved: the router writes through a connection of its own.
    public func markOutgoingRead(prefixes: [Data], recipient: Data, at when: Date) throws -> [MessageRecord] {
        try dbPool.write { db in
            var changed: [MessageRecord] = []
            for prefix in prefixes where !prefix.isEmpty {
                guard let record = try MessageRecord.fetchOne(
                    db,
                    sql: """
                        SELECT * FROM messages
                        WHERE message_id >= ? AND message_id < ?
                          AND +conversation_hash = ? AND incoming = 0 AND read_at IS NULL
                        """,
                    arguments: [prefix, Self.end(ofPrefix: prefix), recipient]
                ) else { continue }
                try db.execute(
                    sql: "UPDATE messages SET read_at = ?, updated_at = ? WHERE message_id = ?",
                    arguments: [when.timeIntervalSince1970, Date().timeIntervalSince1970, record.messageId]
                )
                changed.append(record)
            }
            return changed
        }
    }

    /// The first id after all that begin with `prefix`. Ids are 32 bytes.
    static func end(ofPrefix prefix: Data) -> Data {
        var end = Data(prefix)
        while let last = end.popLast() {
            if last < .max { return end + [last + 1] }
        }
        return Data(repeating: .max, count: max(prefix.count, 32) + 1)
    }

    // MARK: - Icon Appearance

    /// Update peer icon appearance for a conversation.
    ///
    /// - Parameters:
    ///   - hash: Destination hash (16 bytes)
    ///   - iconName: MDI icon name
    ///   - fgColor: Foreground color hex (6 chars)
    ///   - bgColor: Background color hex (6 chars)
    /// - Throws: DatabaseError
    public func updatePeerIcon(_ hash: Data, iconName: String, fgColor: String, bgColor: String) throws {
        try dbPool.write { db in
            try db.execute(
                sql: """
                    UPDATE conversations
                    SET icon_name = ?, icon_fg_color = ?, icon_bg_color = ?, updated_at = ?
                    WHERE destination_hash = ?
                    """,
                arguments: [iconName, fgColor, bgColor, Date().timeIntervalSince1970, hash]
            )
        }
    }

    /// Get peer icon appearance for a conversation.
    ///
    /// - Parameter hash: Destination hash (16 bytes)
    /// - Returns: IconAppearance if set, nil otherwise
    /// - Throws: DatabaseError
    public func getPeerIcon(_ hash: Data) throws -> IconAppearance? {
        try dbPool.read { db in
            guard let record = try ConversationRecord
                .filter(Column("destination_hash") == hash)
                .fetchOne(db) else { return nil }
            guard let name = record.iconName,
                  let fg = record.iconFgColor,
                  let bg = record.iconBgColor else { return nil }
            return IconAppearance(iconName: name, foregroundColor: fg, backgroundColor: bg)
        }
    }

    // MARK: - Private Helpers

    /// Update conversation record for message (internal helper).
    ///
    /// - Parameters:
    ///   - message: Message to update conversation for
    ///   - db: Database connection
    ///   - keepingPosition: true for a position update the chat shows
    /// - Throws: DatabaseError
    private func updateConversationForMessage(_ message: LXMessage, in db: Database,
                                              keepingPosition: Bool = false) throws {
        let conversationHash = message.incoming ? message.sourceHash : message.destinationHash

        // A group fan-out leg is addressed to one member but is not part of the
        // conversation with them. It is stored here because the router persists
        // everything it sends and receives — that is what lets a queued leg
        // survive a relaunch — and the foreign key needs a row to hang it on.
        // It must not touch that row's summary: a Hail tester's group
        // greeting became the last message of both members' one-to-one threads,
        // and an invite would have put "Group invite: …" there.
        //
        // A row created *only* for group traffic gets no timestamp and no
        // preview, which is how the app recognises it and keeps it out of the
        // conversation list until something one-to-one is actually said.
        //
        // A reaction is not something said either. It shows on the message it
        // is for, so it is not unread and does not move the conversation. Nor
        // is the next position of a location share, which shows on the map.
        if message.isGroupMessage || message.isReaction || (message.isPositionUpdate && !keepingPosition) {
            let exists = try ConversationRecord
                .filter(Column("destination_hash") == conversationHash)
                .fetchCount(db) > 0
            if !exists {
                try ConversationRecord(
                    destinationHash: conversationHash,
                    lastMessageTimestamp: 0
                ).insert(db)
            }
            return
        }

        // Try to fetch existing conversation
        if var conversation = try ConversationRecord
            .filter(Column("destination_hash") == conversationHash)
            .fetchOne(db) {

            // Only update preview/timestamp if this message is newer (or equal).
            // This prevents an older outbound save from overwriting a newer
            // incoming message's preview when saves race.
            if message.timestamp >= conversation.lastMessageTimestamp {
                conversation.lastMessageTimestamp = message.timestamp
                conversation.updatedAt = Date().timeIntervalSince1970

                // Skip messages with nothing to show (e.g. telemetry only) to
                // preserve the previous preview.
                if let preview = LXMessage.preview(content: message.content, fields: message.fields) {
                    conversation.lastMessagePreview = preview
                }
            }

            // Increment unread count if incoming (regardless of timestamp)
            if message.incoming {
                conversation.unreadCount += 1
                conversation.isUnread = 1
            }

            try conversation.update(db)
        } else {
            // Create new conversation
            let preview = LXMessage.preview(content: message.content, fields: message.fields)
                ?? String(data: message.content, encoding: .utf8)

            let conversation = ConversationRecord(
                destinationHash: conversationHash,
                displayName: nil,
                lastMessageTimestamp: message.timestamp,
                lastMessagePreview: preview,
                unreadCount: message.incoming ? 1 : 0
            )

            try conversation.insert(db)
        }
    }
}

// MARK: - Group messages

extension LXMessage {
    /// Whether this is one leg of a group message rather than part of the
    /// conversation with the address it was sent to or from.
    ///
    /// Presence of `FIELD_GROUP` is the whole test. LXMF reserves the field for
    /// group traffic and no client uses it for anything else, so whatever the
    /// value's shape, the message belongs to a group thread and not here.
    public var isGroupMessage: Bool {
        fields?[LXMessage.FIELD_GROUP] != nil
    }

    /// Whether this is only a reaction to another message, with no words.
    public var isReaction: Bool {
        content.isEmpty && title.isEmpty && fields?[LXMessage.FIELD_REACTION] != nil
    }

    /// What `FIELD_CUSTOM_TYPE` says on one position of a running location
    /// share, after the first.
    public static let positionUpdateType = "hail.position/1"

    /// Whether this is such a position. It moves the sender on the map and is
    /// not something said, so it has no place in the conversation. Its words
    /// are the coordinates, for apps that know nothing of this.
    public var isPositionUpdate: Bool {
        fields?[LXMFConstants.FIELD_CUSTOM_TYPE] as? String == Self.positionUpdateType
            && content.starts(with: Data("Location: ".utf8))
    }

    /// `isPositionUpdate`, negated, over a stored row. The field is inside the
    /// packed bytes, so this looks for its value there, and only in a row
    /// whose words begin the way a position's do. One the map refused is not
    /// left out: see `LXMFDatabase.keepInChat`.
    public static let isNotPositionUpdateSQL = """
        NOT (substr(content, 1, 10) = CAST('Location: ' AS BLOB) \
        AND instr(packed_lxmf, CAST('\(positionUpdateType)' AS BLOB)) > 0 \
        AND position_in_chat IS NULL)
        """
}

extension MessageRecord {
    /// `LXMessage.preview`, for a stored row. Unpacks only when there is no
    /// text, for the reason given on `isGroupMessage`.
    public var preview: String? {
        LXMessage.preview(content: content, fields: nil)
            ?? LXMessage.preview(content: Data(), fields: (try? LXMessage.unpackFromBytes(packedLxmf))?.fields)
    }

    /// `LXMessage.isGroupMessage`, for a stored row.
    ///
    /// The `fields` column is never written — fields live inside
    /// `packed_lxmf` — so this unpacks. A row that will not unpack is treated
    /// as a one-to-one message, which is what every row was before this test
    /// existed.
    public var isGroupMessage: Bool {
        (try? LXMessage.unpackFromBytes(packedLxmf))?.isGroupMessage ?? false
    }
}
