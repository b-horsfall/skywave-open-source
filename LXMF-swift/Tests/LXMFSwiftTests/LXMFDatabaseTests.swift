// Copyright (c) 2026 Torlando Tech LLC.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  LXMFDatabaseTests.swift
//  LXMFSwiftTests
//
//  Unit tests for LXMFDatabase persistence layer.
//  Tests verify message and conversation storage operations.
//

import XCTest
@testable import LXMFSwift
import ReticulumSwift

final class LXMFDatabaseTests: XCTestCase {
    private func makeDatabase() throws -> LXMFDatabase {
        let dbPath = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-db-tests-\(UUID().uuidString).db")
            .path
        addTeardownBlock {
            try? FileManager.default.removeItem(atPath: dbPath)
        }
        return try LXMFDatabase(path: dbPath)
    }

    // MARK: - Database Creation Tests

    /// Test database creation with WAL mode
    func testDatabaseCreation() async throws {
        let db = try makeDatabase()

        // Verify database was created (no error means success)
        _ = db  // Suppress unused warning
    }

    // MARK: - Message Tests

    /// Test save and retrieve message
    func testSaveRetrieveMessage() async throws {
        let db = try makeDatabase()

        let sourceIdentity = Identity()
        let destIdentity = Identity()

        var message = LXMessage(
            destinationHash: destIdentity.hash,
            sourceIdentity: sourceIdentity,
            content: "Test message content".data(using: .utf8)!,
            title: "Test Title".data(using: .utf8)!,
            fields: nil,
            desiredMethod: .direct
        )

        // Pack message (required before saving)
        _ = try message.pack()

        // Save message
        try await db.saveMessage(message)

        // Retrieve by ID
        let retrieved = try await db.getMessage(id: message.hash)

        // Verify retrieved message
        XCTAssertNotNil(retrieved, "Message should be retrieved")
        XCTAssertEqual(retrieved!.hash, message.hash, "Hash should match")
        XCTAssertEqual(retrieved!.timestamp, message.timestamp, "Timestamp should match")
        XCTAssertEqual(String(data: retrieved!.title, encoding: .utf8), "Test Title", "Title should match")
        XCTAssertEqual(String(data: retrieved!.content, encoding: .utf8), "Test message content", "Content should match")
    }

    /// Test hasMessage returns false for unknown ID
    func testMessageNotFound() async throws {
        let db = try makeDatabase()

        let nonExistentId = Data(repeating: 0xFF, count: 32)
        let hasMessage = try await db.hasMessage(id: nonExistentId)

        XCTAssertFalse(hasMessage, "hasMessage should return false for unknown ID")
    }

    /// Test update message state
    func testUpdateMessageState() async throws {
        let db = try makeDatabase()

        let sourceIdentity = Identity()
        let destIdentity = Identity()

        var message = LXMessage(
            destinationHash: destIdentity.hash,
            sourceIdentity: sourceIdentity,
            content: "Test".data(using: .utf8)!,
            title: Data(),
            fields: nil,
            desiredMethod: .direct
        )
        _ = try message.pack()
        try await db.saveMessage(message)

        // Update state to SENT
        try await db.updateMessageState(id: message.hash, state: .sent)

        // Retrieve and verify
        let retrieved = try await db.getMessage(id: message.hash)
        XCTAssertEqual(retrieved?.state, .sent, "State should be updated to SENT")
    }

    /// A direct send handed to the propagation node must read back as
    /// propagated, or a relaunch shows a mailbox send as a direct one still
    /// waiting (Hail #183).
    func testUpdateMessageMethodPersists() async throws {
        let db = try makeDatabase()

        var message = LXMessage(
            destinationHash: Identity().hash,
            sourceIdentity: Identity(),
            content: "Fallback".data(using: .utf8)!,
            title: Data(),
            fields: nil,
            desiredMethod: .direct
        )
        _ = try message.pack()
        try await db.saveMessage(message)

        try await db.updateMessageMethod(id: message.hash, method: .propagated)
        try await db.updateMessageState(id: message.hash, state: .sent)

        let retrieved = try await db.getMessage(id: message.hash)
        XCTAssertEqual(retrieved?.method, .propagated)
        XCTAssertEqual(retrieved?.state, .sent)
    }

    /// The route a sent message left on is written once and must survive the
    /// router re-saving its in-memory copy, which does not carry it.
    func testMessageRouteSurvivesResave() async throws {
        let db = try makeDatabase()
        let relay = Data(repeating: 0xAB, count: 16)
        let mailbox = Data(repeating: 0xCD, count: 16)

        var message = LXMessage(
            destinationHash: Identity().hash,
            sourceIdentity: Identity(),
            content: "Route".data(using: .utf8)!,
            title: Data(),
            fields: nil,
            desiredMethod: .direct
        )
        _ = try message.pack()
        try await db.saveMessage(message)

        try await db.updateMessageRoute(id: message.hash, hops: 3, sentInterface: "tcp-hail",
                                        sentRelay: relay, mailboxNode: mailbox)
        // The router's copy, without the route, saved again.
        message.state = .sent
        try await db.saveMessage(message)

        let record = try await db.getMessageRecord(id: message.hash)
        XCTAssertEqual(record?.hops, 3)
        XCTAssertEqual(record?.sentInterface, "tcp-hail")
        XCTAssertEqual(record?.sentRelay, relay)
        XCTAssertEqual(record?.mailboxNode, mailbox)

        let restored = try await db.getMessage(id: message.hash)
        XCTAssertEqual(restored?.hops, 3)
        XCTAssertEqual(restored?.sentRelay, relay)
    }

    // MARK: - Conversation Tests

    /// Test conversation creation on message save
    func testConversationCreation() async throws {
        let db = try makeDatabase()

        let sourceIdentity = Identity()
        let destIdentity = Identity()

        var message = LXMessage(
            destinationHash: destIdentity.hash,
            sourceIdentity: sourceIdentity,
            content: "First message".data(using: .utf8)!,
            title: Data(),
            fields: nil,
            desiredMethod: .direct
        )
        _ = try message.pack()

        // Save message
        try await db.saveMessage(message)

        // Get conversations
        let conversations = try await db.getConversations()

        XCTAssertEqual(conversations.count, 1, "Should have 1 conversation")
        XCTAssertEqual(conversations[0].destinationHash, destIdentity.hash, "Conversation hash should match destination")
        XCTAssertEqual(conversations[0].lastMessageTimestamp, message.timestamp, "Last timestamp should match")
    }

    /// Test conversation update with multiple messages
    func testConversationUpdate() async throws {
        let db = try makeDatabase()

        let sourceIdentity = Identity()
        let destIdentity = Identity()

        // Send first message
        var message1 = LXMessage(
            destinationHash: destIdentity.hash,
            sourceIdentity: sourceIdentity,
            content: "First message".data(using: .utf8)!,
            title: Data(),
            fields: nil,
            desiredMethod: .direct
        )
        _ = try message1.pack()
        try await db.saveMessage(message1)

        // Wait a moment to ensure different timestamp
        try await Task.sleep(nanoseconds: 10_000_000)

        // Send second message
        var message2 = LXMessage(
            destinationHash: destIdentity.hash,
            sourceIdentity: sourceIdentity,
            content: "Second message".data(using: .utf8)!,
            title: Data(),
            fields: nil,
            desiredMethod: .direct
        )
        _ = try message2.pack()
        try await db.saveMessage(message2)

        // Get conversations
        let conversations = try await db.getConversations()

        XCTAssertEqual(conversations.count, 1, "Should still have 1 conversation")
        XCTAssertEqual(conversations[0].lastMessageTimestamp, message2.timestamp, "Last timestamp should be updated")
        XCTAssertTrue(conversations[0].lastMessagePreview?.contains("Second message") ?? false, "Preview should be updated")
    }

    /// A photo, voice message or file sent without text used to leave the
    /// previous message's words beside the new time.
    func testAMessageWithNoTextIsPreviewedByWhatItCarries() async throws {
        let db = try makeDatabase()
        let me = Identity(), them = Identity()
        func preview(after content: String, _ fields: [UInt8: Any]?) async throws -> String? {
            try await Task.sleep(nanoseconds: 5_000_000)
            var message = LXMessage(destinationHash: them.hash, sourceIdentity: me,
                                    content: Data(content.utf8), title: Data(),
                                    fields: fields, desiredMethod: .direct)
            _ = try message.pack()
            try await db.saveMessage(message)
            // The stored row must say the same, or the rebuild would undo it.
            let row = try await db.getMessageRecord(id: message.hash)
            let live = try await db.getConversations().first?.lastMessagePreview
            if fields?[LXMessage.FIELD_FILE_ATTACHMENTS] != nil || !content.isEmpty {
                XCTAssertEqual(row?.preview, live)
            }
            return live
        }
        let bytes = Data([1, 2, 3])
        func file(_ name: String) -> [UInt8: Any] { [LXMessage.FIELD_FILE_ATTACHMENTS: [[name, bytes] as [Any]]] }

        var shown = try await preview(after: "", file("plan.pdf"))
        XCTAssertEqual(shown, "plan.pdf", "The first message of a chat")
        shown = try await preview(after: "Hello", nil)
        XCTAssertEqual(shown, "Hello")
        shown = try await preview(after: "", [LXMessage.FIELD_IMAGE: ["jpg", bytes] as [Any]])
        XCTAssertEqual(shown, "Photo")
        shown = try await preview(after: "", [LXMessage.FIELD_AUDIO: [16, bytes] as [Any]])
        XCTAssertEqual(shown, "Voice Message")
        shown = try await preview(after: "", file("IMG_0042.MOV"))
        XCTAssertEqual(shown, "Video")
        shown = try await preview(after: "", file("a\u{202E}b\n.txt"))
        XCTAssertEqual(shown, "ab.txt", "A name can't turn the line around or break it")
        shown = try await preview(after: "", file("plan.pdf" + String(repeating: " ", count: 60) + "\u{3164}.exe"))
        XCTAssertEqual(shown, "plan.pdf .exe", "A gap can't hide the ending")
        shown = try await preview(after: "", file(String(repeating: "a", count: 90) + ".exe"))
        XCTAssertEqual(shown, String(repeating: "a", count: 26) + "\u{2026}" + String(repeating: "a", count: 9) + ".exe",
                       "A long name keeps its ending")
        shown = try await preview(after: "Here it is", file("plan.pdf"))
        XCTAssertEqual(shown, "Here it is", "Text wins over the file")
        shown = try await preview(after: "", [0x02: bytes])
        XCTAssertEqual(shown, "Here it is", "Telemetry alone shows nothing, so the last words stay")
    }

    /// A reaction shows on the message it is for. It used to count as an unread
    /// message and move the chat to the top of the list.
    func testAReactionIsNotUnreadAndDoesNotMoveTheChat() async throws {
        let db = try makeDatabase()
        let them = Identity()
        func arrive(_ words: String, at time: Double, _ fields: [UInt8: Any]? = nil) async throws -> ConversationRecord? {
            var message = LXMessage(destinationHash: Data(repeating: 0xEE, count: 16), sourceIdentity: them,
                                    content: Data(words.utf8), title: Data(), fields: fields, desiredMethod: .direct)
            message.timestamp = time
            _ = try message.pack()
            // As it comes off the wire, where the field's map has other key types.
            message = try LXMessage.unpackFromBytes(message.packed!)
            message.incoming = true
            try await db.saveMessage(message)
            return try await db.getConversations().first
        }
        let reaction: [UInt8: Any] = [
            LXMessage.FIELD_REACTION: [0: Data(repeating: 1, count: 32), 1: Data("👍".utf8)] as [UInt8: Any]]

        var row = try await arrive("", at: 500, reaction)
        XCTAssertEqual(row?.lastMessageTimestamp, 0, "A reaction alone doesn't start a chat")
        XCTAssertEqual(row?.unreadCount, 0)
        row = try await arrive("Hello", at: 1_000)
        XCTAssertEqual(row?.unreadCount, 1)
        row = try await arrive("", at: 2_000, reaction)
        XCTAssertEqual(row?.unreadCount, 1)
        XCTAssertEqual(row?.lastMessageTimestamp, 1_000)
        XCTAssertEqual(row?.lastMessagePreview, "Hello")
        row = try await arrive("With words", at: 3_000, reaction)
        XCTAssertEqual(row?.unreadCount, 2, "Words are never swallowed")
        XCTAssertEqual(row?.lastMessagePreview, "With words")
    }

    /// Chats past the hundredth used to be left out.
    func testEveryConversationIsReturned() async throws {
        let db = try makeDatabase()
        let count = 1_200
        for index in 0 ..< count {
            try await db.ensureConversation(hash: Self.address(index), displayName: "Peer \(index)")
        }

        let all = try await db.getConversations()
        XCTAssertEqual(all.count, count)
        XCTAssertEqual(Set(all.map(\.destinationHash)).count, count)
        XCTAssertEqual(all.map(\.lastMessageTimestamp), all.map(\.lastMessageTimestamp).sorted(by: >))

        let page = try await db.getConversations(limit: 50, offset: 100)
        XCTAssertEqual(page.map(\.destinationHash), all[100 ..< 150].map(\.destinationHash),
                       "a caller that asks for a page still gets one")
        let rest = try await db.getConversations(offset: 1_150)
        XCTAssertEqual(rest.count, 50)
    }

    /// Writing to somebody counts. Hearing from them, or sharing a group with
    /// them, does not.
    func testConversationsWithSentMessages() async throws {
        let db = try makeDatabase()
        let identity = Identity()

        func message(to destination: Data, group: Bool = false, incoming: Bool = false) throws -> LXMessage {
            var message = LXMessage(
                destinationHash: destination, sourceIdentity: identity,
                content: Data("hello".utf8), title: Data(),
                fields: group ? [LXMessage.FIELD_GROUP: Data("group".utf8)] : nil,
                desiredMethod: .direct
            )
            _ = try message.pack()
            message.incoming = incoming
            return message
        }

        let writtenTo = Self.address(1), groupOnly = Self.address(2), both = Self.address(3)
        try await db.saveMessage(message(to: writtenTo))
        try await db.saveMessage(message(to: groupOnly, group: true))
        try await db.saveMessage(message(to: both))
        try await db.saveMessage(message(to: both, group: true))
        try await db.saveMessage(message(to: Self.address(4), incoming: true))

        let hashes = try await db.conversationsWithSentMessages()
        XCTAssertEqual(Set(hashes), [writtenTo, both])
    }

    private static func address(_ index: Int) -> Data {
        withUnsafeBytes(of: UInt64(index).bigEndian) { Data($0) } + Data(repeating: 0, count: 8)
    }

    // MARK: - Outbound Queue Tests

    /// Test load pending outbound messages
    func testLoadPendingOutbound() async throws {
        let db = try makeDatabase()

        let sourceIdentity = Identity()
        let destIdentity = Identity()

        // Create outbound message
        var message = LXMessage(
            destinationHash: destIdentity.hash,
            sourceIdentity: sourceIdentity,
            content: "Outbound".data(using: .utf8)!,
            title: Data(),
            fields: nil,
            desiredMethod: .direct
        )
        _ = try message.pack()

        // Save (should be in OUTBOUND state)
        try await db.saveMessage(message)

        // Load pending
        let pending = try await db.loadPendingOutbound()

        XCTAssertEqual(pending.count, 1, "Should have 1 pending message")
        XCTAssertEqual(pending[0].hash, message.hash, "Pending message hash should match")
    }

    /// Test load failed outbound messages
    func testLoadFailedOutbound() async throws {
        let db = try makeDatabase()

        let sourceIdentity = Identity()
        let destIdentity = Identity()

        var message = LXMessage(
            destinationHash: destIdentity.hash,
            sourceIdentity: sourceIdentity,
            content: "Failed".data(using: .utf8)!,
            title: Data(),
            fields: nil,
            desiredMethod: .direct
        )
        _ = try message.pack()
        try await db.saveMessage(message)

        // Update state to FAILED
        try await db.updateMessageState(id: message.hash, state: .failed)

        // Load failed
        let failed = try await db.loadFailedOutbound()

        XCTAssertEqual(failed.count, 1, "Should have 1 failed message")
        XCTAssertEqual(failed[0].state, .failed, "Message should be in FAILED state")
    }

    // MARK: - Pagination Tests

    /// Test get messages with pagination
    func testGetMessagesPagination() async throws {
        let db = try makeDatabase()

        let sourceIdentity = Identity()
        let destIdentity = Identity()

        // Create multiple messages
        for i in 1...5 {
            var message = LXMessage(
                destinationHash: destIdentity.hash,
                sourceIdentity: sourceIdentity,
                content: "Message \(i)".data(using: .utf8)!,
                title: Data(),
                fields: nil,
                desiredMethod: .direct
            )
            _ = try message.pack()
            try await db.saveMessage(message)
            try await Task.sleep(nanoseconds: 10_000_000)  // Ensure different timestamps
        }

        // Get messages with limit
        let messages = try await db.getMessages(forConversation: destIdentity.hash, limit: 3, offset: 0)

        XCTAssertEqual(messages.count, 3, "Should return 3 messages with limit")
        // Messages should be ordered by timestamp descending (newest first)
        XCTAssertGreaterThan(messages[0].timestamp, messages[1].timestamp, "Messages should be ordered by timestamp DESC")
    }

    // MARK: - Unread Count Tests

    /// Test unread count for incoming messages
    func testUnreadCount() async throws {
        let db = try makeDatabase()

        // Create incoming message by unpacking
        let sourceIdentity = Identity()
        let destIdentity = Identity()

        var message = LXMessage(
            destinationHash: destIdentity.hash,
            sourceIdentity: sourceIdentity,
            content: "Incoming message".data(using: .utf8)!,
            title: Data(),
            fields: nil,
            desiredMethod: .direct
        )
        let packed = try message.pack()

        // Unpack to make it incoming
        var incomingMessage = try LXMessage.unpackFromBytes(packed)
        incomingMessage.state = .delivered

        // Save incoming message
        try await db.saveMessage(incomingMessage)

        // Get conversations
        let conversations = try await db.getConversations()

        XCTAssertEqual(conversations.count, 1, "Should have 1 conversation")
        XCTAssertEqual(conversations[0].unreadCount, 1, "Unread count should be 1 for incoming message")
        XCTAssertTrue(conversations[0].hasUnreadMessages, "hasUnreadMessages should be true")
    }
}

// MARK: - Columns that exist but were never written

/// The v8 migration added a `signature_verified` column and `MessageRecord`
/// gained the matching property — `init(from:)` even populates it, recording
/// `true` for anything this device sent. But the explicit `CodingKeys` enum had
/// no case for it, and with an explicit `CodingKeys` Swift's synthesised
/// `Encodable` silently skips a property that has no case while `Decodable`
/// leaves the optional at nil. No error, no warning.
///
/// So the column was created on every device, written by nothing, and read back
/// nil for every row — and `Probe` duly reported "not recorded" for messages
/// whose signature had in fact been checked.
///
/// A round trip is the only shape of test that catches this. Every existing
/// database test passed throughout, because none of them stored the field and
/// read it back.
extension LXMFDatabaseTests {

    func testSignatureVerifiedSurvivesARoundTrip() async throws {
        let db = try makeDatabase()

        var message = LXMessage(
            destinationHash: Identity().hash,
            sourceIdentity: Identity(),
            content: Data("round trip".utf8),
            title: Data("t".utf8),
            fields: nil,
            desiredMethod: .direct)
        _ = try message.pack()
        try await db.saveMessage(message)

        // Outgoing, so `MessageRecord.init(from:)` records `true`: this device
        // signed it, and that is not in doubt.
        let expected = try MessageRecord(from: message).signatureVerified
        XCTAssertEqual(expected, true, "precondition: the record is built with it set")

        let rows = try await db.getMessageRecords(forConversation: message.destinationHash)
        let stored = rows.first { $0.messageId == message.hash }
        XCTAssertNotNil(stored, "precondition: the message was stored at all")
        XCTAssertEqual(stored?.signatureVerified, true,
                       "the one fact the v8 migration exists to record")
    }
}
