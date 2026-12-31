// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  PathTablePersistenceTests.swift
//  ReticulumSwiftTests
//
//  The on-disk path table, which Hail switched on in build 25 after a
//  tester's every route vanished each time iOS relaunched the app. The SQLite
//  half of PathTable had existed for a long time and had never run in
//  production, so these pin the behaviour it is now relied on for.
//

import XCTest
import SQLite3
@testable import ReticulumSwift

final class PathTablePersistenceTests: XCTestCase {

    private var directory: URL!
    private var databasePath: String { directory.appendingPathComponent("paths.sqlite").path }

    override func setUpWithError() throws {
        directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("path-persist-\(UUID().uuidString)")
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
    }

    override func tearDownWithError() throws {
        try? FileManager.default.removeItem(at: directory)
    }

    // MARK: - Helpers

    private let destination = Data(repeating: 0xAB, count: 16)

    /// A random blob whose bytes [5:10] carry `timestamp`, as an announce's do.
    private func blob(_ timestamp: UInt64) -> Data {
        var bytes = Data((0..<5).map { _ in UInt8.random(in: 0...255) })
        for i in (0..<5).reversed() { bytes.append(UInt8((timestamp >> (i * 8)) & 0xFF)) }
        return bytes
    }

    private func entry(
        via interfaceId: String,
        hops: UInt8 = 2,
        emitted: UInt64,
        appData: Data? = nil,
        nextHop: Data? = nil,
        ratchet: Data? = nil,
        expires: Date = Date().addingTimeInterval(PathEntry.standardExpiration)
    ) -> PathEntry {
        PathEntry(
            destinationHash: destination,
            publicKeys: Data((0..<64).map { UInt8($0) }),
            interfaceId: interfaceId,
            hopCount: hops,
            expires: expires,
            randomBlob: blob(emitted),
            ratchet: ratchet,
            appData: appData,
            nextHop: nextHop
        )
    }

    /// A second process's view of the same file.
    private func reopened() async throws -> PathTable {
        let table = try PathTable(databasePath: databasePath)
        await table.loadPersisted()
        return table
    }

    // MARK: - Round trip

    /// Short blobs are the case that was broken. Every blob was bound with a nil
    /// destructor — SQLITE_STATIC — from inside `withUnsafeBytes`, and a `Data`
    /// of 14 bytes or fewer is stored inline, so the pointer it hands out is a
    /// stack copy that is gone before `sqlite3_step` reads it. A display name
    /// like "Blake" in app_data is five bytes.
    func testRouteSurvivesARelaunchWithEveryField() async throws {
        let written = entry(
            via: "tcp-hub",
            hops: 8,
            emitted: 1_000,
            appData: Data("Blake".utf8),
            nextHop: Data(repeating: 0x20, count: 16),
            ratchet: Data(repeating: 0x33, count: 32)
        )
        do {
            let first = try PathTable(databasePath: databasePath)
            await first.loadPersisted()
            await first.record(entry: written)
            await first.flush()
        }

        let second = try await reopened()
        let restored = await second.lookup(destinationHash: destination)
        XCTAssertEqual(restored?.interfaceId, "tcp-hub")
        XCTAssertEqual(restored?.hopCount, 8)
        XCTAssertEqual(restored?.appData, Data("Blake".utf8))
        XCTAssertEqual(restored?.nextHop, Data(repeating: 0x20, count: 16))
        XCTAssertEqual(restored?.ratchet, Data(repeating: 0x33, count: 32))
        XCTAssertEqual(restored?.publicKeys, written.publicKeys)
    }

    /// A row's blobs, as written by this version and by those before it.
    func testRandomBlobsAreReadFromTheirText() {
        func read(_ text: String) -> [Data] {
            Array(text.utf8).withUnsafeBufferPointer { PathTable.decodeRandomBlobs($0) }
        }
        XCTAssertEqual(read(#"["00ff","0a1B2c"]"#), [Data([0x00, 0xFF]), Data([0x0A, 0x1B, 0x2C])])
        XCTAssertEqual(read(#"[ "00ff" , "0a" ]"#), [Data([0x00, 0xFF]), Data([0x0A])])
        XCTAssertEqual(read("[]"), [])
        XCTAssertEqual(read(""), [])
        XCTAssertEqual(read(#"["0"]"#), [])
        XCTAssertEqual(read(#"["zz"]"#), [])
        XCTAssertEqual(read(#"["00ff"#), [])
    }

    func testAFullHistoryOfBlobsSurvivesARelaunch() async throws {
        let blobs = (0..<64).map { blob(UInt64(1_000 + $0)) }
        var written = entry(via: "tcp-hub", emitted: 1_000)
        written.randomBlobs = blobs
        do {
            let first = try PathTable(databasePath: databasePath)
            await first.loadPersisted()
            await first.record(entry: written)
            await first.flush()
        }
        let restored = await (try reopened()).lookup(destinationHash: destination)
        XCTAssertEqual(restored?.randomBlobs, blobs)
    }

    func testExpiredRoutesAreNotRestoredAndAreDeleted() async throws {
        do {
            let first = try PathTable(databasePath: databasePath)
            await first.loadPersisted()
            await first.record(entry: entry(via: "tcp-hub", emitted: 1_000,
                                            expires: Date().addingTimeInterval(-60)))
            await first.flush()
        }

        let second = try PathTable(databasePath: databasePath)
        let adopted = await second.loadPersisted()
        XCTAssertEqual(adopted, 0)
        let lookedUp = await second.lookup(destinationHash: destination)
        XCTAssertNil(lookedUp)

        // Nothing else deletes on a node that does not relay, so the load must.
        XCTAssertEqual(try rowCount(), 0)
    }

    // MARK: - Load ordering

    /// Idempotent, and never over something heard in this run.
    func testLoadingTwiceKeepsTheRouteHeardSince() async throws {
        do {
            let first = try PathTable(databasePath: databasePath)
            await first.loadPersisted()
            await first.record(entry: entry(via: "tcp-old", emitted: 1_000))
            await first.flush()
        }

        let second = try await reopened()
        await second.record(entry: entry(via: "tcp-new", hops: 1, emitted: 2_000))
        let adoptedAgain = await second.loadPersisted()

        XCTAssertEqual(adoptedAgain, 1, "the second call reports the first load")
        let current = await second.lookup(destinationHash: destination)
        XCTAssertEqual(current?.interfaceId, "tcp-new")
    }

    // MARK: - Interface priority

    /// A restored local-network route names an interface from the last run —
    /// usually a spawned child that will not exist until that peer is heard
    /// again — but still ranks as the local network. Without the exemption it
    /// would block a fresh equal-hop Internet announce until it expired.
    func testRestoredRouteDoesNotHoldAFreshEqualHopAnnounce() async throws {
        do {
            let first = try PathTable(databasePath: databasePath)
            await first.loadPersisted()
            await first.record(entry: entry(via: "auto-auto-fe80::1", emitted: 1_000))
            await first.flush()
        }

        let second = try await reopened()
        await second.setInterfacePriority(Self.lanFirst)
        let accepted = await second.record(entry: entry(via: "tcp-hub", emitted: 2_000))

        XCTAssertTrue(accepted)
        let current = await second.lookup(destinationHash: destination)
        XCTAssertEqual(current?.interfaceId, "tcp-hub")
    }

    /// The control: a route heard in *this* run keeps its hold. The exemption
    /// is for memories, not for the rule.
    func testLiveRouteStillHoldsAnEqualHopAnnounce() async throws {
        let table = PathTable()
        await table.setInterfacePriority(Self.lanFirst)
        await table.record(entry: entry(via: "auto-auto-fe80::1", emitted: 1_000))

        let accepted = await table.record(entry: entry(via: "tcp-hub", emitted: 2_000))
        XCTAssertFalse(accepted)
    }

    // MARK: - When rows are written

    private func many(_ count: Int, emitted: UInt64) -> [PathEntry] {
        (0..<count).map { index in
            PathEntry(destinationHash: Data(repeating: UInt8(index), count: 16),
                      publicKeys: Data(repeating: 1, count: 64), interfaceId: "tcp-hub", hopCount: 2,
                      randomBlob: blob(emitted))
        }
    }

    /// A busy hub announces many times a second. Those used to be a write each.
    func testAnnouncesAreSavedTogether() async throws {
        let table = try PathTable(databasePath: databasePath)
        await table.loadPersisted()
        for entry in many(50, emitted: 1_000) { await table.record(entry: entry) }
        XCTAssertEqual(try rowCount(), 0)
        await table.flush()
        XCTAssertEqual(try rowCount(), 50)
    }

    func testTheyAreSavedWithoutBeingAsked() async throws {
        let table = try PathTable(databasePath: databasePath)
        await table.loadPersisted()
        for entry in many(3, emitted: 1_000) { await table.record(entry: entry) }
        try await Task.sleep(nanoseconds: 2_600_000_000)
        XCTAssertEqual(try rowCount(), 3)
    }

    /// The table going away saves what was waiting.
    func testReleasingTheTableSaves() async throws {
        do {
            let table = try PathTable(databasePath: databasePath)
            await table.loadPersisted()
            for entry in many(3, emitted: 1_000) { await table.record(entry: entry) }
        }
        for _ in 0..<50 where try rowCount() == 0 { try await Task.sleep(nanoseconds: 20_000_000) }
        XCTAssertEqual(try rowCount(), 3)
    }

    func testOnlyTheLastStateOfARouteIsSaved() async throws {
        let table = try PathTable(databasePath: databasePath)
        await table.loadPersisted()
        let entries = many(3, emitted: 1_000)
        for entry in entries { await table.record(entry: entry) }
        await table.remove(destinationHash: entries[0].destinationHash)
        await table.flush()
        XCTAssertEqual(try rowCount(), 2)

        await table.removeAll()
        await table.flush()
        XCTAssertEqual(try rowCount(), 0)
    }

    /// Rows written before a path kept more than one blob, or its announce.
    func testRowsFromTheFirstSchemaAreCarriedOver() async throws {
        var db: OpaquePointer?
        XCTAssertEqual(sqlite3_open(databasePath, &db), SQLITE_OK)
        let expires = Date().addingTimeInterval(3600).timeIntervalSince1970
        XCTAssertEqual(sqlite3_exec(db, """
            CREATE TABLE paths (destination_hash BLOB PRIMARY KEY, public_keys BLOB NOT NULL,
                interface_id TEXT NOT NULL, hop_count INTEGER NOT NULL, timestamp REAL NOT NULL,
                expires REAL NOT NULL, random_blob BLOB NOT NULL, ratchet BLOB, app_data BLOB, next_hop BLOB);
            INSERT INTO paths VALUES (x'\(destination.hexString)', x'0102', 'tcp-hub', 3, 1.0, \(expires),
                x'00000000000000000009', NULL, NULL, NULL);
            """, nil, nil, nil), SQLITE_OK)
        sqlite3_close(db)

        let table = try await reopened()
        let carried = await table.lookup(destinationHash: destination)
        XCTAssertEqual(carried?.hopCount, 3)
        XCTAssertEqual(carried?.randomBlobs, [Data([0, 0, 0, 0, 0, 0, 0, 0, 0, 9])])
        XCTAssertEqual(try rowCount(), 1)
    }

    private static let lanFirst: @Sendable (String) -> Int = { id in
        id.hasPrefix("auto") ? 0 : 2
    }

    private func rowCount() throws -> Int {
        var db: OpaquePointer?
        guard sqlite3_open(databasePath, &db) == SQLITE_OK else {
            throw XCTSkip("could not open the database to count rows")
        }
        defer { sqlite3_close(db) }
        var statement: OpaquePointer?
        guard sqlite3_prepare_v2(db, "SELECT COUNT(*) FROM paths", -1, &statement, nil) == SQLITE_OK else {
            return -1
        }
        defer { sqlite3_finalize(statement) }
        guard sqlite3_step(statement) == SQLITE_ROW else { return -1 }
        return Int(sqlite3_column_int(statement, 0))
    }
}
