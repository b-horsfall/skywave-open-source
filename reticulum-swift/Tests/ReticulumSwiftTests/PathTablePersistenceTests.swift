// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  PathTablePersistenceTests.swift
//  ReticulumSwiftTests
//
//  The on-disk path table, which Skywave switched on in build 25 after a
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

    func testExpiredRoutesAreNotRestoredAndAreDeleted() async throws {
        do {
            let first = try PathTable(databasePath: databasePath)
            await first.loadPersisted()
            await first.record(entry: entry(via: "tcp-hub", emitted: 1_000,
                                            expires: Date().addingTimeInterval(-60)))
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
