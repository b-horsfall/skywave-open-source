// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  PathTable.swift
//  ReticulumSwift
//
//  Path table for storing learned routes from announces with SQLite persistence.
//  When an announce is received and validated, the path is recorded here.
//  When sending a packet, the path table is consulted to find the route.
//

import Foundation
import SQLite3
import os.log

/// SQLite destructor sentinel meaning "copy the value; caller's buffer may be freed".
/// SQLITE_STATIC is 0 (default when nil is passed). SQLITE_TRANSIENT is -1.
/// This MUST be used whenever the value is backed by a Swift temporary buffer
/// (e.g. `sqlite3_bind_text(..., someSwiftString, ...)`), otherwise SQLite
/// holds a dangling pointer and reads corrupted bytes when the statement
/// actually executes.
private let SQLITE_TRANSIENT = unsafeBitCast(-1, to: sqlite3_destructor_type.self)

private let logger = Logger(subsystem: "net.reticulum", category: "PathTable")

// MARK: - Path Table Errors

/// Errors from path table operations
public enum PathTableError: Error, Sendable, Equatable {
    /// Path not found in table
    case pathNotFound

    /// Path exists but has expired
    case pathExpired

    /// Database error
    case databaseError(String)
}

// MARK: - Path Table

/// Path table for routing with optional SQLite persistence.
///
/// The path table stores routing information learned from validated announces.
/// It enables routing packets to known destinations by looking up the best path.
///
/// Key operations:
/// - **record()**: Store a path from a validated announce
/// - **lookup()**: Find a path for a destination hash
/// - **cleanup()**: Remove expired entries
/// - **pathUpdates**: AsyncStream for real-time path notifications
///
/// Thread safety is ensured via actor isolation.
/// When initialized with a database path, paths persist across app launches.
public actor PathTable {

    // MARK: - Storage

    /// Paths indexed by destination hash (in-memory cache)
    private var paths: [Data: PathEntry] = [:]

    /// SQLite database handle for persistence
    private var db: OpaquePointer?

    /// Path to database file (nil for in-memory only)
    private let databasePath: String?

    /// How many entries the persisted table yielded, or nil until it has been
    /// read. Makes `loadPersisted()` idempotent: the initializer starts a load
    /// and an embedding app may also await one, and whichever runs second must
    /// not read the file again over entries learned in between.
    private var persistedLoadCount: Int?

    /// Destinations whose entry came from disk and has not been replaced by
    /// anything heard in this run.
    ///
    /// Exempt from the interface-priority hold in `record(entry:)`. The hold
    /// exists so a live LAN path is not displaced by an equal-hop LoRa announce
    /// arriving later; a *restored* path is not live — it names an interface
    /// from the previous run, often a spawned child ("auto-auto-fe80::…") that
    /// will not exist until that peer is heard again — and its rank is still
    /// computed from the parent it once belonged to. Without the exemption a
    /// restored local-network route would block a fresh equal-hop Internet
    /// announce for up to the full expiry.
    private var restoredKeys: Set<Data> = []

    // MARK: - Waiting to be saved

    /// Destinations whose row no longer matches `paths`.
    private var unsaved: Set<Data> = []

    /// Writes `unsaved` shortly after the first change in it.
    private var saveTask: Task<Void, Never>?

    /// Set once the migrations have run, before which rows can't be written.
    private var schemaIsCurrent = false

    /// How long a change waits for others to join it, and how many may wait.
    private static let saveDelay: TimeInterval = 2
    private static let maxUnsaved = 500

    // MARK: - Event Stream

    /// Continuation for emitting path updates
    private var pathUpdateContinuation: AsyncStream<PathEntry>.Continuation?

    /// Stream of path updates for real-time UI notifications.
    /// Emits whenever a new path is recorded (not duplicates or worse paths).
    public nonisolated var pathUpdates: AsyncStream<PathEntry> {
        AsyncStream { continuation in
            Task {
                await self.setPathUpdateContinuation(continuation)
            }
        }
    }

    /// Set the continuation for path updates (called from AsyncStream initializer)
    private func setPathUpdateContinuation(_ continuation: AsyncStream<PathEntry>.Continuation) {
        self.pathUpdateContinuation = continuation
        continuation.onTermination = { @Sendable _ in
            Task { await self.clearPathUpdateContinuation() }
        }
    }

    /// Clear the continuation when stream is terminated
    private func clearPathUpdateContinuation() {
        self.pathUpdateContinuation = nil
    }

    // MARK: - Initialization

    /// Create a path table with optional SQLite persistence.
    ///
    /// - Parameter databasePath: Path to SQLite database file, or nil for in-memory only
    /// - Throws: PathTableError.databaseError if database cannot be opened
    public init(databasePath: String? = nil) throws {
        self.databasePath = databasePath

        if let dbPath = databasePath {
            // Open or create database
            if sqlite3_open(dbPath, &db) != SQLITE_OK {
                let error = String(cString: sqlite3_errmsg(db))
                // A failed open still allocates a handle, and a throwing
                // initializer never reaches `deinit` to close it.
                sqlite3_close(db)
                throw PathTableError.databaseError("Failed to open database: \(error)")
            }

            // Wait out another connection rather than failing. There is one
            // whenever the node restarts in-process (an identity replace stops
            // and starts it), and the last connection to a WAL database
            // checkpoints under an exclusive lock as it closes — so the new
            // table's first statement could land inside the old one's close
            // and throw "database is locked", which `NodeService` would take
            // as a reason to run without remembered routes.
            sqlite3_busy_timeout(db, 5_000)

            // Create table with random_blobs column (JSON-encoded [Data])
            let createSQL = """
                CREATE TABLE IF NOT EXISTS paths (
                    destination_hash BLOB PRIMARY KEY,
                    public_keys BLOB NOT NULL,
                    interface_id TEXT NOT NULL,
                    hop_count INTEGER NOT NULL,
                    timestamp REAL NOT NULL,
                    expires REAL NOT NULL,
                    random_blobs TEXT NOT NULL,
                    ratchet BLOB,
                    app_data BLOB,
                    next_hop BLOB,
                    announce_data BLOB
                )
                """
            if sqlite3_exec(db, createSQL, nil, nil, nil) != SQLITE_OK {
                let error = String(cString: sqlite3_errmsg(db))
                sqlite3_close(db)
                throw PathTableError.databaseError("Failed to create table: \(error)")
            }

            // No fsync per write: WAL with NORMAL sync is durable across an app
            // kill, which is the only crash an iOS process meets. A kill does
            // lose what `flush()` hadn't written yet, a couple of seconds of
            // routes that the next announces restore.
            sqlite3_exec(db, "PRAGMA journal_mode=WAL", nil, nil, nil)
            sqlite3_exec(db, "PRAGMA synchronous=NORMAL", nil, nil, nil)

            // Migrate and load in a Task to satisfy actor isolation. Callers
            // that need to know when the table is populated await
            // `loadPersisted()`, which is the same load and runs at most once.
            Task { [self] in
                let pathCount = await loadPersisted()
                logger.info("Loaded \(pathCount) paths from database: \(dbPath)")
            }
        }
    }

    deinit {
        if let db = db {
            if !unsaved.isEmpty, schemaIsCurrent {
                _ = Self.write(unsaved, from: paths, to: db)
            }
            sqlite3_close(db)
        }
    }

    /// Create an empty in-memory path table (convenience initializer).
    public init() {
        self.databasePath = nil
        self.db = nil
    }

    // MARK: - Path State Management

    /// Path states indexed by destination hash.
    /// Separate from PathEntry to match Python's Transport.path_states dict.
    private var pathStates: [Data: Int] = [:]

    /// Mark a path as unresponsive (failed communication attempt).
    public func markPathUnresponsive(_ destinationHash: Data) {
        guard paths[destinationHash] != nil else { return }
        pathStates[destinationHash] = TransportConstants.PATH_STATE_UNRESPONSIVE
    }

    /// Reset a path to unknown state (e.g., when a new announce is accepted).
    public func markPathUnknownState(_ destinationHash: Data) {
        guard paths[destinationHash] != nil else { return }
        pathStates[destinationHash] = TransportConstants.PATH_STATE_UNKNOWN
    }

    /// Check if a path is marked unresponsive.
    public func isPathUnresponsive(_ destinationHash: Data) -> Bool {
        return pathStates[destinationHash] == TransportConstants.PATH_STATE_UNRESPONSIVE
    }

    /// Mark a path as responsive after successful communication (M10).
    /// Called after link establishment confirms the path is alive.
    public func markPathResponsive(_ destinationHash: Data) {
        guard paths[destinationHash] != nil else { return }
        pathStates[destinationHash] = TransportConstants.PATH_STATE_RESPONSIVE
        // A link came up over it, so it is a live path now, not a memory.
        restoredKeys.remove(destinationHash)
    }

    // MARK: - Better Interface

    /// Whether the app ranks interface `a` above `b`. False without a ranking.
    func outranks(_ a: String, _ b: String) -> Bool {
        guard let rank = interfacePriority else { return false }
        return rank(a) < rank(b)
    }

    /// Move a route to a better interface that carried the same announce.
    ///
    /// One announce goes out on every interface, so a peer in reach of two is
    /// heard twice. Only the first copy used to count, and when that was
    /// Bluetooth a phone kept using it with Wi-Fi up. Needs a ranking, so
    /// without one this never applies, as in Python.
    ///
    /// Not saved: peer interfaces get new ids on the next run anyway.
    func adoptBetterCopy(of announceData: Data, for destination: Data, interfaceId: String,
                         hopCount: UInt8, nextHop: Data?) -> Bool {
        guard let old = paths[destination], !old.isExpired, old.announceData == announceData,
              hopCount <= old.hopCount, outranks(interfaceId, old.interfaceId) else { return false }
        let moved = PathEntry(
            destinationHash: destination, publicKeys: old.publicKeys, interfaceId: interfaceId,
            hopCount: hopCount, timestamp: old.timestamp, expires: old.expires,
            randomBlob: old.randomBlob, randomBlobs: old.randomBlobs, ratchet: old.ratchet, appData: old.appData,
            nextHop: nextHop, announceData: old.announceData)
        paths[destination] = moved
        restoredKeys.remove(destination)
        pathStates[destination] = TransportConstants.PATH_STATE_UNKNOWN
        pathUpdateContinuation?.yield(moved)
        return true
    }

    // MARK: - Record (Python 5-path decision tree)

    /// Record a path entry using Python-compatible acceptance logic.
    ///
    /// Implements the 5-path decision tree from Python Transport.py:1614-1686:
    ///
    /// 1. **Unknown destination, or its path has expired** → accept
    /// 2. **Equal/better hops + new blob + fresher timestamp** → accept
    /// 3. *(Worse hops + expired path + new blob: covered by 1)*
    /// 4. **Worse hops + not expired + fresher emission + new blob** → accept
    ///    (over a direct link that is up, only the contents: `keepingDirectRoute`)
    /// 5. **Same emission + unresponsive path** → accept
    ///
    /// On accept: merges blob lists (cap at MAX_RANDOM_BLOBS), resets path state.
    ///
    /// - Parameter entry: Path entry to record
    /// - Returns: true if path was recorded, false if rejected
    /// Optional interface preference, injected by the embedding app.
    ///
    /// Reticulum's own rule at equal hop count is "freshest announce wins",
    /// which on a multi-bearer node means the path oscillates to whichever
    /// interface announced last — a LoRa link can steal a destination from
    /// the LAN by luck of timing. When a ranking is installed, an announce
    /// arriving on a LOWER-ranked interface may not displace a live,
    /// responsive path held by a HIGHER-ranked one at the same hop count.
    /// Strictly better hops always win, and expired or unresponsive paths
    /// are always replaceable, so failover behaviour is unchanged.
    ///
    /// Lower return value = more preferred. Nil (the default) is exactly
    /// upstream behaviour.
    private var interfacePriority: (@Sendable (String) -> Int)?

    public func setInterfacePriority(_ rank: (@Sendable (String) -> Int)?) {
        interfacePriority = rank
    }

    /// The per-peer links that are up, kept current by the transport.
    nonisolated let directLinks = DirectLinks()

    /// A fresher announce that came through a relay, when this device has a
    /// link straight to the peer: what it says is new, but the direct route
    /// stays. Nil when there is no such link.
    ///
    /// Upstream takes the relay's route. That is right on a network where a
    /// peer announces everywhere at once, because then both copies carry the
    /// same blob. A peer joining several devices announces to each of them
    /// separately (#259), so the last one's relayed copy looked newer and sent
    /// files through a third device, with the direct link standing idle.
    private func keepingDirectRoute(_ existing: PathEntry, _ entry: PathEntry) -> PathEntry? {
        guard existing.hopCount == 1, directLinks.contains(existing.interfaceId),
              !restoredKeys.contains(existing.destinationHash),
              pathStates[existing.destinationHash] != TransportConstants.PATH_STATE_UNRESPONSIVE
        else { return nil }
        return PathEntry(
            destinationHash: entry.destinationHash,
            publicKeys: entry.publicKeys,
            interfaceId: existing.interfaceId,
            hopCount: existing.hopCount,
            timestamp: existing.timestamp,
            expires: existing.expires,
            randomBlob: entry.randomBlob,
            ratchet: entry.ratchet,
            appData: entry.appData,
            nextHop: existing.nextHop,
            announceData: entry.announceData
        )
    }

    /// A peer that joins announces to this device and to a relay a moment
    /// apart, and the emission time only counts seconds. If the relayed copy
    /// lands first, the direct one looks no newer, and would be refused until
    /// the next announce. Over a direct link that is up it may be a few seconds
    /// older. Not more, or an old recording could take the route.
    private func isLateDirect(_ entry: PathEntry, over existing: PathEntry, emitted: UInt64) -> Bool {
        entry.hopCount == 1 && existing.hopCount > 1
            && directLinks.contains(entry.interfaceId)
            && emitted + 5 >= existing.latestEmissionTimestamp
    }

    @discardableResult
    public func record(entry: PathEntry) -> Bool {
        let key = entry.destinationHash
        let keyHex = key.prefix(8).logHex
        let newBlob = entry.randomBlob
        let announceEmitted = PathEntry.emissionTimestamp(from: newBlob)

        // An expired entry counts as unknown, whatever this announce's age. A
        // hub answering a path request sends the announce it holds, often the
        // one behind the route that just failed; Python takes it because its
        // table has dropped the route by then. Here the entry stays, for the
        // keys `recall` reads, so it must not stand in the way.
        guard let existing = paths[key], !existing.isExpired else {
            // Path 1: Unknown destination → accept
            paths[key] = entry
            restoredKeys.remove(key)
            pathStates[key] = TransportConstants.PATH_STATE_UNKNOWN
            needsSaving(key)
            logger.info("Recorded NEW path to \(keyHex), hops=\(entry.hopCount), nextHop=\(entry.nextHop?.prefix(8).logHex.description ?? "nil")")
            pathUpdateContinuation?.yield(entry)
            return true
        }

        let existingBlobs = existing.randomBlobs
        let isNewBlob = !existingBlobs.contains(newBlob)
        let pathTimebase = existing.latestEmissionTimestamp

        if entry.hopCount <= existing.hopCount {
            // Path 2: Equal or better hops + new blob + fresher timestamp
            if isNewBlob && (announceEmitted > pathTimebase
                || isLateDirect(entry, over: existing, emitted: announceEmitted)) {
                // Priority hold: at EQUAL hops, a live responsive path on a
                // preferred interface is not displaced by a less-preferred
                // one. See `interfacePriority`.
                if entry.hopCount == existing.hopCount,
                   let rank = interfacePriority,
                   !restoredKeys.contains(key),
                   pathStates[key] != TransportConstants.PATH_STATE_UNRESPONSIVE,
                   rank(entry.interfaceId) > rank(existing.interfaceId) {
                    logger.info("Held \(keyHex): \(existing.interfaceId) outranks \(entry.interfaceId) at \(entry.hopCount) hops")
                    return false
                }
                markPathUnknownState(key)
                let merged = mergeBlobs(existing: existingBlobs, new: newBlob)
                var updated = entry
                updated.randomBlobs = merged
                updated.pathState = TransportConstants.PATH_STATE_UNKNOWN
                paths[key] = updated
                restoredKeys.remove(key)
                needsSaving(key)
                logger.info("Updated \(keyHex): equal/better hops (\(entry.hopCount) <= \(existing.hopCount)), fresh emit")
                pathUpdateContinuation?.yield(updated)
                return true
            }
            logger.debug("Ignored \(keyHex): equal/better hops but duplicate blob or stale emit")
            return false
        }

        // Worse hops (entry.hopCount > existing.hopCount)

        // Path 4: Not expired + fresher emission + new blob
        if announceEmitted > pathTimebase {
            if isNewBlob {
                let entry = keepingDirectRoute(existing, entry) ?? entry
                markPathUnknownState(key)
                let merged = mergeBlobs(existing: existingBlobs, new: newBlob)
                var updated = entry
                updated.randomBlobs = merged
                updated.pathState = TransportConstants.PATH_STATE_UNKNOWN
                paths[key] = updated
                restoredKeys.remove(key)
                needsSaving(key)
                logger.info("Updated \(keyHex): fresher emission with worse hops (\(entry.hopCount) > \(existing.hopCount))")
                pathUpdateContinuation?.yield(updated)
                return true
            }
            logger.debug("Ignored \(keyHex): fresher emission but duplicate blob")
            return false
        }

        // Path 5: Same emission + unresponsive path
        if announceEmitted == pathTimebase && isPathUnresponsive(key) {
            var updated = entry
            updated.randomBlobs = mergeBlobs(existing: existingBlobs, new: newBlob)
            updated.pathState = TransportConstants.PATH_STATE_UNKNOWN
            paths[key] = updated
            restoredKeys.remove(key)
            pathStates[key] = TransportConstants.PATH_STATE_UNKNOWN
            needsSaving(key)
            logger.info("Updated \(keyHex): same emission but path was unresponsive")
            pathUpdateContinuation?.yield(updated)
            return true
        }

        logger.debug("Ignored \(keyHex): worse hops, not expired, not fresher, not unresponsive")
        return false
    }

    /// Merge a new blob into existing blobs list, capped at MAX_RANDOM_BLOBS.
    private func mergeBlobs(existing: [Data], new: Data) -> [Data] {
        var merged = existing
        if !merged.contains(new) {
            merged.append(new)
        }
        // Keep only the most recent MAX_RANDOM_BLOBS
        if merged.count > TransportConstants.MAX_RANDOM_BLOBS {
            merged = Array(merged.suffix(TransportConstants.MAX_RANDOM_BLOBS))
        }
        return merged
    }

    // MARK: - Database Migration

    /// Migrate old random_blob BLOB column to random_blobs TEXT (JSON-encoded).
    private func migrateRandomBlobColumn() {
        guard let db = db else { return }

        // Check if old column exists by querying table info
        var hasOldColumn = false
        var hasNewColumn = false
        var infoStmt: OpaquePointer?
        if sqlite3_prepare_v2(db, "PRAGMA table_info(paths)", -1, &infoStmt, nil) == SQLITE_OK {
            while sqlite3_step(infoStmt) == SQLITE_ROW {
                if let namePtr = sqlite3_column_text(infoStmt, 1) {
                    let name = String(cString: namePtr)
                    if name == "random_blob" { hasOldColumn = true }
                    if name == "random_blobs" { hasNewColumn = true }
                }
            }
            sqlite3_finalize(infoStmt)
        }

        guard hasOldColumn && !hasNewColumn else { return }

        // Old schema detected: add new column, migrate data, then recreate table
        logger.info("Migrating random_blob to random_blobs")

        // Read old data
        struct OldRow {
            var destHash: Data; var pubKeys: Data; var interfaceId: String
            var hopCount: Int32; var timestamp: Double; var expires: Double
            var randomBlob: Data; var ratchet: Data?; var appData: Data?; var nextHop: Data?
        }
        var oldRows: [OldRow] = []
        var selectStmt: OpaquePointer?
        if sqlite3_prepare_v2(db, "SELECT destination_hash, public_keys, interface_id, hop_count, timestamp, expires, random_blob, ratchet, app_data, next_hop FROM paths", -1, &selectStmt, nil) == SQLITE_OK {
            while sqlite3_step(selectStmt) == SQLITE_ROW {
                guard let dhPtr = sqlite3_column_blob(selectStmt, 0) else { continue }
                let dh = Data(bytes: dhPtr, count: Int(sqlite3_column_bytes(selectStmt, 0)))
                guard let pkPtr = sqlite3_column_blob(selectStmt, 1) else { continue }
                let pk = Data(bytes: pkPtr, count: Int(sqlite3_column_bytes(selectStmt, 1)))
                guard let iiCStr = sqlite3_column_text(selectStmt, 2) else { continue }
                let ii = String(cString: iiCStr)
                let hc = sqlite3_column_int(selectStmt, 3)
                let ts = sqlite3_column_double(selectStmt, 4)
                let ex = sqlite3_column_double(selectStmt, 5)
                guard let rbPtr = sqlite3_column_blob(selectStmt, 6) else { continue }
                let rb = Data(bytes: rbPtr, count: Int(sqlite3_column_bytes(selectStmt, 6)))
                var ra: Data? = nil
                if let raPtr = sqlite3_column_blob(selectStmt, 7) {
                    ra = Data(bytes: raPtr, count: Int(sqlite3_column_bytes(selectStmt, 7)))
                }
                var ad: Data? = nil
                if let adPtr = sqlite3_column_blob(selectStmt, 8) {
                    ad = Data(bytes: adPtr, count: Int(sqlite3_column_bytes(selectStmt, 8)))
                }
                var nh: Data? = nil
                if let nhPtr = sqlite3_column_blob(selectStmt, 9) {
                    nh = Data(bytes: nhPtr, count: Int(sqlite3_column_bytes(selectStmt, 9)))
                }
                oldRows.append(OldRow(destHash: dh, pubKeys: pk, interfaceId: ii, hopCount: hc, timestamp: ts, expires: ex, randomBlob: rb, ratchet: ra, appData: ad, nextHop: nh))
            }
            sqlite3_finalize(selectStmt)
        }

        // Drop and recreate with new schema
        sqlite3_exec(db, "DROP TABLE paths", nil, nil, nil)
        let createSQL = """
            CREATE TABLE paths (
                destination_hash BLOB PRIMARY KEY,
                public_keys BLOB NOT NULL,
                interface_id TEXT NOT NULL,
                hop_count INTEGER NOT NULL,
                timestamp REAL NOT NULL,
                expires REAL NOT NULL,
                random_blobs TEXT NOT NULL,
                ratchet BLOB,
                app_data BLOB,
                next_hop BLOB
            )
            """
        sqlite3_exec(db, createSQL, nil, nil, nil)

        // Re-insert with wrapped blobs
        // announce_data comes before the rows do: `write` fills it in.
        migrateAnnounceDataColumn()
        var migrated: [Data: PathEntry] = [:]
        for row in oldRows {
            let entry = PathEntry(
                destinationHash: row.destHash,
                publicKeys: row.pubKeys,
                interfaceId: row.interfaceId,
                hopCount: UInt8(row.hopCount),
                timestamp: Date(timeIntervalSince1970: row.timestamp),
                expires: Date(timeIntervalSince1970: row.expires),
                randomBlob: row.randomBlob,
                ratchet: row.ratchet,
                appData: row.appData,
                nextHop: row.nextHop
            )
            migrated[row.destHash] = entry
        }
        _ = Self.write(migrated.keys, from: migrated, to: db)
        logger.info("Migration complete, \(oldRows.count) rows migrated")
    }

    /// Add announce_data column if it doesn't exist (migration for existing databases).
    private func migrateAnnounceDataColumn() {
        guard let db = db else { return }

        var hasColumn = false
        var infoStmt: OpaquePointer?
        if sqlite3_prepare_v2(db, "PRAGMA table_info(paths)", -1, &infoStmt, nil) == SQLITE_OK {
            while sqlite3_step(infoStmt) == SQLITE_ROW {
                if let namePtr = sqlite3_column_text(infoStmt, 1) {
                    if String(cString: namePtr) == "announce_data" { hasColumn = true }
                }
            }
            sqlite3_finalize(infoStmt)
        }

        guard !hasColumn else { return }
        logger.info("Migrating: adding announce_data column")
        sqlite3_exec(db, "ALTER TABLE paths ADD COLUMN announce_data BLOB", nil, nil, nil)
    }

    // MARK: - Database Persistence

    /// Encode random blobs array as JSON string for storage.
    private static func encodeRandomBlobs(_ blobs: [Data]) -> String {
        "[" + blobs.map { "\"\($0.hexString)\"" }.joined(separator: ",") + "]"
    }

    /// Decode random blobs array from the JSON text `encodeRandomBlobs` writes.
    ///
    /// Read byte by byte, not by `JSONSerialization`: that makes an object for
    /// each of up to 64 blobs, and Apple's keeps them all until the whole table
    /// is loaded. A phone on the public network has over 20,000 rows.
    static func decodeRandomBlobs(_ json: UnsafeBufferPointer<UInt8>) -> [Data] {
        var blobs: [Data] = []
        var bytes: [UInt8] = []
        var high: UInt8?
        var isInString = false
        for character in json {
            let digit: UInt8
            switch character {
            case UInt8(ascii: "\""):
                if isInString {
                    guard high == nil else { return [] }
                    if !bytes.isEmpty { blobs.append(Data(bytes)) }
                    bytes.removeAll(keepingCapacity: true)
                }
                isInString.toggle()
                continue
            case UInt8(ascii: "0")...UInt8(ascii: "9"): digit = character - UInt8(ascii: "0")
            case UInt8(ascii: "a")...UInt8(ascii: "f"): digit = character - UInt8(ascii: "a") + 10
            case UInt8(ascii: "A")...UInt8(ascii: "F"): digit = character - UInt8(ascii: "A") + 10
            default:
                // The brackets, commas and spaces around the strings.
                guard !isInString else { return [] }
                continue
            }
            guard isInString else { return [] }
            if let first = high {
                bytes.append(first << 4 | digit)
                high = nil
            } else {
                high = digit
            }
        }
        return isInString ? [] : blobs
    }

    /// Load all paths from database into memory cache.
    /// Read the persisted table into memory, once, and report how many
    /// entries it yielded.
    ///
    /// Python does the equivalent at startup (`Transport.py:403-455`, the
    /// `destination_table` file). It does so only for a transport-enabled
    /// instance, because a plain client leans on a long-running shared `rnsd`
    /// that keeps the table across *client* restarts. On iOS there is no such
    /// daemon: this process is the whole instance, and iOS ends it whenever the
    /// app is suspended long enough — so an in-memory table meant every route
    /// and every node vanished on each relaunch, which is what a build 24
    /// tester saw minutes after the screen slept.
    ///
    /// Safe to call repeatedly and at any time: the second call returns the
    /// first call's count without touching the file.
    @discardableResult
    public func loadPersisted() -> Int {
        if let persistedLoadCount { return persistedLoadCount }
        guard db != nil else {
            persistedLoadCount = 0
            return 0
        }
        migrate()
        // A path dropped before the load must not come back with it.
        flush()
        let count = loadFromDatabase()
        // The expired rows it came across.
        flush()
        persistedLoadCount = count
        return count
    }

    private func migrate() {
        guard db != nil, !schemaIsCurrent else { return }
        migrateRandomBlobColumn()
        migrateAnnounceDataColumn()
        schemaIsCurrent = true
    }

    /// Returns how many entries were adopted.
    @discardableResult
    private func loadFromDatabase() -> Int {
        guard let db = db else { return 0 }

        let selectSQL = "SELECT destination_hash, public_keys, interface_id, hop_count, timestamp, expires, random_blobs, ratchet, app_data, next_hop, announce_data FROM paths"
        var stmt: OpaquePointer?

        guard sqlite3_prepare_v2(db, selectSQL, -1, &stmt, nil) == SQLITE_OK else {
            logger.error("Failed to prepare select statement")
            return 0
        }
        defer { sqlite3_finalize(stmt) }

        var adopted = 0
        var expired: [Data] = []

        while sqlite3_step(stmt) == SQLITE_ROW {
            guard let destHashPtr = sqlite3_column_blob(stmt, 0) else { continue }
            let destHashLen = sqlite3_column_bytes(stmt, 0)
            let destinationHash = Data(bytes: destHashPtr, count: Int(destHashLen))

            guard let pubKeysPtr = sqlite3_column_blob(stmt, 1) else { continue }
            let pubKeysLen = sqlite3_column_bytes(stmt, 1)
            let publicKeys = Data(bytes: pubKeysPtr, count: Int(pubKeysLen))

            guard let interfaceIdCStr = sqlite3_column_text(stmt, 2) else { continue }
            let interfaceId = String(cString: interfaceIdCStr)

            let hopCount = UInt8(sqlite3_column_int(stmt, 3))
            let timestamp = Date(timeIntervalSince1970: sqlite3_column_double(stmt, 4))
            let expires = Date(timeIntervalSince1970: sqlite3_column_double(stmt, 5))

            // random_blobs is JSON text
            guard let blobsTextPtr = sqlite3_column_text(stmt, 6) else { continue }
            let randomBlobs = Self.decodeRandomBlobs(UnsafeBufferPointer(
                start: blobsTextPtr, count: Int(sqlite3_column_bytes(stmt, 6))
            ))

            var ratchet: Data? = nil
            if let ratchetPtr = sqlite3_column_blob(stmt, 7) {
                let ratchetLen = sqlite3_column_bytes(stmt, 7)
                ratchet = Data(bytes: ratchetPtr, count: Int(ratchetLen))
            }

            var appData: Data? = nil
            if let appDataPtr = sqlite3_column_blob(stmt, 8) {
                let appDataLen = sqlite3_column_bytes(stmt, 8)
                appData = Data(bytes: appDataPtr, count: Int(appDataLen))
            }

            var nextHop: Data? = nil
            if let nextHopPtr = sqlite3_column_blob(stmt, 9) {
                let nextHopLen = sqlite3_column_bytes(stmt, 9)
                nextHop = Data(bytes: nextHopPtr, count: Int(nextHopLen))
            }

            var announceData: Data? = nil
            if let announceDataPtr = sqlite3_column_blob(stmt, 10) {
                let announceDataLen = sqlite3_column_bytes(stmt, 10)
                announceData = Data(bytes: announceDataPtr, count: Int(announceDataLen))
            }

            let firstBlob = randomBlobs.first ?? Data()
            let entry = PathEntry(
                destinationHash: destinationHash,
                publicKeys: publicKeys,
                interfaceId: interfaceId,
                hopCount: hopCount,
                timestamp: timestamp,
                expires: expires,
                randomBlob: firstBlob,
                randomBlobs: randomBlobs,
                ratchet: ratchet,
                appData: appData,
                nextHop: nextHop,
                announceData: announceData
            )

            // Only load non-expired entries, and never over one already held.
            //
            // The load runs on a Task the initializer starts, so an announce
            // can be recorded before it gets here. That entry is the fresher
            // observation by definition — it was heard in this run — and
            // replacing it with last run's would reinstate a route the mesh
            // has just told us about a better alternative to.
            if entry.isExpired {
                expired.append(destinationHash)
            } else if paths[destinationHash] == nil {
                paths[destinationHash] = entry
                pathStates[destinationHash] = TransportConstants.PATH_STATE_UNKNOWN
                restoredKeys.insert(destinationHash)
                adopted += 1
            }
        }

        // `cleanup()` only sees entries held in memory, and these never were,
        // so without this their rows would stay in the file for good.
        for key in expired {
            needsSaving(key)
        }

        return adopted
    }

    /// Note that a destination's row is out of date, to be written with others.
    ///
    /// Every accepted announce, forwarded packet and failed link used to be a
    /// write of its own, so a busy hub meant several a second.
    private func needsSaving(_ destinationHash: Data) {
        guard db != nil else { return }
        unsaved.insert(destinationHash)
        if unsaved.count >= Self.maxUnsaved {
            flush()
        } else if saveTask == nil {
            saveTask = Task { [weak self] in
                try? await Task.sleep(for: .seconds(Self.saveDelay))
                guard !Task.isCancelled else { return }
                await self?.flush()
            }
        }
    }

    /// Write every change not yet saved, as one transaction.
    ///
    /// It happens by itself about two seconds after a change, and when the table
    /// is released. If the database is busy the changes wait for the next one.
    public func flush() {
        saveTask?.cancel()
        saveTask = nil
        guard let db, !unsaved.isEmpty else { return }
        migrate()
        if Self.write(unsaved, from: paths, to: db) { unsaved.removeAll() }
    }

    /// Make the rows of `keys` match `paths`: written if there is an entry,
    /// deleted if there isn't. Static, for `deinit`.
    private static func write(_ keys: some Sequence<Data>, from paths: [Data: PathEntry], to db: OpaquePointer) -> Bool {
        guard sqlite3_exec(db, "BEGIN IMMEDIATE", nil, nil, nil) == SQLITE_OK else {
            logger.error("Failed to begin saving paths: \(String(cString: sqlite3_errmsg(db)))")
            return false
        }

        let upsertSQL = """
            INSERT OR REPLACE INTO paths (destination_hash, public_keys, interface_id, hop_count, timestamp, expires, random_blobs, ratchet, app_data, next_hop, announce_data)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """
        var upsert: OpaquePointer?
        var delete: OpaquePointer?
        defer {
            sqlite3_finalize(upsert)
            sqlite3_finalize(delete)
        }
        guard sqlite3_prepare_v2(db, upsertSQL, -1, &upsert, nil) == SQLITE_OK,
              sqlite3_prepare_v2(db, "DELETE FROM paths WHERE destination_hash = ?", -1, &delete, nil) == SQLITE_OK else {
            logger.error("Failed to prepare to save paths: \(String(cString: sqlite3_errmsg(db)))")
            sqlite3_exec(db, "ROLLBACK", nil, nil, nil)
            return false
        }

        for key in keys {
            let stmt: OpaquePointer?
            if let entry = paths[key] {
                stmt = upsert
                _ = entry.destinationHash.withUnsafeBytes { ptr in
                    sqlite3_bind_blob(stmt, 1, ptr.baseAddress, Int32(entry.destinationHash.count), SQLITE_TRANSIENT)
                }
                _ = entry.publicKeys.withUnsafeBytes { ptr in
                    sqlite3_bind_blob(stmt, 2, ptr.baseAddress, Int32(entry.publicKeys.count), SQLITE_TRANSIENT)
                }
                sqlite3_bind_text(stmt, 3, entry.interfaceId, -1, SQLITE_TRANSIENT)
                sqlite3_bind_int(stmt, 4, Int32(entry.hopCount))
                sqlite3_bind_double(stmt, 5, entry.timestamp.timeIntervalSince1970)
                sqlite3_bind_double(stmt, 6, entry.expires.timeIntervalSince1970)

                // random_blobs as JSON text
                let blobsJson = Self.encodeRandomBlobs(entry.randomBlobs)
                sqlite3_bind_text(stmt, 7, blobsJson, -1, SQLITE_TRANSIENT)

                if let ratchet = entry.ratchet {
                    _ = ratchet.withUnsafeBytes { ptr in
                        sqlite3_bind_blob(stmt, 8, ptr.baseAddress, Int32(ratchet.count), SQLITE_TRANSIENT)
                    }
                } else {
                    sqlite3_bind_null(stmt, 8)
                }

                if let appData = entry.appData {
                    _ = appData.withUnsafeBytes { ptr in
                        sqlite3_bind_blob(stmt, 9, ptr.baseAddress, Int32(appData.count), SQLITE_TRANSIENT)
                    }
                } else {
                    sqlite3_bind_null(stmt, 9)
                }

                if let nextHop = entry.nextHop {
                    _ = nextHop.withUnsafeBytes { ptr in
                        sqlite3_bind_blob(stmt, 10, ptr.baseAddress, Int32(nextHop.count), SQLITE_TRANSIENT)
                    }
                } else {
                    sqlite3_bind_null(stmt, 10)
                }

                if let announceData = entry.announceData {
                    _ = announceData.withUnsafeBytes { ptr in
                        sqlite3_bind_blob(stmt, 11, ptr.baseAddress, Int32(announceData.count), SQLITE_TRANSIENT)
                    }
                } else {
                    sqlite3_bind_null(stmt, 11)
                }
            } else {
                stmt = delete
                _ = key.withUnsafeBytes { ptr in
                    sqlite3_bind_blob(stmt, 1, ptr.baseAddress, Int32(key.count), SQLITE_TRANSIENT)
                }
            }
            if sqlite3_step(stmt) != SQLITE_DONE {
                logger.error("Failed to save path: \(String(cString: sqlite3_errmsg(db)))")
            }
            sqlite3_reset(stmt)
        }

        guard sqlite3_exec(db, "COMMIT", nil, nil, nil) == SQLITE_OK else {
            logger.error("Failed to finish saving paths: \(String(cString: sqlite3_errmsg(db)))")
            sqlite3_exec(db, "ROLLBACK", nil, nil, nil)
            return false
        }
        return true
    }

    /// Record a path from announce parameters.
    ///
    /// Convenience method for recording directly from announce data.
    ///
    /// - Parameters:
    ///   - destinationHash: 16-byte destination hash
    ///   - publicKeys: 64-byte concatenated public keys
    ///   - randomBlob: 10-byte random blob from announce
    ///   - interfaceId: Interface identifier where path was learned
    ///   - hopCount: Number of hops to destination
    ///   - expiration: Time interval until expiration (defaults to 7 days)
    ///   - ratchet: Optional 32-byte ratchet public key for forward secrecy
    ///   - appData: Optional application data from announce
    ///   - nextHop: Optional 16-byte next hop transport node hash for routing
    ///   - announceData: Optional cached raw announce payload for path responses
    /// - Returns: true if path was recorded, false if ignored
    @discardableResult
    public func record(
        destinationHash: Data,
        publicKeys: Data,
        randomBlob: Data,
        interfaceId: String,
        hopCount: UInt8,
        expiration: TimeInterval = PathEntry.standardExpiration,
        ratchet: Data? = nil,
        appData: Data? = nil,
        nextHop: Data? = nil,
        announceData: Data? = nil
    ) -> Bool {
        let entry = PathEntry(
            destinationHash: destinationHash,
            publicKeys: publicKeys,
            interfaceId: interfaceId,
            hopCount: hopCount,
            expiration: expiration,
            randomBlob: randomBlob,
            ratchet: ratchet,
            appData: appData,
            nextHop: nextHop,
            announceData: announceData
        )
        return record(entry: entry)
    }

    // MARK: - Lookup

    /// Look up a path for a destination.
    ///
    /// Returns the path entry if found and not expired.
    /// Returns nil if not found or expired.
    ///
    /// - Parameter destinationHash: 16-byte destination hash
    /// - Returns: Path entry if found and valid, nil otherwise
    public func lookup(destinationHash: Data) -> PathEntry? {
        guard let entry = paths[destinationHash] else {
            return nil
        }

        // Don't return expired entries
        if entry.isExpired {
            return nil
        }

        return entry
    }

    /// The entry for a destination whether or not its path has expired.
    ///
    /// Python keeps the public key of every destination it has heard in
    /// `Identity.known_destinations`, for as long as it is remembered, apart
    /// from whether `Transport` still has a path to it; `Identity.recall` reads
    /// that. This port has one table, and an expired entry keeps its keys until
    /// it is cleaned, so this is the nearest thing to recall. It says nothing
    /// about whether the destination can be reached: use `lookup` for that.
    public func recall(destinationHash: Data) -> PathEntry? {
        paths[destinationHash]
    }

    /// Look up a path, throwing on not found or expired.
    ///
    /// - Parameter destinationHash: 16-byte destination hash
    /// - Returns: Path entry
    /// - Throws: `PathTableError.pathNotFound` or `PathTableError.pathExpired`
    public func lookupOrThrow(destinationHash: Data) throws -> PathEntry {
        guard let entry = paths[destinationHash] else {
            throw PathTableError.pathNotFound
        }

        if entry.isExpired {
            throw PathTableError.pathExpired
        }

        return entry
    }

    // MARK: - Touch

    /// Update the timestamp of an existing path entry (e.g., after transport forwarding).
    /// Also extends the expiration time (M7).
    /// Python reference: Transport.py line 1504
    ///
    /// - Parameter destinationHash: 16-byte destination hash
    public func touch(destinationHash: Data) {
        guard let entry = paths[destinationHash] else { return }
        // M7: Refresh both timestamp and expiration
        let newExpires = Date().addingTimeInterval(PathEntry.standardExpiration)
        let touched = PathEntry(
            destinationHash: entry.destinationHash,
            publicKeys: entry.publicKeys,
            interfaceId: entry.interfaceId,
            hopCount: entry.hopCount,
            timestamp: Date(),
            expires: newExpires,
            randomBlob: entry.randomBlob,
            randomBlobs: entry.randomBlobs,
            pathState: entry.pathState,
            ratchet: entry.ratchet,
            appData: entry.appData,
            nextHop: entry.nextHop,
            announceData: entry.announceData
        )
        paths[destinationHash] = touched
        needsSaving(destinationHash)
    }

    /// Expire a path only if it still runs over `interfaceId` and comes from no
    /// later announce than `emitted`. A newer one, learned while the old one was
    /// being dialled, was never tried.
    func expirePath(destinationHash: Data, ifInterface interfaceId: String, emitted: UInt64) {
        guard let entry = paths[destinationHash], entry.latestEmissionTimestamp <= emitted else { return }
        _ = expirePath(destinationHash: destinationHash, ifInterface: interfaceId)
    }

    /// M6: Force-expire a path to trigger rediscovery.
    /// Called when a link to a non-transport destination is closed.
    /// Python reference: Transport.py:699
    ///
    /// - Parameter destinationHash: 16-byte destination hash
    public func expirePath(destinationHash: Data) {
        guard let entry = paths[destinationHash] else { return }
        let expired = PathEntry(
            destinationHash: entry.destinationHash,
            publicKeys: entry.publicKeys,
            interfaceId: entry.interfaceId,
            hopCount: entry.hopCount,
            timestamp: entry.timestamp,
            expires: Date(timeIntervalSince1970: 0),
            randomBlob: entry.randomBlob,
            randomBlobs: entry.randomBlobs,
            pathState: entry.pathState,
            ratchet: entry.ratchet,
            appData: entry.appData,
            nextHop: entry.nextHop,
            announceData: entry.announceData
        )
        paths[destinationHash] = expired
        needsSaving(destinationHash)
    }

    /// Expire a path only if it still runs over `interfaceId`, so a better one
    /// learned meanwhile is left alone. Returns whether it was expired.
    func expirePath(destinationHash: Data, ifInterface interfaceId: String) -> Bool {
        guard let entry = paths[destinationHash], entry.interfaceId == interfaceId, !entry.isExpired else { return false }
        expirePath(destinationHash: destinationHash)
        return true
    }

    // MARK: - Removal

    /// Remove a path from the table.
    ///
    /// - Parameter destinationHash: 16-byte destination hash
    public func remove(destinationHash: Data) {
        paths.removeValue(forKey: destinationHash)
        restoredKeys.remove(destinationHash)
        needsSaving(destinationHash)
    }

    /// Atomically remove a path only if it currently references the given
    /// interface id. Use when invalidating a stale entry whose interface is
    /// missing: if a fresh announce for the same destination has replaced the
    /// entry with a different interface id, this call becomes a no-op so the
    /// freshly-learned path is preserved.
    ///
    /// - Parameters:
    ///   - destinationHash: 16-byte destination hash
    ///   - interfaceId: the interface id the stale entry was expected to reference
    /// - Returns: true if the entry was removed, false if it was preserved or absent
    @discardableResult
    public func remove(destinationHash: Data, ifInterface interfaceId: String) -> Bool {
        guard let current = paths[destinationHash], current.interfaceId == interfaceId else {
            return false
        }
        paths.removeValue(forKey: destinationHash)
        restoredKeys.remove(destinationHash)
        needsSaving(destinationHash)
        return true
    }

    /// Remove all paths from the table and database.
    public func removeAll() {
        paths.removeAll()
        restoredKeys.removeAll()
        clearDatabase()
    }

    /// Clear all paths from the database.
    private func clearDatabase() {
        guard let db = db else { return }
        unsaved.removeAll()
        sqlite3_exec(db, "DELETE FROM paths", nil, nil, nil)
    }

    // MARK: - Cleanup

    /// Remove expired entries and paths for dead interfaces from memory and database.
    ///
    /// - Parameter activeInterfaceIds: Optional set of currently-active interface IDs.
    ///   If provided, paths referencing interfaces not in this set are also removed (H4).
    /// - Parameter keysLifetime: How long after it was heard an expired entry is
    ///   kept for the public keys `recall` reads. Python keeps those in a table
    ///   of their own, so its paths can go at once. An expired entry is not a
    ///   route: `lookup` skips it and `record` treats it as unknown.
    /// - Returns: Number of entries removed
    @discardableResult
    public func cleanup(activeInterfaceIds: Set<String>? = nil, keepingKeysFor keysLifetime: TimeInterval = 0) -> Int {
        let beforeCount = paths.count

        // Remove expired entries
        let keysSince = Date().addingTimeInterval(-keysLifetime)
        let expiredKeys = paths.filter { $0.value.isExpired && $0.value.timestamp <= keysSince }.map { $0.key }
        for key in expiredKeys {
            paths.removeValue(forKey: key)
            pathStates.removeValue(forKey: key)
            restoredKeys.remove(key)
            needsSaving(key)
        }

        // H4: Remove paths for dead interfaces
        if let activeIds = activeInterfaceIds {
            let deadKeys = paths.filter {
                !$0.value.interfaceId.isEmpty && !activeIds.contains($0.value.interfaceId)
            }.map { $0.key }
            for key in deadKeys {
                paths.removeValue(forKey: key)
                pathStates.removeValue(forKey: key)
                restoredKeys.remove(key)
                needsSaving(key)
            }
        }

        return beforeCount - paths.count
    }

    // MARK: - Properties

    /// Number of valid (non-expired) paths in the table.
    public var count: Int {
        paths.values.filter { !$0.isExpired }.count
    }

    /// Total number of entries including expired ones.
    ///
    /// Expired entries are lazily removed by cleanup() or filtered by lookup().
    public var totalCount: Int {
        paths.count
    }

    /// All destination hashes with valid paths.
    public var destinations: [Data] {
        paths.filter { !$0.value.isExpired }.map { $0.key }
    }

    /// Check if a path exists for a destination (and is not expired).
    ///
    /// - Parameter destinationHash: 16-byte destination hash
    /// - Returns: true if valid path exists
    public func hasPath(for destinationHash: Data) -> Bool {
        guard let entry = paths[destinationHash] else {
            return false
        }
        return !entry.isExpired
    }
}

// MARK: - Debug Support

extension PathTable {
    /// Get all entries for debugging (includes expired).
    ///
    /// Not for production use.
    public func allEntries() -> [PathEntry] {
        Array(paths.values)
    }
}
