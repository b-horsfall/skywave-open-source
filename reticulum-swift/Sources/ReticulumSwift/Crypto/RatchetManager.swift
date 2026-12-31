// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  RatchetManager.swift
//  ReticulumSwift
//
//  Manages ratchet keypair lifecycle for forward secrecy.
//  Ratchets are ephemeral X25519 keypairs rotated periodically.
//  When a destination enables ratchets, its announces include the
//  current ratchet public key. Senders encrypt to the ratchet key
//  instead of the base identity key for forward secrecy.
//
//  Matches Python RNS Identity.py / Destination.py ratchet behavior.
//

import Foundation
import CryptoKit
import OSLog

private let ratchetLogger = Logger(subsystem: "net.reticulum", category: "Ratchets")

/// Errors during ratchet operations
public enum RatchetError: Error, Sendable, Equatable {
    case persistenceFailed(String)
    case signatureInvalid
    case loadFailed(String)
    case noRatchetsAvailable
}

/// Actor managing ratchet keypair lifecycle per destination.
///
/// Generates, rotates, and persists ephemeral X25519 keypairs
/// for forward secrecy. Rotation happens before each announce
/// if the interval has elapsed.
///
/// Python reference:
/// - `Destination.enable_ratchets(path)` — load or create ratchet file
/// - `Destination.rotate_ratchets()` — generate new if interval elapsed
/// - Persistence: `msgpack({"signature": sign(packed), "ratchets": msgpack([prv1, prv2, ...])})`
public actor RatchetManager {

    // MARK: - Constants

    /// Maximum number of ratchet keys to retain
    public static let RATCHET_COUNT = 512

    /// Minimum interval between ratchet rotations (30 minutes)
    public static let RATCHET_INTERVAL: TimeInterval = 30 * 60

    /// Ratchet expiry time (30 days)
    public static let RATCHET_EXPIRY: TimeInterval = 60 * 60 * 24 * 30

    // MARK: - State

    /// Array of 32-byte X25519 private keys, newest first
    private var ratchets: [Data] = []

    /// Timestamp of most recent ratchet generation
    private var latestRatchetTime: TimeInterval = 0

    /// The file is there but couldn't be read, as on a phone that hasn't been
    /// unlocked since it restarted. Every use tries again, and nothing is
    /// written until it has been read.
    private var waitingForFile = false

    /// File path for persistent storage
    private let storagePath: String

    /// Identity used for signing persistence file
    private let identity: Identity

    // MARK: - Initialization

    /// Create a ratchet manager.
    ///
    /// - Parameters:
    ///   - storagePath: File path for persistent ratchet storage
    ///   - identity: Identity for signing the persistence file
    public init(storagePath: String, identity: Identity) {
        self.storagePath = storagePath
        self.identity = identity
    }

    // MARK: - Public API

    /// Load existing ratchets from disk, or generate initial ratchet.
    ///
    /// Call this once after creating the manager. A new set is made only when
    /// there is no file, or when the file's contents are damaged and it has
    /// been moved aside. A file that can't be read is left alone: this returns
    /// with no ratchets, and later calls try the file again.
    public func loadOrCreate() throws {
        let data: Data?
        do {
            data = try readFile()
        } catch {
            waitForFile("could not be read: \(error)")
            return
        }

        if let data {
            do {
                ratchets = try decode(data)
                latestRatchetTime = Date().timeIntervalSince1970
            } catch {
                let aside = "\(storagePath).unreadable-\(Int(Date().timeIntervalSince1970))"
                do {
                    try FileManager.default.moveItem(atPath: storagePath, toPath: aside)
                } catch {
                    waitForFile("is damaged and could not be moved aside: \(error)")
                    return
                }
                ratchetLogger.error("Ratchet file is damaged, moved aside: \(error)")
                ratchets = []
            }
        }
        waitingForFile = false

        if ratchets.isEmpty {
            ratchets = [RatchetManager.generateRatchet()]
            do {
                try persist()
            } catch {
                ratchets = []
                throw error
            }
            latestRatchetTime = Date().timeIntervalSince1970
        }
    }

    private func waitForFile(_ reason: String) {
        if !waitingForFile { ratchetLogger.error("Ratchet file \(reason)") }
        waitingForFile = true
    }

    private func retryIfWaiting() {
        if waitingForFile { try? loadOrCreate() }
    }

    /// Rotate ratchets if the interval has elapsed.
    ///
    /// Generates a new ratchet keypair, inserts at index 0, trims to
    /// RATCHET_COUNT, and persists to disk. If it can't be persisted the old
    /// ratchet stays current: peers would encrypt to the new one, and those
    /// messages could not be opened after a relaunch.
    ///
    /// - Returns: true if a new ratchet was generated
    @discardableResult
    public func rotateIfNeeded() -> Bool {
        retryIfWaiting()
        guard !waitingForFile else { return false }

        let now = Date().timeIntervalSince1970
        guard now > latestRatchetTime + RatchetManager.RATCHET_INTERVAL else {
            return false
        }

        let previous = ratchets
        let newKey = RatchetManager.generateRatchet()
        ratchets.insert(newKey, at: 0)

        // Trim to max count
        if ratchets.count > RatchetManager.RATCHET_COUNT {
            ratchets = Array(ratchets.prefix(RatchetManager.RATCHET_COUNT))
        }

        do {
            try persist()
        } catch {
            ratchetLogger.error("Ratchet not rotated: \(error)")
            ratchets = previous
            return false
        }

        latestRatchetTime = now
        return true
    }

    /// Take in ratchet keys made elsewhere for the same destination. Hail
    /// patch, for linked devices: every device that holds an identity has to
    /// hold its ratchets too, or it cannot read mail sent to a key another
    /// one announced. See `specs/linked-devices.md`.
    ///
    /// - Parameters:
    ///   - keys: 32-byte X25519 private keys, newest first.
    ///   - asCurrent: whether the first of them becomes the one announced.
    ///     False files keys not held yet behind the current one.
    /// - Returns: whether anything changed.
    @discardableResult
    public func adopt(_ keys: [Data], asCurrent: Bool) throws -> Bool {
        let valid = keys.filter { $0.count == 32 }
        let before = ratchets
        if asCurrent {
            ratchets = valid + ratchets.filter { !valid.contains($0) }
        } else {
            let missing = valid.filter { !ratchets.contains($0) }
            ratchets.insert(contentsOf: missing, at: min(1, ratchets.count))
        }
        ratchets = Array(ratchets.prefix(RatchetManager.RATCHET_COUNT))
        guard ratchets != before else { return false }
        latestRatchetTime = Date().timeIntervalSince1970
        try persist()
        return true
    }

    /// Get the public key bytes of the current (newest) ratchet.
    ///
    /// - Returns: 32-byte X25519 public key, or nil if no ratchets
    public func currentRatchetPublicBytes() -> Data? {
        retryIfWaiting()
        guard let newestPrivate = ratchets.first else { return nil }
        return try? RatchetManager.publicBytes(from: newestPrivate)
    }

    /// Get all ratchet private keys for decrypt fallback.
    ///
    /// Returns the full list of retained private keys. The decrypt
    /// path tries each one in order (newest first) until one succeeds.
    ///
    /// - Returns: Array of 32-byte X25519 private keys
    public func allRatchetPrivateKeys() -> [Data] {
        retryIfWaiting()
        return ratchets
    }

    /// Compute a ratchet ID (truncated hash of current public key).
    ///
    /// Used for quick ratchet identification without exposing the full key.
    ///
    /// - Returns: First 10 bytes of SHA-256(currentRatchetPublicBytes), or nil
    public func ratchetId() -> Data? {
        guard let pubBytes = currentRatchetPublicBytes() else { return nil }
        let hash = SHA256.hash(data: pubBytes)
        return Data(hash.prefix(10))
    }

    /// Number of retained ratchets (for testing).
    public func count() -> Int {
        return ratchets.count
    }

    /// Force set the latest ratchet time (for testing rotation interval).
    public func _setLatestRatchetTime(_ time: TimeInterval) {
        self.latestRatchetTime = time
    }

    // MARK: - Key Generation

    /// Generate a new X25519 private key for ratcheting.
    ///
    /// - Returns: 32-byte raw private key representation
    public static func generateRatchet() -> Data {
        let privateKey = Curve25519.KeyAgreement.PrivateKey()
        return privateKey.rawRepresentation
    }

    /// Derive public key bytes from a private key.
    ///
    /// - Parameter privateKey: 32-byte X25519 private key
    /// - Returns: 32-byte X25519 public key
    public static func publicBytes(from privateKey: Data) throws -> Data {
        let key = try Curve25519.KeyAgreement.PrivateKey(rawRepresentation: privateKey)
        return key.publicKey.rawRepresentation
    }

    // MARK: - Persistence

    /// Persist ratchets to disk in signed msgpack format.
    ///
    /// Format matches Python:
    /// ```
    /// msgpack({"signature": sign(ratchetsPacked), "ratchets": msgpack([prv1, prv2, ...])})
    /// ```
    private func persist() throws {
        // Pack ratchets as msgpack array of binary values
        let ratchetValues = ratchets.map { MessagePackValue.binary($0) }
        let ratchetsPacked = packMsgPack(.array(ratchetValues))

        // Sign the packed ratchets
        let signature: Data
        do {
            signature = try identity.sign(ratchetsPacked)
        } catch {
            throw RatchetError.persistenceFailed("Signing failed: \(error)")
        }

        // Pack outer container
        let container: MessagePackValue = .map([
            .string("signature"): .binary(signature),
            .string("ratchets"): .binary(ratchetsPacked)
        ])
        let packed = packMsgPack(container)

        // Write atomically
        do {
            try packed.write(to: URL(fileURLWithPath: storagePath), options: .atomic)
        } catch {
            throw RatchetError.persistenceFailed("Write failed: \(error)")
        }
    }

    /// The file's bytes, or nil when there is no file. Throws when there is one
    /// and it can't be read.
    private func readFile() throws -> Data? {
        do {
            return try Data(contentsOf: URL(fileURLWithPath: storagePath))
        } catch let error as CocoaError where error.code == .fileReadNoSuchFile || error.code == .fileNoSuchFile {
            return nil
        }
    }

    /// Unpack ratchets, verifying the signature.
    ///
    /// - Returns: Array of 32-byte private keys
    private func decode(_ fileData: Data) throws -> [Data] {
        // Unpack outer container
        guard let container = try? unpackMsgPack(fileData),
              case .map(let dict) = container,
              case .binary(let signature)? = dict[.string("signature")],
              case .binary(let ratchetsPacked)? = dict[.string("ratchets")] else {
            throw RatchetError.loadFailed("Invalid format")
        }

        // Verify signature
        let isValid = identity.verify(signature: signature, for: ratchetsPacked)
        guard isValid else {
            throw RatchetError.signatureInvalid
        }

        // Unpack ratchets array
        guard let ratchetsValue = try? unpackMsgPack(ratchetsPacked),
              case .array(let ratchetArray) = ratchetsValue else {
            throw RatchetError.loadFailed("Invalid ratchets format")
        }

        return ratchetArray.compactMap { value -> Data? in
            guard case .binary(let keyData) = value, keyData.count == 32 else { return nil }
            return keyData
        }
    }
}
