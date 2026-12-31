// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  LXMRouter+Paper.swift
//  LXMFSwift
//
//  Paper messages: an LXMF message encrypted to its recipient and written out
//  as an `lxm://` link, small enough for one QR code, so it can travel on
//  paper or by any channel at all and be read only by the person it is for.
//
//  Python: LXMessage.pack() for PAPER (LXMessage.py:451-463), `as_uri`
//  (:705-723), and LXMRouter.ingest_lxm_uri (LXMRouter.py:2611-2631).
//

import Foundation
import ReticulumSwift

/// What became of an `lxm://` link handed to `ingestPaperURI`.
public enum PaperIngestResult: Sendable, Equatable {
    /// Decrypted and delivered like any other message. `from` is the sender's
    /// delivery address, which is the conversation it landed in.
    case delivered(from: Data)
    /// This device has already taken this exact message in.
    case duplicate
    /// Well-formed, but addressed to someone else.
    case notForThisDevice
    /// Addressed here and could not be decrypted, or failed verification.
    case unreadable
    /// Readable, and could not be saved. Reading it again may work.
    case notSaved
    /// Not an `lxm://` link, or not one that decodes.
    case invalid
}

extension LXMRouter {

    /// `LXMessage.URI_SCHEMA` (LXMessage.py:103).
    public static let PAPER_URI_SCHEMA = "lxm"

    /// The most a QR code holds at error correction L, version 40, in bytes
    /// (`QR_MAX_STORAGE`, LXMessage.py:105).
    public static let PAPER_QR_MAX_STORAGE = 2953

    /// The largest encrypted message that fits one QR code once it is base64
    /// and prefixed with `lxm://` — 2210 bytes (`PAPER_MDU`, LXMessage.py:106).
    public static let PAPER_MDU = ((PAPER_QR_MAX_STORAGE - (PAPER_URI_SCHEMA.count + "://".count)) * 6) / 8

    /// Encrypt a packed message to its recipient and return it as an `lxm://`
    /// link.
    ///
    /// The recipient's keys have to be known, which means this device has
    /// heard them announce; otherwise this throws `LXMFError.noPath`. Nothing
    /// is sent anywhere.
    ///
    /// The message is kept in the database as sent, so the conversation shows
    /// what was written on the paper. Python marks it `PAPER` and leaves
    /// keeping it to the application (LXMessage.py:592-594).
    ///
    /// - Throws: `LXMFError.messageTooLarge` when the encrypted message is over
    ///   `PAPER_MDU`, as Python raises (LXMessage.py:463).
    public func paperURI(for message: inout LXMessage) async throws -> String {
        if message.packed == nil { _ = try message.pack() }
        guard let packed = message.packed else { throw LXMFError.notPacked }
        guard packed.count > LXMFConstants.DESTINATION_LENGTH else {
            throw LXMFError.invalidMessageFormat("Packed message too short for a paper message")
        }
        let paperPacked = try await encryptedToRecipient(packed)
        guard paperPacked.count <= Self.PAPER_MDU else {
            throw LXMFError.messageTooLarge(size: paperPacked.count, limit: Self.PAPER_MDU)
        }
        message.method = .paper
        message.state = .sent
        message.progress = 1.0
        try await database.saveMessage(message)
        return Self.paperURI(encoding: paperPacked)
    }

    /// URL-safe base64 without padding, behind `lxm://` (LXMessage.py:711-714).
    static func paperURI(encoding paperPacked: Data) -> String {
        let encoded = paperPacked.base64EncodedString()
            .replacingOccurrences(of: "+", with: "-")
            .replacingOccurrences(of: "/", with: "_")
            .replacingOccurrences(of: "=", with: "")
        return PAPER_URI_SCHEMA + "://" + encoded
    }

    /// The bytes inside an `lxm://` link, or nil if it is not one.
    ///
    /// Python strips the scheme and every `/`, then decodes URL-safe base64
    /// with the padding put back (LXMRouter.py:2613-2618). The scheme is
    /// matched without regard to case, as there.
    static func paperBytes(fromURI uri: String) -> Data? {
        let trimmed = uri.trimmingCharacters(in: .whitespacesAndNewlines)
        let prefix = PAPER_URI_SCHEMA + "://"
        guard trimmed.lowercased().hasPrefix(prefix) else { return nil }
        var body = String(trimmed.dropFirst(prefix.count))
            .replacingOccurrences(of: "/", with: "")
            .replacingOccurrences(of: "-", with: "+")
            .replacingOccurrences(of: "_", with: "/")
        while body.count % 4 != 0 { body.append("=") }
        guard let data = Data(base64Encoded: body), !data.isEmpty else { return nil }
        return data
    }

    /// Take in an `lxm://` link.
    ///
    /// A message for one of this router's delivery destinations is decrypted
    /// and delivered exactly as one pulled from a propagation node is, marked
    /// as having arrived on paper. One for anybody else is left alone: this
    /// router is not a propagation node and has nowhere to keep it.
    public func ingestPaperURI(_ uri: String) async -> PaperIngestResult {
        guard let lxmfData = Self.paperBytes(fromURI: uri),
              lxmfData.count > LXMFConstants.DESTINATION_LENGTH else { return .invalid }

        if deliveredTransientIDs[Hashing.fullHash(lxmfData)] != nil { return .duplicate }

        let destination = Data(lxmfData.prefix(LXMFConstants.DESTINATION_LENGTH))
        guard deliveryDestinations[destination] != nil else { return .notForThisDevice }

        guard let outcome = await ingestPropagatedMessage(lxmfData, method: .paper) else { return .unreadable }
        guard outcome.saved else { return .notSaved }
        // Delivery also refuses a message it already holds by hash.
        return outcome.accepted ? .delivered(from: outcome.source) : .duplicate
    }
}
