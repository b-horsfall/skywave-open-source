//
//  MailboxCheck.swift
//  LXMFSwift
//
//  Hail patch: what one look in a mailbox came to, for the app's log.
//

import Foundation

/// What one look in a mailbox came to, counted at each step.
///
/// "0 new" used to be all anyone could read, and it was the same for an empty
/// mailbox, one whose messages are all here already, one that listed messages
/// and never sent them, and one whose messages could not be decrypted.
public struct MailboxCheck: Sendable, Equatable {
    public internal(set) var mailbox: Data
    /// Messages the mailbox said it holds for this address.
    public internal(set) var listed = 0
    /// Of those, the ones not here yet, which were asked for.
    public internal(set) var wanted = 0
    /// Messages it sent.
    public internal(set) var received = 0
    /// Sent, new, and now in the database.
    public internal(set) var saved = 0
    /// Sent, and could not be decrypted, or was too short to be a message.
    public internal(set) var unreadable = 0
    /// Sent, and already here or refused: a bad signature, a missing stamp.
    public internal(set) var refused = 0
    /// Sent, good, and could not be written to the database.
    public internal(set) var notSaved = 0
    /// Still in the mailbox afterward: over the limits, unreadable or not saved.
    public internal(set) var left = 0
    /// Why it did not finish, if it did not.
    public internal(set) var failure: String?

    init(mailbox: Data = Data()) { self.mailbox = mailbox }

    /// Count one message by what became of it. Nil when it could not be read.
    mutating func count(accepted: Bool?, saved: Bool?) {
        guard let accepted, let saved else { return unreadable += 1 }
        if !saved { notSaved += 1 } else if accepted { self.saved += 1 } else { refused += 1 }
    }

    /// One line, counts only: nothing about who wrote or what.
    public var summary: String {
        var parts = ["listed \(listed)", "wanted \(wanted)", "received \(received)", "saved \(saved)"]
        if unreadable > 0 { parts.append("unreadable \(unreadable)") }
        if refused > 0 { parts.append("refused or already here \(refused)") }
        if notSaved > 0 { parts.append("could not be saved \(notSaved)") }
        if left > 0 { parts.append("left there \(left)") }
        return (failure.map { "failed (\($0)) after " } ?? "") + parts.joined(separator: ", ")
    }
}
