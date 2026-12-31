// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

/// What happened to one of our own announces on each interface.
///
/// `ReticulumTransport.send(packet:)` succeeds even when an announce was
/// skipped on every interface, so "it didn't throw" says nothing about who
/// could have heard it.
public struct AnnounceSendReport: Equatable, Sendable {

    public enum Outcome: Equatable, Sendable {
        /// Handed to the interface without an error. Not proof of reception.
        case sent
        /// Held back by the interface's announce bandwidth cap. Goes out
        /// later, unless a newer one replaces it or the interface goes down.
        case queued
        /// Skipped because the interface wasn't connected.
        case notConnected
        /// Skipped because the interface's mode doesn't carry this announce.
        case filtered
        /// Left out because the caller asked for it.
        case excluded
        case failed(String)
    }

    /// Keyed by interface ID. A parent whose children transmit for it is left
    /// out: the children have their own entries.
    public internal(set) var outcomes: [String: Outcome] = [:]

    public init(outcomes: [String: Outcome] = [:]) {
        self.outcomes = outcomes
    }

    /// One line for a log, in a stable order.
    public var summary: String {
        func ids(_ outcome: Outcome) -> [String] {
            outcomes.filter { $0.value == outcome }.keys.sorted()
        }
        var parts: [String] = []
        let sent = ids(.sent)
        parts.append(sent.isEmpty ? "sent on no links" : "sent on \(sent.joined(separator: ", "))")
        for (outcome, label) in [(Outcome.queued, "queued"),
                                 (.notConnected, "not connected"),
                                 (.filtered, "filtered"),
                                 (.excluded, "left out")] {
            let matching = ids(outcome)
            if !matching.isEmpty { parts.append("\(label): \(matching.joined(separator: ", "))") }
        }
        let failed = outcomes.keys.sorted().compactMap { id -> String? in
            guard case .failed(let error)? = outcomes[id] else { return nil }
            return "\(id) (\(error))"
        }
        if !failed.isEmpty { parts.append("failed: \(failed.joined(separator: ", "))") }
        return parts.joined(separator: "; ")
    }
}
