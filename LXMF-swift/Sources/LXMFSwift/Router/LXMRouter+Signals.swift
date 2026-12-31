// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Horsfall Labs LLC

import Foundation
import ReticulumSwift

/// Signals: messages one app sends another that are never correspondence, such
/// as a read receipt or a typing mark.
///
/// Skywave patch. On the wire a signal is an ordinary signed, encrypted LXMF
/// message with no title and no content, named by `FIELD_CUSTOM_TYPE`. What is
/// different is how the router treats it:
///
///  * Outbound, it goes once, as a single packet, now or not at all. It is
///    never queued, retried, stored or left in a mailbox.
///  * Inbound, it is handed to the delegate and goes no further: no row, no
///    unread count, no preview, and no `didReceiveMessage`.
///
/// Which names are signals is the app's to say, with `setSignalPrefixes`.
/// Until it does nothing here applies, and every message is a message.
extension LXMRouter {

    /// Take messages whose custom type starts with one of `prefixes` as
    /// signals. A prefix, so that a later version of a signal this build
    /// cannot read is still kept out of the inbox.
    public func setSignalPrefixes(_ prefixes: [String]) {
        signalPrefixes = prefixes
    }

    /// Whether an unpacked message is a signal. Only one with nothing in it to
    /// read: words are never swallowed, whatever the message calls itself.
    func isSignal(_ message: LXMessage) -> Bool {
        guard !signalPrefixes.isEmpty, message.title.isEmpty, message.content.isEmpty,
              let type = message.fields?[LXMFConstants.FIELD_CUSTOM_TYPE] as? String else { return false }
        return signalPrefixes.contains { type.hasPrefix($0) }
    }

    /// Hand a signal to the delegate, once, if its signature proves who sent
    /// it. An unverified one is dropped: there is no transcript in which to
    /// show it as unverified.
    ///
    /// Never `.notSaved`: nothing is written, so there is nothing to send again.
    func receiveSignal(_ message: LXMessage) -> InboundOutcome {
        guard message.signatureValidated else { return .rejected }
        guard !recentSignals.contains(message.hash) else { return .duplicate }
        recentSignals.append(message.hash)
        if recentSignals.count > Self.maxRecentSignals { recentSignals.removeFirst() }
        if let delegate = delegateWrapper?.delegate {
            Task { @MainActor in delegate.router(self, didReceiveSignal: message) }
        }
        return .accepted
    }

    /// Hashes kept to drop a repeated signal. In memory only: repeats arrive
    /// seconds apart, over a second route, not after a relaunch.
    static let maxRecentSignals = 128

    /// Send a signal as one packet. Throws if it would not fit in one, or if
    /// the recipient's keys are unknown.
    ///
    /// `onProof` runs when the recipient's router proves it has the packet. It
    /// may never run, and nothing here tries again.
    public func sendSignal(_ message: LXMessage,
                           onProof: (@Sendable () async -> Void)? = nil) async throws {
        var message = message
        message.method = .opportunistic
        let packed = try message.pack()
        let payload = packed.count - (2 * LXMFConstants.DESTINATION_LENGTH + LXMFConstants.SIGNATURE_LENGTH)
        guard payload <= LXMFConstants.ENCRYPTED_PACKET_MAX_CONTENT else {
            throw LXMFError.invalidMessageFormat("Signal of \(payload) bytes does not fit in one packet")
        }
        let (packet, expectedProof) = try await opportunisticPacket(for: message)
        try await sendAwaitingProof(packet, expectedProof, onProof: onProof)
    }
}
