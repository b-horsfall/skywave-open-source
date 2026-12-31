// Copyright (c) 2026 Torlando Tech LLC.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  LXMRouter+Sync.swift
//  LXMFSwift
//
//  3-step sync protocol for retrieving messages from a propagation node.
//  Step 1 (LIST): Get list of transient IDs from node
//  Step 2 (WANT/HAVE): Request messages we don't have, tell node what we have
//  Step 3 (ACK): Tell node to delete messages we received
//
//  Reference: LXMF/LXMRouter.py propagation sync logic
//

import Foundation
import ReticulumSwift
import os.log

private let syncLogger = Logger(subsystem: "com.columba.core", category: "Sync")

extension LXMRouter {

    // MARK: - Sync from Propagation Node

    /// Sync messages from the configured propagation node.
    ///
    /// Implements the 3-step sync protocol:
    /// 1. **LIST**: Request list of transient IDs available on node
    /// 2. **WANT/HAVE**: Send lists of wanted and already-have IDs, receive message data
    /// 3. **ACK**: Acknowledge received messages so node can delete them
    ///
    /// Propagated messages are encrypted at the LXMF layer (Python LXMRouter.py lines 434-438).
    /// Format: `dest_hash(16) + encrypt(source_hash + signature + packed_payload)`.
    /// The server strips the stamp before sending (line 1492).
    /// We decrypt each message using our identity before passing to `lxmfDelivery()`.
    ///
    /// - Throws: LXMFError if propagation node not set, link fails, or sync fails
    public func syncFromPropagationNode() async throws {
        try await sync(from: outboundPropagationNode)
    }

    /// Collect mail from a node other than the one this router sends through,
    /// without reporting it as this router's own sync.
    ///
    /// The delegate hears nothing about it, so the caller decides how it is
    /// shown. Messages still arrive through the usual delivery callback. The
    /// outbound node, and its stamp cost, are left alone. Not to be run at the
    /// same time as another sync on this router: both use `syncState`.
    ///
    /// - Returns: how many new messages arrived.
    public func collectMail(from node: Data) async throws -> Int {
        syncIsQuiet = true
        quietSyncNewMessages = 0
        defer { syncIsQuiet = false }
        try await sync(from: node)
        return quietSyncNewMessages
    }

    /// Be told what every look in a mailbox came to, whoever asked for it.
    public func setOnMailboxCheck(_ report: (@Sendable (MailboxCheck) -> Void)?) {
        onMailboxCheck = report
    }

    private func sync(from node: Data?) async throws {
        mailboxCheck = MailboxCheck(mailbox: node ?? Data())
        do {
            try await performSync(from: node)
        } catch {
            mailboxCheck.failure = syncState.errorDescription ?? "\(error)"
            onMailboxCheck?(mailboxCheck)
            throw error
        }
        onMailboxCheck?(mailboxCheck)
    }

    private func performSync(from node: Data?) async throws {
        guard let propagationNode = node else {
            syncLogger.error("[SYNC] No outboundPropagationNode set")
            syncState.state = .noPath
            syncState.errorDescription = "No propagation node configured"
            throw LXMFError.propagationNodeNotSet
        }

        guard let transport = self.transport else {
            syncLogger.error("[SYNC] Transport not available")
            syncState.state = .linkFailed
            syncState.errorDescription = "Transport not available"
            throw LXMFError.transportNotAvailable
        }

        // Update state machine
        syncState = PropagationTransferState()
        syncState.state = .linkEstablishing
        notifySyncStateUpdate()

        let nodeHex = propagationNode.prefix(8).map { String(format: "%02x", $0) }.joined()
        syncLogger.info("[SYNC] Establishing link to \(nodeHex)")

        lastSyncNotSaved = 0

        // Establish link to propagation node
        let link: Link
        do {
            link = try await getOrEstablishPropagationLink(to: propagationNode, transport: transport)
            syncState.state = .linkEstablished
            notifySyncStateUpdate()
        } catch {
            syncLogger.error("[SYNC] Link failed to \(nodeHex): \(error)")
            syncState.state = .linkFailed
            syncState.errorDescription = error.localizedDescription
            notifySyncStateUpdate()
            throw error
        }

        // Identify ourselves
        do {
            try await link.identify(identity: identity)
        } catch {
            syncLogger.warning("[SYNC] Link identify failed (non-fatal): \(error)")
        }

        // Step 1: LIST - get transient IDs from node
        syncState.state = .requestSent
        notifySyncStateUpdate()

        let listReceipt: RequestReceipt
        do {
            listReceipt = try await link.request(
                path: PropagationConstants.SYNC_PATH,
                data: .array([.null, .null]),
                timeout: PropagationConstants.SYNC_TIMEOUT
            )
        } catch {
            syncLogger.error("[SYNC] LIST request failed: \(error)")
            syncState.state = .transferFailed
            syncState.errorDescription = "List request failed: \(error.localizedDescription)"
            notifySyncStateUpdate()
            throw LXMFError.syncFailed("List request failed: \(error.localizedDescription)")
        }

        // Wait for LIST response
        let listResponse = try await waitForRequestResponse(listReceipt)

        // A refusal is not an empty mailbox.
        //
        // The node answers a request it will not serve with a bare code rather
        // than a list — ERROR_NO_ACCESS when the address is not on its allowed
        // list, ERROR_NO_IDENTITY when it could not identify us. Python branches
        // on those before reading the response as a list (LXMRouter.py:1563).
        // This port went straight to `parseTransientIdList`, which returns `[]`
        // for anything that is not an array of binaries — so being locked out of
        // a node and having no mail at that node were the same value, and both
        // reported "sync complete, 0 new messages".
        if let reason = refusalReason(in: listResponse) {
            syncLogger.error("[SYNC] Node refused the LIST request: \(reason)")
            syncState.state = .transferFailed
            syncState.errorDescription = reason
            notifySyncStateUpdate()
            throw LXMFError.syncFailed(reason)
        }

        let transientIds = parseTransientIdList(listResponse)
        mailboxCheck.listed = transientIds.count
        syncLogger.info("[SYNC] LIST: \(transientIds.count) messages on node")

        if transientIds.isEmpty {
            syncState.state = .complete
            syncState.lastSync = Date()
            notifySyncStateUpdate()
            notifySyncCompletion(newMessageCount: 0)
            return
        }

        syncState.totalMessages = transientIds.count
        syncState.state = .receiving
        notifySyncStateUpdate()

        // Filter out messages we already have
        let (wantIds, haveIds) = syncLists(offered: transientIds)
        mailboxCheck.wanted = wantIds.count

        if wantIds.isEmpty {
            // We have all messages already, just ACK
            if emptiesMailbox { try await sendSyncAck(link: link, ackIds: transientIds) }
            syncState.state = .complete
            syncState.lastSync = Date()
            notifySyncStateUpdate()
            notifySyncCompletion(newMessageCount: 0)
            return
        }

        // Step 2: WANT/HAVE - request messages we need
        syncLogger.info("[SYNC] WANT: \(wantIds.count) new, \(haveIds.count) have")
        let wantMsgpackArray: MessagePackValue = .array([
            .array(wantIds.map { .binary($0) }),
            // The node deletes these too. See `emptiesMailbox`.
            .array(emptiesMailbox ? haveIds.map { .binary($0) } : []),
            .uint(UInt64(deliveryPerTransferLimitKB))
        ])

        let wantReceipt: RequestReceipt
        do {
            wantReceipt = try await link.request(
                path: PropagationConstants.SYNC_PATH,
                data: wantMsgpackArray,
                timeout: PropagationConstants.SYNC_TIMEOUT
            )
        } catch {
            syncState.state = .transferFailed
            syncState.errorDescription = "Want request failed: \(error.localizedDescription)"
            notifySyncStateUpdate()
            throw LXMFError.syncFailed("Want request failed: \(error.localizedDescription)")
        }

        // Wait for WANT response (array of message data)
        let wantResponse = try await waitForRequestResponse(wantReceipt)
        let receivedMessages = parseMessageDataArray(wantResponse)
        mailboxCheck.received = receivedMessages.count
        syncLogger.info("[SYNC] Received \(receivedMessages.count) messages (\(wantResponse.count) bytes)")

        // Process received messages through receiveDelivery
        var newMessageCount = 0

        // The IDs of messages we actually received, which is the only thing
        // safe to acknowledge. Python calls this `haves` and builds it the same
        // way — `full_hash` over each element of the response, inside the loop
        // (LXMRouter.py:1622-1637).
        var haveIdsToAck: [Data] = []

        for (i, messageData) in receivedMessages.enumerated() {
            let outcome = await ingestPropagatedMessage(messageData, index: i)
            mailboxCheck.count(accepted: outcome?.accepted, saved: outcome?.saved)
            guard let outcome else { continue }
            // Not acknowledged, so the node keeps it for the next sync.
            guard outcome.saved else {
                lastSyncNotSaved += 1
                continue
            }
            if outcome.accepted {
                newMessageCount += 1
            }
            haveIdsToAck.append(outcome.transientID)

            syncState.receivedMessages += 1
            notifySyncStateUpdate()
        }

        // Acknowledge only what arrived. THE NODE DELETES WHAT IT IS SENT HERE.
        //
        // This used to ACK the whole LIST from step 1, on the reasoning that
        // the node's own IDs were safer than recomputed ones. That reasoning
        // was wrong on both halves, and the consequence was permanent mail
        // loss:
        //
        //  · The node treats the ACK list as a purge list — `propagation_
        //    entries.pop(transient_id)` then `os.unlink(filepath)`
        //    (LXMRouter.py:1508-1512). There is no second confirmation.
        //  · The node does not necessarily send everything it listed. The WANT
        //    carries a transfer limit (`DEFAULT_PER_TRANSFER_LIMIT`, read as
        //    `float(data[2])*1000` = 1 MB at LXMRouter.py:1528) and it silently
        //    skips every message that would exceed it (:1547).
        //
        // So a mailbox holding more than about a megabyte lost everything past
        // the first megabyte on its first sync, along with anything whose
        // decryption failed and hit the `continue` above. Python ACKs only
        // `haves` for exactly this reason.
        let ackIds = haveIdsToAck

        // Step 3: ACK - tell node to delete received messages
        syncLogger.info("[SYNC] ACK \(ackIds.count) messages (\(newMessageCount) new)")
        if emptiesMailbox { try await sendSyncAck(link: link, ackIds: ackIds) }

        // Complete
        syncState.leftOnNode = PropagationTransferState.left(offered: transientIds.count, held: haveIds.count, received: haveIdsToAck.count)
        mailboxCheck.left = syncState.leftOnNode
        syncState.state = .complete
        syncState.lastSync = Date()
        notifySyncStateUpdate()
        notifySyncCompletion(newMessageCount: newMessageCount)
        syncLogger.info("[SYNC] Complete: \(newMessageCount) new messages, \(self.syncState.leftOnNode) left on the node, \(self.lastSyncNotSaved) of them not saved")
    }

    // MARK: - Sync Helpers

    /// Wait for a request response with timeout.
    private func waitForRequestResponse(_ receipt: RequestReceipt) async throws -> Data {
        let deadline = Date().addingTimeInterval(PropagationConstants.SYNC_TIMEOUT)

        while Date() < deadline {
            let status = await receipt.status
            switch status {
            case .responseReceived:
                if let data = await receipt.responseData {
                    return data
                }
                throw LXMFError.syncFailed("Response received but no data")
            case .failed(let reason):
                throw LXMFError.syncFailed("Request failed: \(reason)")
            case .timeout:
                throw LXMFError.syncFailed("Request timed out")
            default:
                try? await Task.sleep(for: .milliseconds(100))
            }
        }

        throw LXMFError.syncFailed("Overall sync timeout exceeded")
    }

    /// Parse the LIST response into transient IDs.
    ///
    /// The response is a msgpack array of binary transient IDs (32 bytes each).
    private func parseTransientIdList(_ data: Data) -> [Data] {
        guard let value = try? unpackLXMF(data),
              case .array(let elements) = value else {
            return []
        }

        return elements.compactMap { element in
            if case .binary(let id) = element {
                return id
            }
            return nil
        }
    }

    /// Parse the WANT response into message data blobs.
    private func parseMessageDataArray(_ data: Data) -> [Data] {
        guard let value = try? unpackLXMF(data),
              case .array(let elements) = value else {
            return []
        }

        return elements.compactMap { element in
            if case .binary(let msgData) = element {
                return msgData
            }
            return nil
        }
    }

    /// Take one message as served by a propagation node: decrypt it, hand it
    /// to delivery, and remember its transient ID.
    ///
    /// Extracted from the sync loop so it can be tested. It could not be
    /// before — the loop is inside `performPropagationSync`, which needs a live
    /// `Link` to a node — and the consequence was that the one line this
    /// function exists for went missing without any test being able to notice.
    /// A test that reaches past the call site and pokes the cache directly
    /// passes whether or not the call site is there, which is not a test.
    ///
    /// Returns nil when the bytes could not be used at all — too short, or
    /// undecryptable — matching the loop's previous `continue`.
    ///
    /// `saved` is false only for a good message this device could not write
    /// down. The mailbox must not be told it arrived.
    func ingestPropagatedMessage(
        _ messageData: Data,
        index: Int = 0,
        method: LXDeliveryMethod = .propagated
    ) async -> (accepted: Bool, saved: Bool, transientID: Data, source: Data)? {
        // Propagated messages are encrypted at the LXMF layer:
        // Format: dest_hash(16) + encrypt(source_hash + signature + packed_payload)
        // The stamp was already stripped by the server before sending.
        // Reference: Python LXMRouter.py lines 2322-2328
        guard messageData.count > LXMFConstants.DESTINATION_LENGTH else {
            return nil
        }

        let destHash = Data(messageData.prefix(LXMFConstants.DESTINATION_LENGTH))
        let encryptedPayload = Data(messageData.dropFirst(LXMFConstants.DESTINATION_LENGTH))

        let decryptedPayload: Data
        do {
            // Use ratchet fallback chain if available
            if let ratchetMgr = ratchetManager {
                let ratchetKeys = await ratchetMgr.allRatchetPrivateKeys()
                if !ratchetKeys.isEmpty {
                    decryptedPayload = try identity.decrypt(
                        encryptedPayload,
                        identityHash: identity.hash,
                        ratchets: ratchetKeys
                    )
                } else {
                    decryptedPayload = try identity.decrypt(encryptedPayload, identityHash: identity.hash)
                }
            } else {
                decryptedPayload = try identity.decrypt(encryptedPayload, identityHash: identity.hash)
            }
        } catch {
            syncLogger.error("[SYNC] Message[\(index)] decryption failed: \(error)")
            return nil
        }

        // Reconstruct plaintext LXMF message: dest_hash + source_hash + signature + payload
        let decryptedMessage = destHash + decryptedPayload

        // Messages pulled from a propagation node are PROPAGATED by definition;
        // the same bytes read off an `lxm://` link arrived on PAPER.
        let delivery = await receiveDelivery(decryptedMessage, method: method)

        // Received and saved, or refused for good, so it is safe for the node to drop
        // this one. Computed from the bytes as received, which is what the node
        // has: it derives `transient_id` from the message *before* appending
        // the stamp (LXMRouter.py:2494 then :2513) and serves
        // `lxmf_data[:-STAMP_SIZE]` (:1549), so the two agree.
        let transientId = computeTransientId(messageData)

        // And remember it, which is the write this port never had.
        //
        // Python's `lxmf_propagation` records the transient ID in
        // `locally_delivered_transient_ids` for exactly this reason
        // (LXMRouter.py:1583), and `has_message(transient_id)` — which step 1
        // runs over the node's LIST — reads that dictionary. Without this write
        // the filter was asking a table of *message hashes* whether it held a
        // *transient* ID, which it never could, so `wantedTransientIDs`
        // returned the whole list and every sync downloaded the entire mailbox
        // again. It was invisible while the blanket ACK made the node delete
        // everything after one pass.
        //
        // Recorded whether or not delivery accepted it: a message that was
        // rejected as a duplicate is still one this device has been offered and
        // does not want offered forever. One that could not be saved is the
        // exception: it is wanted again.
        if delivery != .notSaved { rememberDelivered(transientId) }

        // The sender's address leads the decrypted part: source_hash,
        // signature, payload.
        return (delivery == .accepted, delivery != .notSaved, transientId, Data(decryptedPayload.prefix(LXMFConstants.DESTINATION_LENGTH)))
    }

    /// The node's refusal in this response, if it is one.
    ///
    /// A refusal arrives as a bare integer where a list was expected. Anything
    /// that decodes as an array — including an empty one, which is a genuinely
    /// empty mailbox — is not a refusal.
    func refusalReason(in response: Data) -> String? {
        guard let value = try? unpackLXMF(response) else { return nil }
        switch value {
        case .uint(let code):
            return PropagationConstants.refusalReason(forCode: code)
        case .int(let code) where code >= 0:
            return PropagationConstants.refusalReason(forCode: UInt64(code))
        default:
            return nil
        }
    }

    /// Which of the node's offered transient IDs this device still wants.
    ///
    /// Python: `message_list_response` calls `has_message(transient_id)` per
    /// entry (LXMRouter.py:1580), which is a membership test on
    /// `locally_delivered_transient_ids` — the same dictionary
    /// `lxmf_propagation` writes each pulled message's transient ID into.
    ///
    /// `internal` rather than `private` so the test suite can ask the question
    /// this method exists to answer. It returned everything for the whole of
    /// build 9 and nothing could see it.
    func wantedTransientIDs(from ids: [Data]) -> [Data] {
        ids.filter { deliveredTransientIDs[$0] == nil }
    }

    /// The two lists a sync sends back: what to fetch and what is already held.
    ///
    /// The cap applies to `wants` only. **What it leaves out goes in neither
    /// list**, exactly as Python builds them (LXMRouter.py:1588-1594): the
    /// node deletes everything named in `haves`, so putting an unfetched
    /// message there to "skip" it would destroy it. Left out, it stays on the
    /// node for the next sync.
    func syncLists(offered: [Data]) -> (wants: [Data], haves: [Data]) {
        let wanted = wantedTransientIDs(from: offered)
        let haves = offered.filter { !wanted.contains($0) }
        let wants = syncMaxMessages.map { Array(wanted.prefix($0)) } ?? wanted
        return (wants, haves)
    }

    /// Compute the transient ID for a packed message.
    ///
    /// Transient ID = SHA256 full hash (32 bytes) of the packed message data.
    /// This matches Python `RNS.Identity.full_hash(lxmf_data)`.
    private func computeTransientId(_ messageData: Data) -> Data {
        return Hashing.fullHash(messageData)
    }

    /// Send ACK to propagation node (Step 3).
    ///
    /// Tells the node to delete messages we've received.
    private func sendSyncAck(link: Link, ackIds: [Data]) async throws {
        let ackMsgpackValue: MessagePackValue = .array([
            .null,
            .array(ackIds.map { .binary($0) })
        ])

        _ = try await link.request(
            path: PropagationConstants.SYNC_PATH,
            data: ackMsgpackValue,
            timeout: PropagationConstants.SYNC_TIMEOUT
        )
    }

    // MARK: - Delegate Notifications

    /// Notify delegate of sync state change.
    private func notifySyncStateUpdate() {
        guard !syncIsQuiet else { return }
        let state = syncState
        if let wrapper = delegateWrapper, let delegate = wrapper.delegate {
            Task { @MainActor in
                delegate.router(self, didUpdateSyncState: state)
            }
        }
    }

    /// Notify delegate of sync completion.
    private func notifySyncCompletion(newMessageCount: Int) {
        guard !syncIsQuiet else {
            quietSyncNewMessages = newMessageCount
            return
        }
        if let wrapper = delegateWrapper, let delegate = wrapper.delegate {
            Task { @MainActor in
                delegate.router(self, didCompleteSyncWithNewMessages: newMessageCount)
            }
        }
    }
}
