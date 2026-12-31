// Copyright (c) 2026 Torlando Tech LLC.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  LXMRouter+Propagation.swift
//  LXMFSwift
//
//  Outbound propagated delivery: send messages via a propagation node.
//  Establishes a link to lxmf.propagation, identifies, then sends the packed message.
//
//  Reference: LXMF/LXMRouter.py lines 2630-2700 (propagated delivery)
//

import Foundation
import ReticulumSwift
import os.log

private let propLogger = Logger(subsystem: "com.columba.core", category: "Propagation")

extension LXMRouter {

    // MARK: - Propagated Delivery

    /// `dest_hash + encrypt(source_hash + signature + payload)`, encrypted to
    /// the *recipient's* identity — the form a propagation node stores opaquely
    /// (LXMessage.py:431-441) and the form a paper message is printed in
    /// (LXMessage.py:451-456). Shared so the two cannot drift.
    func encryptedToRecipient(_ packed: Data) async throws -> Data {
        let destHash = packed.prefix(16)
        let messageBody = packed.dropFirst(16)  // source_hash + signature + payload
        let destHashHex = destHash.map { String(format: "%02x", $0) }.joined()

        // Resolve recipient identity. Order matters:
        //
        //  1. If the destination matches one of OUR registered local
        //     LXMF delivery destinations, use that destination's identity
        //     directly. This mirrors python `RNS.Identity.recall(hash)`,
        //     which returns the local identity for own destinations
        //     without consulting Transport's path table. Concretely: a
        //     phone sending to one of its own LXMF destinations (the
        //     test-harness self-loop pattern, also legitimate scenarios
        //     like sending to a secondary identity) wouldn't have a
        //     PathTable entry for itself — announces leave the device,
        //     they don't loop back into the local table — so the
        //     pathTable.lookup below would fail with .noPath even though
        //     we obviously DO know our own keys.
        //
        //  2. Otherwise look up the path table for received-announce
        //     entries. This is the normal cross-device case.
        //
        // The kotlin port (LXMF-kt LXMRouter.kt:1181-1183) avoids this
        // problem by passing the recipient `Destination` object directly
        // on the LXMessage at creation, with keys already attached.
        // LXMF-swift's API takes a bare destinationHash, so the lookup
        // happens here — and needs both branches.
        let destIdentity: Identity
        let destIdentityHash: Data
        if let localDest = deliveryDestinations[Data(destHash)]?.0,
           let localIdentity = localDest.identity {
            destIdentity = localIdentity
            destIdentityHash = localIdentity.hash
            propLogger.info("[PROP_SEND] Resolving \(destHashHex) via local delivery destination")
        } else {
            // The recipient's keys, not a path to them. A message for the
            // mailbox goes to the node, so whether this device can reach the
            // recipient right now says nothing about whether it can encrypt to
            // them — Python reads `Identity.recall(hash)`, which outlives the
            // path. Asking `lookup` here, which hides an expired path, refused
            // the mailbox exactly when it is the only way through: a peer whose
            // path had lapsed, or who was last heard through a message rather
            // than an announce.
            guard let known = await recipientIdentity(for: Data(destHash)) else {
                propLogger.error("[PROP_SEND] Keys for recipient \(destHashHex) not known; LXMessage cannot be encrypted to recipient")
                throw LXMFError.noPath
            }
            destIdentity = known
            destIdentityHash = destIdentity.hash
        }

        // Encrypt message body to RECIPIENT identity (NOT the propagation node)
        // This allows only the recipient to decrypt, while the propagation node stores opaquely
        let encryptedData = try destIdentity.encryptTo(Data(messageBody), identityHash: destIdentityHash)

        // Build lxm_data = dest_hash + encrypted(source + sig + payload)
        var lxmData = Data(destHash)
        lxmData.append(encryptedData)
        return lxmData
    }


    /// A packed message as a mailbox takes it: encrypted to its recipient, with
    /// the stamp the mailbox asks for on the end.
    private func stampedForMailbox(_ packed: Data, stampCost: Double, nonExpanded: Bool) async throws -> Data {
        let lxmData = try await encryptedToRecipient(packed)

        // Generate proper propagation stamp using LXStamper.
        // Python LXStamper.validate_pn_stamp() extracts stamp as last 32 bytes,
        // computes transient_id = SHA256(lxm_data), builds workblock with 1000 rounds,
        // then validates SHA256(workblock + stamp) has enough leading zero bits.
        let transientId = Hashing.fullHash(lxmData)  // SHA256 of lxm_data (without stamp)
        let stampBytes: Data
        if stampCost > 0 {
            // The node's announce sets this, so it gets the same ceiling as a
            // recipient's cost.
            guard stampCost <= Double(stampCostCeiling) else {
                throw LXMFError.stampCostTooHigh(cost: stampCost, mailbox: true)
            }
            let (stamp, rounds) = await generateStamp(
                messageID: transientId,
                cost: stampCost,
                expandRounds: nonExpanded ? LXStamper.EXPAND_ROUNDS_NONE : LXStamper.EXPAND_ROUNDS_PN
            )
            guard let stamp else {
                if Task.isCancelled || isShutdown { throw CancellationError() }
                // Same refusal as the delivery path. A propagation node's cost
                // arrives in its announce and is not bounded at parse, so an
                // absurd one reaches the stamper and is refused there; sending
                // zeroes would burn the whole retry budget against a node that
                // rejects every attempt.
                propLogger.error("[PROP_SEND_STAMP] refused at cost \(stampCost) — not sending an unstamped message")
                throw LXMFError.stampGenerationFailed(cost: stampCost)
            }
            stampBytes = stamp
            propLogger.info("[PROP_SEND_STAMP] cost=\(stampCost) rounds=\(rounds) lxmData_len=\(lxmData.count) tid=\(transientId.prefix(8).map { String(format: "%02x", $0) }.joined()) stamp=\(stampBytes.prefix(8).map { String(format: "%02x", $0) }.joined())")
        } else {
            // Cost 0: any stamp passes, but still needs proper format (32 bytes)
            stampBytes = Data((0..<LXStamper.STAMP_SIZE).map { _ in UInt8.random(in: 0...255) })
            propLogger.warning("[PROP_SEND_STAMP] cost=0 — sending RANDOM stamp; lxmd will likely reject if it requires non-zero cost")
        }

        return lxmData + stampBytes
    }

    /// Send message via propagation node (store-and-forward).
    ///
    /// Matches Python LXMF propagation format (LXMessage.py lines 431-449, 498-512):
    /// 1. Encrypt packed[16:] (source + signature + payload) to the DESTINATION identity
    /// 2. lxmf_data = dest_hash(16) + encrypted_data
    /// 3. propagation_packed = msgpack([timestamp, [lxmf_data]])
    /// 4. Send propagation_packed as link packet to propagation node
    ///
    /// The propagation node stores the message; the recipient retrieves it via sync.
    /// The message body is encrypted to the recipient, not the propagation node.
    ///
    /// - Parameter message: Message to send (must be packed)
    /// - Throws: LXMFError if propagation node not set, link fails, or send fails
    public func sendPropagated(_ message: inout LXMessage) async throws {
        guard let propagationNode = outboundPropagationNode else {
            throw LXMFError.propagationNodeNotSet
        }

        guard let transport = self.transport else {
            throw LXMFError.transportNotAvailable
        }

        guard let packed = message.packed else {
            throw LXMFError.notPacked
        }

        guard packed.count > 16 else {
            throw LXMFError.invalidMessageFormat("Packed message too short for propagation")
        }

        let nodeHex = propagationNode.prefix(8).map { String(format: "%02x", $0) }.joined()

        // --- Build propagation payload matching Python LXMF format ---
        //
        // packed = [dest_hash(16) | source_hash(16) | signature(64) | msgpack(payload)]
        //
        // Python LXMessage.pack() for PROPAGATED (LXMessage.py:431-441):
        //   pn_encrypted_data = destination.encrypt(packed[DEST_LEN:])
        //   lxmf_data = packed[:DEST_LEN] + pn_encrypted_data
        //   propagation_packed = msgpack([timestamp, [lxmf_data]])

        // Encrypted and stamped once per message. Encryption is different each
        // time, so doing it again for a retry paid for a new stamp, up to eight
        // times over, and left the mailbox holding a second copy whenever it
        // was only its answer that was lost.
        let cost = propagationStampCost, nonExpanded = propagationAcceptsNonExpanded
        let lxmfData: Data
        if let kept = mailboxCopies.first(where: {
            $0.hash == message.hash && $0.cost == cost && $0.nonExpanded == nonExpanded
        }) {
            lxmfData = kept.data
        } else {
            lxmfData = try await stampedForMailbox(packed, stampCost: cost, nonExpanded: nonExpanded)
            // The few most recent, and only what is small enough to hold on to.
            mailboxCopies.removeAll { $0.hash == message.hash }
            if lxmfData.count <= 1_000_000 {
                mailboxCopies.append((message.hash, cost, nonExpanded, lxmfData))
                if mailboxCopies.count > 16 { mailboxCopies.removeFirst() }
            }
        }

        // Build propagation_packed = msgpack([timestamp, [lxmf_data + stamp]])
        let timestamp = message.timestamp != 0 ? message.timestamp : Date().timeIntervalSince1970
        let propagationPayload = packLXMF(.array([
            .double(timestamp),
            .array([.binary(lxmfData)])
        ]))

        // Get or establish link to propagation node
        let link = try await getOrEstablishPropagationLink(to: propagationNode, transport: transport)
        if isCancelled(message.hash) { throw LXMFError.invalidStateTransition(from: .outbound, to: .cancelled) }
        await transport.logRoute(of: "mailbox send", to: propagationNode, link: link)

        // Do NOT identify on the delivery link.
        //
        // Python `LXMRouter.process_outbound` PROPAGATED branch (LXMRouter.py
        // 2682-2720) deliberately omits `link.identify()`. Only the sync /
        // retrieval path (LXMRouter.py:494) identifies. Identifying on the
        // delivery link forces lxmd's `propagation_resource_concluded`
        // (LXMRouter.py:2191) into the peer-discovery branch — calling
        // `recall_app_data(remote_hash)` while the resource is concluding —
        // which probes global state during the proof emission path and
        // stalls the proof. The kotlin port hit and documented the same
        // trap (LXMF-kt LXMRouter.kt:2181-2206). Symptom: state stuck at
        // .sending, no proof callback, no delegate notify.
        message.state = .sending
        notifyUpdate(message)

        // Register this message as in-flight BEFORE any further await
        // so that `handlePropagationSignalingPacket` can correlate an
        // arriving ERROR_INVALID_STAMP signal back to this send.
        // (See port-deviations.md "pendingPropagationSends side-channel"
        // for why this is necessary and how it mirrors python's
        // `link.for_lxmessage` back-pointer.)
        let inFlightHash = message.hash
        let uploadLink = await link.linkId
        uploadLinks = uploadLinks.filter { pendingPropagationSends.contains($0.key) }
        uploadLinks[inFlightHash] = uploadLink
        acceptedUploads.removeAll { $0.hash == inFlightHash }
        refusedInFlight.remove(inFlightHash)
        pendingPropagationSends.append(inFlightHash)
        let refusedBefore = refusedStamps.contains(inFlightHash)

        // Send based on size (Python: LINK_PACKET_MAX_CONTENT = RNS.Link.MDU = 431)
        if propagationPayload.count <= LXMFConstants.LINK_PACKET_MDU {
            // Small enough for link DATA packet
            guard let signingKey = await link.peerSigningKey else {
                pendingPropagationSends.removeAll { $0 == inFlightHash }
                throw LXMFError.linkFailed("no key to check the mailbox's proof with")
            }
            let encrypted = try await link.encrypt(propagationPayload)
            let linkId = await link.linkId

            let header = PacketHeader(
                headerType: .header1,
                hasContext: false,
                hasIFAC: false,
                transportType: .broadcast,
                destinationType: .link,
                packetType: .data,
                hopCount: 0
            )

            let packet = Packet(
                header: header,
                destination: linkId,
                transportAddress: nil,
                context: 0x00,
                data: encrypted
            )

            // Compute packet hash BEFORE sending (for proof matching)
            let packetHash = packet.getFullHash()

            do {
                try await transport.sendLinkData(packet: packet)
            } catch {
                pendingPropagationSends.removeAll { $0 == inFlightHash }
                if Self.neverLeft(error) { await transport.linkWouldNotSend(link) }
                throw error
            }

            // Wait for proof from propagation node (confirms message accepted)
            let proved = await transport.waitForPacketProof(
                ExpectedProof(packetHash: packetHash, signingKey: signingKey), timeout: 15)

            // After the proof wait, check whether a STAMP rejection
            // signal landed for this message. The signal handler
            // populates `pendingPropagationRejections` while we were
            // awaiting; if our hash is there, the PN rejected the
            // upload and we must classify the message terminal
            // regardless of whether a (spurious) late proof also
            // arrived. Mirrors python `cancel_outbound(...
            // cancel_state=REJECTED)` (LXMRouter.py:2508).
            if pendingPropagationRejections.remove(inFlightHash) != nil {
                pendingPropagationSends.removeAll { $0 == inFlightHash }
                message.state = .rejected
                notifyUpdate(message)
                throw LXMFError.propagationFailed("propagation node rejected stamp (ERROR_INVALID_STAMP)")
            }

            pendingPropagationSends.removeAll { $0 == inFlightHash }
            // Some mailboxes prove the packet they are refusing.
            if proved, refusedBefore || !refusedStamps.contains(inFlightHash) {
                // Python `__mark_propagated` flips state to SENT (LXMessage.py:570).
                message.state = .sent
                notifyUpdate(message)
            } else {
                // Python `__link_packet_timed_out` (LXMessage.py:611-616)
                // flips state back to OUTBOUND so processOutbound can retry.
                // Previously the swift port marked .sent unconditionally,
                // which was a silent ack of failure.
                //
                // Defensive: drain any rejections entry for this hash
                // before the retry path fires. If a stamp-rejection
                // signal landed during the proof wait, the rejection
                // check above (line ~226) would have consumed the
                // entry and thrown `.rejected` — so reaching this
                // branch implies rejections doesn't have us. But if
                // the code is ever restructured (e.g. proof wait
                // moves into a throwing-style API), a stale entry
                // could survive past this point and falsely reject
                // the next retry that re-pushes the same hash.
                // Greptile (PR #7 round 6) called out this defense-
                // in-depth gap; cheap to close and prevents
                // future regressions.
                pendingPropagationRejections.remove(inFlightHash)
                message.state = .outbound
                notifyUpdate(message)
                throw LXMFError.propagationFailed("propagation link-packet proof timeout")
            }
        } else {
            // Large message: use Resource transfer.
            //
            // Mirrors the sendDirect resource path (LXMRouter+Delivery.swift:
            // 304-326). The completion callback is what flips state to .sent
            // and notifies the delegate — emitting it inline immediately
            // after `sendResource` returns is wrong because that's just the
            // advertisement, not lxmd's ack. Without the callback wiring,
            // outbound PROPAGATED state would never advance for any message
            // that needs Resource (most messages, given LXMF_OVERHEAD pushes
            // size over 431 bytes).
            //
            // Python ref: LXMessage.py:649-651 wires
            //   RNS.Resource(propagation_packed, link,
            //                callback=__propagation_resource_concluded,
            //                progress_callback=__update_transfer_progress)
            // and __propagation_resource_concluded → __mark_propagated → SENT.
            let outboundHandler = LXMFOutboundResourceHandler(router: self)
            await link.setResourceCallbacks(outboundHandler)

            let resource: Resource
            do {
                // `app_flag=True`, as LXMF 1.3 `LXMessage.__as_resource`: a
                // `from_static_only` node refuses uploads without it.
                resource = try await link.sendResource(
                    data: propagationPayload, requestId: nil, isResponse: false, appFlag: true
                )
            } catch {
                // sendResource threw before we could register the
                // resource → message hash mapping. Drain
                // pendingPropagationSends so a subsequent
                // ERROR_INVALID_STAMP signal doesn't pop a hash that
                // belongs to a send we never actually started.
                pendingPropagationSends.removeAll { $0 == inFlightHash }
                if Self.neverLeft(error) { await transport.linkWouldNotSend(link) }
                throw error
            }

            if let resHash = await resource.hash {
                pendingResourceDeliveries[resHash] = message.hash
                // Tag this resource as a PROPAGATED upload. When RESOURCE_PRF
                // arrives, `handleResourceTransferComplete` consults this set
                // and routes to `handlePropagationAccepted` (state → .sent)
                // rather than `handleDeliveryProofReceived` (state →
                // .delivered). Python ref: `LXMessage.__as_resource`
                // (LXMF/LXMessage.py:649-651) wires
                // `__propagation_resource_concluded` for the prop path,
                // distinct from `__resource_concluded` for direct.
                pendingPropagationResources.insert(resHash)
                let resHashHex = resHash.prefix(8).map { String(format: "%02x", $0) }.joined()
                let msgHashHex = message.hash.prefix(8).map { String(format: "%02x", $0) }.joined()
                propLogger.info(
                    "PROPAGATED resource registered \(resHashHex) → message \(msgHashHex); awaiting RESOURCE_PRF"
                )
            } else {
                // Couldn't register for proof tracking — without the resHash
                // we can't map RESOURCE_PRF back to this message. Throw so
                // processOutbound's retry path runs rather than leaving the
                // message in .sending forever.
                pendingPropagationSends.removeAll { $0 == inFlightHash }
                message.state = .outbound
                notifyUpdate(message)
                throw LXMFError.propagationFailed("propagation resource has no hash; cannot wire proof callback")
            }
            // NOTE: state stays .sending here. The resource is now
            // in-flight; `pendingPropagationSends` retains
            // `inFlightHash` so an arriving ERROR_INVALID_STAMP signal
            // can correlate. Drain happens in
            // `handlePropagationAccepted` (success) or
            // `handleOutboundResourceFailed` (failure) — both must
            // call `pendingPropagationSends.removeAll { $0 == messageHash }`
            // for the prop path to keep the FIFO consistent.
            // handleResourceTransferComplete routes via
            // handlePropagationAccepted to flip state → .sent when
            // RESOURCE_PRF arrives (python ref: __mark_propagated).
        }
    }

    // MARK: - Propagation Link Management

    /// Get existing or establish new link to propagation node.
    ///
    /// Uses separate link cache (`propagationLinks`) from direct delivery links.
    /// Targets "lxmf.propagation" destination.
    ///
    /// - Parameters:
    ///   - nodeHash: Propagation node destination hash (16 bytes)
    ///   - transport: Transport for link packet delivery
    /// - Returns: Active link to propagation node
    /// - Throws: LXMFError if link establishment fails
    func getOrEstablishPropagationLink(to nodeHash: Data, transport: ReticulumTransport) async throws -> Link {
        let nodeHex = nodeHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        propLogger.error("[PROP_LINK] getOrEstablishPropagationLink to \(nodeHex)")

        // Check for existing active propagation link
        if let link = propagationLinks[nodeHash] {
            let state = await link.state
            if state == .active {
                propLogger.error("[PROP_LINK] Reusing active link to \(nodeHex)")
                return link
            }
            propLogger.error("[PROP_LINK] Existing link state=\(String(describing: state)), removing")
            propagationLinks.removeValue(forKey: nodeHash)
        }

        // Look up path entry for the propagation node
        guard let pathTable = self.pathTable else {
            propLogger.error("[PROP_LINK] No pathTable available")
            throw LXMFError.transportNotAvailable
        }

        guard let pathEntry = await pathTable.lookup(destinationHash: nodeHash) else {
            propLogger.error("[PROP_LINK] No path entry for \(nodeHex)")
            throw LXMFError.noPath
        }

        propLogger.error("[PROP_LINK] Path entry found: hops=\(pathEntry.hopCount), pubkeys=\(pathEntry.publicKeys.count) bytes")

        // Create Identity from path entry's public keys
        let nodeIdentity = try Identity(publicKeyBytes: pathEntry.publicKeys)

        // Create propagation Destination (lxmf.propagation)
        let destination = Destination(
            identity: nodeIdentity,
            appName: "lxmf",
            aspects: [PropagationConstants.PROPAGATION_ASPECT],
            type: .single,
            direction: .out
        )
        propLogger.error("[PROP_LINK] Destination hash=\(destination.hash.prefix(8).map { String(format: "%02x", $0) }.joined()), initiating link...")

        // Initiate link
        let link = try await transport.initiateLink(to: destination, identity: identity)
        propagationLinks[nodeHash] = link

        // Register a packet callback for propagation-link signaling.
        //
        // Mirrors python `LXMRouter.process_outbound` PROPAGATED branch:
        //   self.outbound_propagation_link.set_packet_callback(
        //       self.propagation_transfer_signalling_packet)
        // (LXMRouter.py:2719). The handler at LXMRouter.py:2498 unpacks
        // msgpack data and reacts to LXMPeer.ERROR_INVALID_STAMP (0xf5).
        //
        // WITHOUT this callback, lxmd's signaling packets get routed
        // through Transport's default link-data path (ReticulumTransport
        // .swift:2167) which checks `plaintext.count >= 16` for an LXMF
        // dest hash — signaling msgpack arrays are typically a few bytes,
        // so they fail the check, fall through, and Transport logs
        // "Link data too short for LXMF" and DROPS them. lxmd sees no
        // response, gives up, closes the link with `closed by remote
        // peer (verified)`. Net effect: every PROPAGATED send hangs
        // through the full LINK_TIMEOUT (30s) and retries indefinitely.
        //
        // This was the proximate cause of iOS issue #67.
        // Note: closure captures `[weak self]` only — we do NOT
        // capture `link` strongly. reticulum-swift's
        // `Link.setPacketCallback` stores this closure on the Link
        // actor itself (Link.swift:230-245), so a strong `link`
        // capture would create a Link → closure → Link retain
        // cycle and the Link would never deinit. `link` was a
        // dead-parameter for `handlePropagationSignalingPacket`
        // anyway (the body doesn't reference it), so dropping the
        // capture is both cycle-safe and signature-cleaner.
        // Its id is enough to tell whose upload a refusal is about.
        let linkId = await link.linkId
        await link.setPacketCallback { [weak self] data, _ in
            guard let self = self else { return }
            await self.handlePropagationSignalingPacket(data, link: linkId)
        }
        await link.setCloseCallback { [weak self] reason in
            guard reason == .destinationClosed else { return }
            await self?.mailboxClosedLink(linkId)
        }

        propLogger.error("[PROP_LINK] Link initiated, waiting for active state...")

        // Wait for link to become active
        do {
            try await waitForPropagationLinkActive(link, timeout: PropagationConstants.LINK_TIMEOUT)
        } catch {
            // As in `getOrEstablishLink`: a link that never came up says the
            // route to the mailbox is stale.
            await transport.unregisterLink(linkId: await link.linkId)
            propagationLinks.removeValue(forKey: nodeHash)
            if await !transport.transportEnabled {
                await pathTable.expirePath(destinationHash: nodeHash)
            }
            requestPath(nodeHash, automated: true)
            throw error
        }

        return link
    }

    /// Handle a signaling packet received over the propagation link's
    /// packet-callback channel. Mirrors python
    /// `LXMRouter.propagation_transfer_signalling_packet`
    /// (LXMRouter.py:2498-2511).
    ///
    /// Format: msgpack-encoded `[code, ...]` where `code` is one of
    /// `PropagationConstants.ERROR_INVALID_STAMP` (currently the only
    /// signal python sends; future-proofed by leaving the array open).
    ///
    /// On `ERROR_INVALID_STAMP` the python reference cancels the
    /// outbound message via `cancel_outbound(message_id, REJECTED)`.
    /// LXMF-swift exposes the equivalent transition by setting the
    /// pending outbound message's state to `.rejected` and removing it
    /// from `pendingOutbound`. The `for_lxmessage` association python
    /// uses (LXMRouter.py:2505-2506) maps to the (link → message)
    /// pairing established at send time; with the current LXMF-swift
    /// design the single most-recent `pendingOutbound` entry routed
    /// through this propagation node is the most likely target. We
    /// scan `pendingOutbound` for the topmost message that's
    /// `.propagated` AND `.sending` and reject that one.
    ///
    /// `link` is the connection it came over. A refusal is only ever about an
    /// upload made over the same one, and it can come after the mailbox
    /// acknowledged a large message: that says the bytes arrived, and the
    /// stamp is checked next.
    func handlePropagationSignalingPacket(_ data: Data, link: Data? = nil) async {
        do {
            let unpacked = try unpackLXMF(data)
            guard case .array(let elements) = unpacked,
                  let first = elements.first else {
                propLogger.warning("[PROP_SIGNAL] payload not a non-empty array — ignoring")
                return
            }
            // Codes are sent as msgpack uint by python.
            let code: UInt8
            switch first {
            case .uint(let u): code = UInt8(truncatingIfNeeded: u)
            case .int(let i):  code = UInt8(truncatingIfNeeded: i)
            default:
                propLogger.warning("[PROP_SIGNAL] first element not a numeric code — ignoring")
                return
            }
            switch code {
            case PropagationConstants.ERROR_INVALID_STAMP:
                propLogger.error("[PROP_SIGNAL] ERROR_INVALID_STAMP — propagation node rejected outbound stamp")
                // Resolve the in-flight PROPAGATED send by popping the
                // most-recent hash from `pendingPropagationSends`. See
                // the field docstring on LXMRouter.pendingPropagationSends
                // for why this is structurally necessary — the previous
                // `for i in pendingOutbound.indices.reversed() { ... state == .sending }`
                // scan was dead code on both paths (small-packet: state
                // is still `.outbound` because writeback happens AFTER
                // `sendPropagated` returns; resource: slot is already
                // removed via `indicesToRemove`).
                //
                // Python ref: `LXMRouter.py:2498-2511` uses
                // `link.for_lxmessage` (a per-link back-pointer) to
                // identify which outbound LXMessage owns the rejection
                // signal. Swift can't replicate the python pattern
                // because reticulum-swift's Link doesn't expose a
                // mutable per-link user-data slot we can attach an
                // LXMessage ref to. We approximate with a FIFO keyed on
                // message hash, popped FIFO (oldest first) to match the
                // propagation node's stamp-evaluation order: the PN
                // evaluates uploads in arrival order, so the first
                // rejection signal corresponds to the first (oldest)
                // in-flight send. Greptile (PR #7 round 6) caught an
                // earlier `popLast()` here — LIFO semantics that would
                // mis-attribute the rejection to the most-recent send
                // when two propagated messages are concurrently in-flight.
                //
                // Only uploads made over the link it came on count. Those the
                // mailbox has already acknowledged are older than any still
                // in flight, so the oldest of them is the one refused.
                if await takeBackAccepted(over: link) { return }
                guard let index = pendingPropagationSends.firstIndex(where: {
                    link == nil || uploadLinks[$0] == nil || uploadLinks[$0] == link
                }) else {
                    propLogger.warning("[PROP_SIGNAL] ERROR_INVALID_STAMP matches no upload over this link")
                    return
                }
                let inFlightHash = pendingPropagationSends.remove(at: index)
                // The cost this device knew may be out of date, so the first
                // refusal asks for the mailbox's announce and leaves the
                // message to its next try, which makes a new stamp.
                if refusedStamps.insert(inFlightHash).inserted {
                    refusedInFlight.insert(inFlightHash)
                    mailboxCopies.removeAll { $0.hash == inFlightHash }
                    if let node = outboundPropagationNode { requestPath(node, automated: true) }
                    return
                }
                refusedStamps.remove(inFlightHash)
                // Mark in the rejections set so the small-packet branch
                // of `sendPropagated`, when it resumes from
                // `waitForPacketProof`, observes the rejection and
                // throws `.rejected` instead of returning successfully.
                // For the resource path this set is just a tombstone —
                // the resource hash → message hash map drives the
                // real callback flow.
                pendingPropagationRejections.insert(inFlightHash)
                let hashHex = inFlightHash.prefix(8).map { String(format: "%02x", $0) }.joined()
                // Persist `.rejected` to the DB synchronously so a
                // background-fetch / app-re-launch consumer sees the
                // same terminal outcome the UI does. Mirrors python
                // LXMessage.py:597 (REJECTED is a terminal state and
                // is written to the DB-backing LXMessage object).
                // Awaited (not detached) inside the actor for the same
                // ordering reason as the other PROPAGATED-path DB
                // writes — see port-deviations.md sub-deviation
                // "PROPAGATED resource path DB write ORDERING".
                if !isCancelled(inFlightHash) { try? await database.updateMessageState(id: inFlightHash, state: .rejected) }
                // Resolve a target LXMessage object to notify the
                // delegate. For the small-packet path the message is
                // still in `pendingOutbound` (state `.outbound`,
                // because writeback runs after `sendPropagated`
                // returns) — flip it to `.rejected` so the
                // `pendingOutbound[i].state == .rejected` guard at the
                // top of `processOutbound` removes it on the next tick
                // without burning a retry slot. For the resource path
                // the slot was already removed via `indicesToRemove`;
                // fall back to a DB lookup so the delegate's
                // `didFailMessage` callback fires with a recognizable
                // message object.
                var notified = false
                for i in pendingOutbound.indices.reversed() {
                    if pendingOutbound[i].hash == inFlightHash &&
                       pendingOutbound[i].method == .propagated {
                        pendingOutbound[i].state = .rejected
                        notifyFailure(pendingOutbound[i], reason: .stampValidationFailed)
                        notified = true
                        propLogger.error("[PROP_SIGNAL] cancelled outbound \(hashHex) as REJECTED (in-memory + DB)")
                        break
                    }
                }
                if !notified {
                    if let rejectedMsg = try? await database.getMessage(id: inFlightHash) {
                        notifyFailure(rejectedMsg, reason: .stampValidationFailed)
                        propLogger.error("[PROP_SIGNAL] cancelled \(hashHex) as REJECTED via DB (resource path or post-removal)")
                    } else {
                        propLogger.warning("[PROP_SIGNAL] cancelled \(hashHex) as REJECTED but DB lookup failed; delegate notify skipped")
                    }
                }
            default:
                propLogger.warning("[PROP_SIGNAL] unknown signal code 0x\(String(format: "%02x", code))")
            }
        } catch {
            propLogger.error("[PROP_SIGNAL] msgpack decode failed: \(error.localizedDescription)")
        }
    }

    /// The mailbox refused something it had acknowledged over this link, by
    /// saying so or by closing the link right after. False when it had
    /// acknowledged nothing there lately.
    ///
    /// A second refusal of the same message is final. The mailbox closes the
    /// link as it refuses, so whatever it had not checked yet is gone too and
    /// goes again. Should it have kept one of them, the recipient drops the
    /// second copy.
    ///
    /// It doesn't say which one it refused. With several there, none is given
    /// up for it: each has one refusal more against it and goes again. Only the
    /// newest is, once that has happened to it twice before, or a bad message
    /// with good ones around it would go round for ever. The newest because
    /// they go one at a time: the mailbox has mostly closed the link over an
    /// earlier one before the next is in.
    func takeBackAccepted(over link: Data?) async -> Bool {
        let oldest = Date().addingTimeInterval(-Self.STAMP_CHECK_WINDOW)
        acceptedUploads.removeAll { $0.at < oldest }
        let taken = acceptedUploads.filter { link == nil || $0.link == link }
        guard let refused = taken.last else { return false }
        let isFinal = refused.refusedBefore && (taken.count == 1 || refused.sharedRefusals >= 2)
        acceptedUploads.removeAll { upload in taken.contains { $0.hash == upload.hash } }
        // One still waiting for its answer won't get it over this link, and
        // may be the one refused: its next try makes a new stamp.
        mailboxCopies.removeAll { copy in
            pendingPropagationSends.contains(copy.hash) && (link == nil || uploadLinks[copy.hash] == link)
        }
        if let node = outboundPropagationNode { requestPath(node, automated: true) }
        for upload in isFinal ? taken.dropLast() : taken[...] {
            refusedStamps.insert(upload.hash)
            sharedRefusals[upload.hash] = upload.sharedRefusals + (taken.count > 1 ? 1 : 0)
            await sendToMailboxAgain(upload.hash)
        }
        guard isFinal else { return true }
        if !isCancelled(refused.hash) { try? await database.updateMessageState(id: refused.hash, state: .rejected) }
        if let message = try? await database.getMessage(id: refused.hash), message.state == .rejected {
            notifyFailure(message, reason: .stampValidationFailed)
        }
        return true
    }

    /// A stock mailbox says nothing when it refuses a large message. It closes
    /// the link, which it leaves open otherwise.
    func mailboxClosedLink(_ link: Data) async {
        closedUploadLinks = closedUploadLinks.suffix(7) + [link]
        _ = await takeBackAccepted(over: link)
    }

    /// Queue a message that read as in the mailbox, and is not, once more.
    func sendToMailboxAgain(_ hash: Data) async {
        guard !isCancelled(hash) else { return }
        do {
            try await database.updateMessageState(id: hash, state: .outbound)
            // Not one whose recipient has signed for it since.
            guard var message = try await database.getMessage(id: hash), message.state == .outbound,
                  !isCancelled(hash), !pendingOutbound.contains(where: { $0.hash == hash }) else { return }
            // Long enough for the mailbox's announce to bring its price.
            message.nextDeliveryAttempt = Date().addingTimeInterval(Self.PATH_REQUEST_WAIT)
            pendingOutbound.append(message)
            notifyUpdate(message)
            propLogger.info("The mailbox refused \(hash.prefix(8).map { String(format: "%02x", $0) }.joined()) after acknowledging it; sending it again")
        } catch {
            propLogger.error("Could not queue a refused message again: \(error.localizedDescription)")
        }
        kickOutbound()
    }

    /// Wait for propagation link to become active with timeout.
    private func waitForPropagationLinkActive(_ link: Link, timeout: TimeInterval) async throws {
        let deadline = Date().addingTimeInterval(timeout)
        var lastLoggedState = ""

        while Date() < deadline {
            let state = await link.state
            let stateStr = String(describing: state)
            if stateStr != lastLoggedState {
                propLogger.error("[PROP_LINK] Link state: \(stateStr)")
                lastLoggedState = stateStr
            }
            switch state {
            case .active:
                try? await Task.sleep(for: .milliseconds(100))
                return
            case .closed:
                throw LXMFError.linkFailed("Propagation link closed unexpectedly")
            default:
                try? await Task.sleep(for: .milliseconds(100))
            }
        }
        propLogger.error("[PROP_LINK] Link timed out after \(timeout)s")

        throw LXMFError.linkFailed("Propagation link establishment timed out")
    }
}
