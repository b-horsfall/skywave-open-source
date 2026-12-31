// Copyright (c) 2026 Torlando Tech LLC.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  LXMRouter+Delivery.swift
//  LXMFSwift
//
//  LXMF message delivery methods: opportunistic and direct.
//  Integrates with ReticulumTransport for packet sending and Link for direct delivery.
//
//  Reference: LXMF/LXMRouter.py lines 2496-2700
//

import Foundation
import CryptoKit
import ReticulumSwift
import os.log

private let directSendLogger = Logger(subsystem: "net.reticulum.lxmf", category: "DirectSend")
private let routerLogger = Logger(subsystem: "net.reticulum.lxmf", category: "LXMRouter")

// MARK: - Outbound Resource Handler

/// Resource callback handler for outbound LXMF direct delivery over links.
///
/// When a resource transfer completes (RESOURCE_PRF received from receiver),
/// maps the resource hash back to the LXMF message hash and marks it delivered.
/// This is what triggers the double checkmark in the UI.
///
/// Reference: Python LXMF/LXMRouter.py resource_concluded()
final class LXMFOutboundResourceHandler: ResourceCallbacks, @unchecked Sendable {
    private let router: LXMRouter

    init(router: LXMRouter) {
        self.router = router
    }

    func resourceConcluded(_ resource: Resource) async {
        let state = await resource.state
        guard let resourceHash = await resource.hash else {
            // No hash means we have no way to map back to the message.
            // Without a hash there's also nothing in the maps to leak.
            routerLogger.warning("Outbound resource concluded but no hash; map cleanup skipped (nothing to clean)")
            return
        }
        let resHex = resourceHash.prefix(8).map { String(format: "%02x", $0) }.joined()

        if state == .complete {
            routerLogger.info("Outbound resource \(resHex) transfer confirmed by receiver")
            await router.handleResourceTransferComplete(resourceHash: resourceHash)
        } else {
            // Non-complete terminal state (.failed, .rejected, .cancelled,
            // etc). Mirror python `LXMessage.__resource_concluded` /
            // `__propagation_resource_concluded` (LXMF/LXMessage.py:592-609):
            // unconditional dispatch on terminal state, branch by per-method
            // semantics inside `handleOutboundResourceFailed`. Critically,
            // the cleanup ALSO reclaims the swift-port-side map state
            // (pendingResourceDeliveries + pendingPropagationResources)
            // that the early-return predecessor leaked.
            routerLogger.warning("Outbound resource \(resHex) concluded in non-complete state \(String(describing: state)); marking message for retry / failure per python parity")
            await router.handleOutboundResourceFailed(
                resourceHash: resourceHash, resourceState: state,
                link: await resource.link,
                unanswered: await resource.offerWentUnanswered, neverOffered: await resource.neverOffered
            )
        }
    }
}

/// LXMF message context byte for link packets
public enum LXMFContext {
    /// LXMF message context (value from Python: 0xF2)
    public static let message: UInt8 = 0xF2
}

extension LXMRouter {

    // MARK: - Transport Integration
    // Note: Transport property is added to LXMRouter actor in main file

    // MARK: - Opportunistic Delivery

    /// Send message via single packet (opportunistic delivery).
    ///
    /// For opportunistic delivery, the destination hash is in the packet header,
    /// and the data contains the encrypted payload using the recipient's public key.
    ///
    /// Encryption uses Reticulum's SINGLE destination pattern:
    /// 1. Look up recipient's encryption public key from path table
    /// 2. Generate ephemeral X25519 keypair
    /// 3. ECDH with recipient's public key
    /// 4. HKDF key derivation using destination hash as salt
    /// 5. Encrypt with Token (AES-256-CBC + HMAC-SHA256)
    ///
    /// - Parameter message: Message to send (must be packed)
    /// - Throws: LXMFError if transport not set, path not found, or send fails
    ///
    /// Reference: Python LXMRouter opportunistic send (lines 2600-2630)
    /// Reference: RNS Identity.encrypt() for SINGLE destination encryption
    public func sendOpportunistic(_ message: inout LXMessage) async throws {
        let (packet, expectedProof) = try await opportunisticPacket(for: message)

        // Update message state
        message.state = .sending

        // With the same clock on its proof as a link packet has. Python keeps
        // the message queued and sends it again until it is proven
        // (`process_outbound`, LXMRouter.py:2805-2826).
        let msgHash = message.hash
        let token = registerAwaitingLinkProof(message, link: nil, proofHash: packet.getTruncatedHash())
        do {
            try await sendAwaitingProof(packet, expectedProof) { [weak self] in
                await self?.handleDeliveryProofReceived(messageHash: msgHash)
            }
        } catch {
            awaitingLinkProof.removeValue(forKey: msgHash)
            throw error
        }

        await startLinkPacketTimer(for: msgHash, token: token, link: nil)

        // Mark as sent, unless the proof beat us here, as in `sendDirect`.
        if let stored = try? await database.getMessage(id: msgHash), stored.state == .delivered {
            message.state = .delivered
        } else {
            message.state = .sent
        }

        // Notify delegate
        notifyUpdate(message)
    }

    /// Encrypt a packed message to its recipient, as one packet, with the proof
    /// that would show they have it.
    ///
    /// Hail patch: this and `sendAwaitingProof` are the body of
    /// `sendOpportunistic`, on their own so that `sendSignal` sends the same
    /// packet without the message bookkeeping.
    func opportunisticPacket(for message: LXMessage) async throws -> (Packet, ExpectedProof) {
        guard self.transport != nil, let pathTable = self.pathTable else {
            throw LXMFError.transportNotAvailable
        }

        guard let packed = message.packed else {
            throw LXMFError.notPacked
        }

        // Resolve recipient encryption material. For self-send (own
        // delivery destinations), the path table has no entry — announces
        // leave the device, they don't loop back into the local table —
        // so we must check `deliveryDestinations` first. Mirrors python
        // `RNS.Identity.recall(hash)`'s "is this hash local?" branch.
        // Same pattern as `sendPropagated` — see LXMRouter+Propagation
        // for the full python ref discussion.
        let destHex = message.destinationHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        let effectiveKey: Data
        let pathRatchet: Data?
        let publicKeysForHash: Data
        if let localDest = deliveryDestinations[message.destinationHash]?.0,
           let localIdentity = localDest.identity {
            // Local destination: use its base key (no ratchet — that's
            // a per-recipient announce concept and we are the recipient).
            // `encryptionPublicKey` is a Curve25519 PublicKey type;
            // `publicKeys` is the wire-format Data (concat of enc + sign
            // public keys). For the HKDF salt and the SINGLE-destination
            // encrypt below, we want the raw Data form.
            effectiveKey = localIdentity.encryptionPublicKey.rawRepresentation
            pathRatchet = nil
            publicKeysForHash = localIdentity.publicKeys
            routerLogger.debug("OPP self-send: resolving \(destHex) via local delivery destination")
        } else {
            // The key of a recipient heard before, not a path to them: Python
            // encrypts to `Identity.recall(hash)` and lets the transport
            // broadcast the packet on every interface when it has no path
            // (`LXMessage.__as_packet`, `Packet.send`). A path that has
            // expired, or been expired by a failed link, is not a forgotten
            // key. Without any entry there is nothing to encrypt to, as in
            // Python, where no message can be made for an unknown identity.
            if let pathEntry = await pathTable.recall(destinationHash: message.destinationHash) {
                // Get recipient's encryption public key (use ratchet if
                // available, otherwise base key). When a destination announces
                // with a ratchet, we MUST use the ratchet key for forward
                // secrecy.
                effectiveKey = pathEntry.effectiveEncryptionKey
                pathRatchet = pathEntry.ratchet
                publicKeysForHash = pathEntry.publicKeys
            } else if let cached = recallIdentity(message.destinationHash) {
                // Heard before, but the path entry is gone (culled, or never
                // stored because they reached us over a link): their base key
                // is still theirs. No ratchet is known, as in Python when
                // `Identity.recall` has keys and `known_ratchets` has nothing.
                effectiveKey = cached.encryptionPublicKey.rawRepresentation
                pathRatchet = nil
                publicKeysForHash = cached.publicKeys
            } else {
                throw LXMFError.destinationNotFound
            }
        }
        let hasRatchet = pathRatchet != nil && pathRatchet!.count == 32
        let keyHex = effectiveKey.prefix(8).map { String(format: "%02x", $0) }.joined()
        routerLogger.debug("Using encryption key[0:8]=\(keyHex), hasRatchet=\(hasRatchet)")

        let recipientEncryptionPubKey: Curve25519.KeyAgreement.PublicKey
        do {
            recipientEncryptionPubKey = try Curve25519.KeyAgreement.PublicKey(
                rawRepresentation: effectiveKey
            )
        } catch {
            throw LXMFError.invalidMessageFormat("Invalid recipient encryption public key")
        }

        // CRITICAL: Python RNS uses identity hash as HKDF salt, NOT destination hash!
        // Identity hash = SHA256(publicKeys)[:16]
        // This must match Python RNS Identity.get_salt() which returns self.hash
        let identityHash = Hashing.truncatedHash(publicKeysForHash)
        let identityHashHex = identityHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        routerLogger.debug("Using identityHash[0:8]=\(identityHashHex) as HKDF salt")

        // For opportunistic: destination is in packet header, not data
        // Packed format: dest_hash (16) + source_hash (16) + signature (64) + msgpack
        // We skip first 16 bytes (dest_hash) since it's in packet header
        let plaintextData = Data(packed.dropFirst(LXMFConstants.DESTINATION_LENGTH))

        // Encrypt data to recipient's public key using SINGLE destination encryption
        // Output format: [ephemeral_pub 32B][IV 16B][ciphertext][HMAC 32B]
        // NOTE: The HKDF salt is the IDENTITY hash (from public keys), NOT the destination hash!
        let encryptedData: Data
        do {
            encryptedData = try Identity.encrypt(
                plaintextData,
                to: recipientEncryptionPubKey,
                identityHash: identityHash  // Use identity hash as HKDF salt per Python RNS
            )
        } catch {
            throw LXMFError.encodingFailed("Encryption failed: \(error.localizedDescription)")
        }

        // Create packet with destination from message
        // Use BROADCAST transport type - the transport layer will convert to HEADER_2
        // if multi-hop routing is needed based on path table lookup
        let header = PacketHeader(
            headerType: .header1,           // Single address (destination)
            hasContext: false,               // No context byte for LXMF
            hasIFAC: false,                  // No interface access codes
            transportType: .broadcast,       // Broadcast to all interfaces (transport handles HEADER_2 conversion)
            destinationType: .single,        // Encrypted single destination
            packetType: .data,               // Application data
            hopCount: 0                      // Start at 0 hops
        )

        let packet = Packet(
            header: header,
            destination: message.destinationHash,
            transportAddress: nil,           // No transport address for HEADER_1
            context: 0x00,
            data: encryptedData              // Encrypted payload
        )

        // Only the recipient's own signature counts as delivered: the signing
        // key is the second half of the public keys the packet was encrypted to.
        let expectedProof = ExpectedProof(packetHash: packet.getFullHash(),
                                          signingKey: Data(publicKeysForHash.suffix(32)))
        return (packet, expectedProof)
    }

    /// Put a packet on the wire with `onProof` waiting for the recipient's
    /// proof of it.
    func sendAwaitingProof(_ packet: Packet, _ expectedProof: ExpectedProof,
                           onProof: (@Sendable () async -> Void)?) async throws {
        guard let transport = self.transport else {
            throw LXMFError.transportNotAvailable
        }

        // Register proof callback BEFORE sending to avoid race condition.
        // The proof might arrive before we get a chance to register after send.
        let packetTruncatedHash = packet.getTruncatedHash()
        if let onProof {
            await transport.registerProofCallback(expectedProof, callback: onProof)
        }

        // Send via transport
        do {
            await transport.logRoute(of: "single packet", to: packet.destination)
            try await transport.send(packet: packet)
        } catch {
            // Remove proof callback on send failure
            await transport.removeProofCallback(truncatedHash: packetTruncatedHash)
            throw error
        }
    }

    // MARK: - Direct Delivery

    /// Send message via Link (direct delivery).
    ///
    /// For direct delivery, establishes a link if needed and sends the full
    /// LXMF message over the link. Uses Resource for messages larger than
    /// LINK_PACKET_MAX_CONTENT.
    ///
    /// - Parameter message: Message to send (must be packed)
    /// - Throws: LXMFError if link establishment or send fails
    ///
    /// Reference: Python LXMRouter direct send (lines 2630-2680)
    public func sendDirect(_ message: inout LXMessage) async throws {
        let destHashHex = message.destinationHash.prefix(8).map { String(format: "%02x", $0) }.joined()

        let packedSize = message.packed?.count ?? 0
        let method = String(describing: message.method)
        directSendLogger.info("sendDirect called: dest=\(destHashHex), packed=\(packedSize) bytes, method=\(method)")

        guard let transport = self.transport else {
            directSendLogger.error("transport not available")
            throw LXMFError.transportNotAvailable
        }

        guard let packed = message.packed else {
            directSendLogger.error("message not packed")
            throw LXMFError.notPacked
        }

        // Get or establish link to destination
        directSendLogger.info("getting/establishing link to \(destHashHex)")
        let link: Link
        do {
            link = try await getOrEstablishLink(for: message, transport: transport)
            // Deleted while the link was being set up: nothing has gone yet.
            if isCancelled(message.hash) { throw LXMFError.invalidStateTransition(from: .outbound, to: .cancelled) }
            let linkId = await link.linkId
            let linkIdHex = linkId.prefix(8).map { String(format: "%02x", $0) }.joined()
            directSendLogger.info("link established: linkId=\(linkIdHex)")
            await transport.logRoute(of: "direct send", to: message.destinationHash, link: link)
        } catch {
            directSendLogger.error("link establishment failed: \(error)")
            throw error
        }

        // DO NOT proactively identify on the DIRECT link.
        //
        // Python's LXMRouter does NOT identify-as-router on the
        // outbound delivery link. The python identify call lives in
        // `LXMRouter.py:2530-2540` ("backchannel identification") and
        // happens *after* a message is delivered, using the SOURCE
        // delivery destination's identity (not the router identity).
        // The purpose: tell the recipient "you can reply to my
        // delivery destination over this same link." Swift's
        // `link.identify(identity: routerIdentity)` was identifying
        // with the wrong identity AND at the wrong moment, which
        // confused some receivers (echo bot in particular: smoke
        // direct_echo failed with state=SENT but no echo back —
        // tearing the link / mismatched identity context made the
        // bot's `on_delivery` handler not fire).
        //
        // The PROPAGATED path made the same fix earlier (LXMRouter
        // +Propagation.swift) referencing python LXMRouter.py:2682-2720.
        //
        // If a backchannel-identify becomes necessary for two-way
        // direct chat (which the echo bot exercises), it should be
        // a separate post-send step using the source delivery
        // identity, mirroring python LXMRouter.py:2530-2540.

        // Update message state
        message.state = .sending

        directSendLogger.info("packed size=\(packed.count), LINK_PACKET_MAX=\(LXMFConstants.LINK_PACKET_MAX_CONTENT)")

        // Branch tracks which path we took so the post-send state
        // transition can honor python's per-method semantics
        // (LXMessage.py:498-512): small-packet sets state=SENT
        // immediately because the packet has been transmitted (the
        // delivery proof later advances to DELIVERED); resource path
        // leaves state at SENDING because the resource is still being
        // transferred and `__mark_delivered` (LXMessage.py:556-566)
        // fires on `__resource_concluded` COMPLETE.
        let usedResourcePath: Bool
        // Send based on message size
        if packed.count <= LXMFConstants.LINK_PACKET_MAX_CONTENT {
            // Small enough for link DATA packet
            guard let signingKey = await link.peerSigningKey else {
                throw LXMFError.linkFailed("no key to check the delivery proof with")
            }
            // IMPORTANT: Link packets must be encrypted using the link's derived key
            let encrypted: Data
            do {
                encrypted = try await link.encrypt(packed)
                directSendLogger.debug("Encrypted \(packed.count) bytes to \(encrypted.count) bytes for link")
            } catch {
                throw error
            }

            // Create link DATA packet
            // NOTE: Python RNS uses context=NONE (0x00) for regular link data
            // The LXMF message format is self-identifying, no special context needed
            let linkId = await link.linkId
            let linkIdHex = linkId.prefix(8).map { String(format: "%02x", $0) }.joined()

            // Get destination hash for path lookup (to determine if we need HEADER_2)
            let destHash = await link.destinationHash
            let destHashHex = destHash.prefix(8).map { String(format: "%02x", $0) }.joined()

            // Create HEADER_1 packet - transport.send() will convert to HEADER_2 if needed
            // by looking up the destination path
            let header = PacketHeader(
                headerType: .header1,
                hasContext: false,
                hasIFAC: false,
                transportType: .broadcast,
                destinationType: .link,
                packetType: .data,
                hopCount: 0
            )

            // Use destination hash for routing lookup, but linkId as actual destination
            let packet = Packet(
                header: header,
                destination: linkId,
                transportAddress: nil,
                context: 0x00,
                data: encrypted
            )

            // Registered before the send and timed after it. Before: the
            // router is re-entrant across the send's await, so on a fast bearer
            // the proof can land while it is still suspended, and it must find
            // something to clear. After: the clock is for the proof, not for a
            // Bluetooth write to a radio that may be queueing.
            let token = registerAwaitingLinkProof(message, link: link, proofHash: packet.getTruncatedHash())
            do {
                try await sendLinkDataWithProofCallback(
                    packet: packet,
                    signingKey: signingKey,
                    messageHash: message.hash,
                    transport: transport
                )
            } catch {
                awaitingLinkProof.removeValue(forKey: message.hash)
                if Self.neverLeft(error) { await transport.linkWouldNotSend(link) }
                throw error
            }
            await startLinkPacketTimer(for: message.hash, token: token, link: link)
            usedResourcePath = false
        } else {
            // Need Resource for large message
            directSendLogger.info("Message too large for link packet (\(packed.count) > \(LXMFConstants.LINK_PACKET_MAX_CONTENT)), using Resource transfer")

            // Set up outbound resource handler for delivery confirmation (double checkmark).
            // When RESOURCE_PRF is received, this handler maps resource hash → message hash
            // and calls handleDeliveryProofReceived() to update the DB and UI.
            let outboundHandler = LXMFOutboundResourceHandler(router: self)
            await link.setResourceCallbacks(outboundHandler)

            let resource: Resource
            do {
                resource = try await link.sendResource(data: packed, requestId: nil, isResponse: false)
            } catch {
                if Self.neverLeft(error) { await transport.linkWouldNotSend(link) }
                throw error
            }
            let numParts = await resource.numParts
            let resHash = await resource.hash
            let resHashHex = resHash?.prefix(8).map { String(format: "%02x", $0) }.joined() ?? "nil"
            directSendLogger.info("Resource created: hash=\(resHashHex), parts=\(numParts), advertisement sent")

            // Report progress while this transfer runs.
            //
            // Polled rather than pushed, because `Resource` has no progress
            // callback and adding one would mean touching its send loop and its
            // retransmission paths — the two places in that file where a
            // mistake loses a transfer rather than a progress bar. Reading a
            // counter it already keeps costs nothing and cannot affect the
            // transfer at all.
            //
            // Second, and the point of the whole thing: the message hash is
            // captured here, where it is known. The resource-to-message mapping
            // registered below is what every other outbound callback has to go
            // through, and a progress tick arriving before that mapping is
            // written would have nothing to attach itself to.
            startOutboundProgressReporting(for: resource,
                                           on: link,
                                           messageHash: message.hash,
                                           totalParts: numParts)

            // Register resource hash → message hash for delivery confirmation.
            //
            // **Throwing rather than skipping is the point.** Everything that
            // rescues an in-flight transfer goes through this mapping:
            // `processOutbound` removes the message from `pendingOutbound` as
            // soon as the send returns, and `handleOutboundResourceFailed` is
            // what puts it back — and that function's first act is to look the
            // message up by resource hash. With no entry it logs "no pending
            // message mapping" and returns, so the message is out of the queue,
            // has no terminal state, and nothing will touch it again until the
            // app is relaunched and `loadPendingOutbound` finds its `.outbound`
            // row.
            //
            // A resource with no hash should be unreachable — `prepare()`
            // assigns one and throws if it cannot — so this is a guard against
            // an invariant breaking, not an expected case. Skipping quietly
            // turned "unreachable" into "silently unsendable"; throwing means
            // `processOutbound` never reaches its `indicesToRemove`, so the
            // message stays queued and is retried like any other failure.
            guard let resHash else {
                // Back to `.outbound` before throwing, exactly as the
                // propagation path does (`LXMRouter+Propagation.swift`): the
                // state was set to `.sending` on the way in, and leaving it
                // there would make the retry this throw exists to trigger
                // invisible to anything reading state.
                message.state = .outbound
                notifyUpdate(message)
                throw LXMFError.linkFailed("Outbound resource has no hash; cannot wire proof callback")
            }
            let msgHash = message.hash
            let msgHashHex = msgHash.prefix(8).map { String(format: "%02x", $0) }.joined()
            directSendLogger.info("Registered resource \(resHashHex) → message \(msgHashHex) for delivery confirmation")
            pendingResourceDeliveries[resHash] = msgHash
            usedResourcePath = true
        }

        // Post-send state transition (python LXMessage.py:498-512).
        //
        // Small-packet path: the packet has been transmitted; state=
        // SENT now and `handleDeliveryProofReceived` advances to
        // DELIVERED when proof arrives. Same as PROPAGATED small-packet
        // (LXMRouter+Propagation.swift's `sendPropagated` post-
        // waitForPacketProof state flip).
        //
        // Resource path: state stays at .sending — the resource is
        // still being transferred. `handleResourceTransferComplete` →
        // `handleDeliveryProofReceived` advances to .delivered on
        // RESOURCE_PRF; `handleOutboundResourceFailed` re-enqueues
        // with state=.outbound on resource conclusion failure. The
        // matching DB persistence policy in `processOutbound`'s
        // DIRECT branch writes `.outbound` (NOT `.sending`) for the
        // resource-path case so a crash between this return and the
        // resource conclusion re-enqueues the message on next launch.
        if !usedResourcePath {
            // Unless the proof beat us here. `handleDeliveryProofReceived` has
            // then already written `.delivered`, and `.sent` would overwrite it
            // — `processOutbound` persists this state — putting a delivered
            // message back to Sent in the UI.
            if let stored = try? await database.getMessage(id: message.hash), stored.state == .delivered {
                message.state = .delivered
            } else {
                message.state = .sent
            }
            directSendLogger.info("Message marked sent for dest=\(destHashHex) (small-packet path)")
        } else {
            directSendLogger.info("Message left at .sending for dest=\(destHashHex) (resource path; awaiting RESOURCE_PRF)")
        }

        // Notify delegate
        notifyUpdate(message)
    }

    // MARK: - Link Management

    /// Get existing link or establish new one to destination.
    ///
    /// Link establishment flow:
    /// 1. Check for existing active link (return if available)
    /// 2. Look up PathEntry to get recipient's public keys
    /// 3. Create public-key-only Identity from path entry
    /// 4. Create LXMF delivery Destination from Identity
    /// 5. Initiate Link handshake (LINKREQUEST -> PROOF -> ACTIVE)
    /// 6. Store link for reuse
    ///
    /// - Parameters:
    ///   - message: The message to go over it, to the destination to link to
    ///   - transport: Transport for link packet delivery
    /// - Returns: Active link to destination
    /// - Throws: LXMFError if link establishment fails
    ///
    /// Reference: RNS Link.py, Python LXMF LXMRouter direct delivery
    private func getOrEstablishLink(for message: LXMessage, transport: ReticulumTransport) async throws -> Link {
        let destinationHash = message.destinationHash
        let destHex = destinationHash.prefix(8).map { String(format: "%02x", $0) }.joined()

        // An active link kept to fall back on while a better one is tried.
        var slower: Link?

        // Check for existing delivery link
        if let link = deliveryLinks[destinationHash] {
            // Verify link is still active
            let state = await link.state
            if state == .active {
                // A live link is proof the peer is reachable, so any backoff
                // recorded from an earlier failure is stale. See `linkBackoff`.
                linkBackoff.removeValue(forKey: destinationHash)
                staleRouteWaits.removeValue(forKey: destinationHash)
                unansweredRoutes.removeValue(forKey: destinationHash)
                guard await transport.hasFasterRoute(to: destinationHash, than: link) else { return link }
                // Set up over Bluetooth, say, before Wi-Fi found the same phone.
                routerLogger.info("A faster connection to \(destHex) is up; setting up a new link")
                slower = link
            }
            // Remove stale link
            deliveryLinks.removeValue(forKey: destinationHash)

            // Python LXMRouter.py:2797-2799: a delivery link that closed after
            // it came up is a reason to ask for the path again — whatever
            // carried it may be gone.
            if state.isTerminal {
                requestPath(destinationHash, automated: true)
            }
        }

        // Resolve recipient identity. For self-send (own delivery
        // destinations), the path table has no entry — announces leave
        // the device, they don't loop back into the local table — so
        // check `deliveryDestinations` first. Mirrors python
        // `RNS.Identity.recall(hash)`. Same pattern as `sendPropagated`
        // and `sendOpportunistic`.
        let recipientIdentity: Identity
        // How far away the recipient is, for the establishment budget below.
        // One hop for a link to ourselves, which is as close as anything gets.
        var hopsToRecipient = 1
        var routeInterface: String?
        var routeEmitted: UInt64 = 0
        if let localDest = deliveryDestinations[destinationHash]?.0,
           let localIdentity = localDest.identity {
            recipientIdentity = localIdentity
            routerLogger.debug("DIRECT self-link: resolving \(destHex) via local delivery destination")
        } else {
            guard let pathTable = self.pathTable else {
                throw LXMFError.transportNotAvailable
            }
            guard let pathEntry = await pathTable.lookup(destinationHash: destinationHash) else {
                throw LXMFError.destinationNotFound
            }
            hopsToRecipient = Int(pathEntry.hopCount)
            routeInterface = pathEntry.interfaceId
            routeEmitted = pathEntry.latestEmissionTimestamp
            do {
                recipientIdentity = try Identity(publicKeyBytes: pathEntry.publicKeys)
            } catch {
                throw LXMFError.invalidMessageFormat("Invalid recipient public keys: \(error.localizedDescription)")
            }
        }

        // Debug: print identity hash
        let identityHashHex = recipientIdentity.hash.prefix(8).map { String(format: "%02x", $0) }.joined()
        routerLogger.debug("Identity hash from public keys: \(identityHashHex)")

        // Create LXMF delivery Destination for the recipient
        // LXMF uses appName="lxmf", aspects=["delivery"]
        let destination = Destination(
            identity: recipientIdentity,
            appName: "lxmf",
            aspects: ["delivery"],
            type: .single,
            direction: .out
        )

        // Debug: print intermediate values
        let nameHashHex = destination.nameHash.map { String(format: "%02x", $0) }.joined()
        routerLogger.debug("Name hash (lxmf.delivery): \(nameHashHex.prefix(32))... (len=\(destination.nameHash.count))")

        // Verify destination hash matches what we expect
        // (ensures public keys map to the correct LXMF address)
        let computedHash = destination.hash
        let expectedHex = destinationHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        let computedHex = computedHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        guard computedHash == destinationHash else {
            // The public keys don't map to the expected LXMF destination
            // This can happen if the path entry is for a different destination type
            routerLogger.error("Hash mismatch: expected=\(expectedHex), computed=\(computedHex)")
            routerLogger.error("Public keys from path entry don't match LXMF delivery destination")
            throw LXMFError.invalidDestination
        }

        // Get local identity for link initiation (from LXMRouter's identity)
        let localIdentity = getLinkIdentity()

        // Use transport's initiateLink which properly registers the link
        // in pendingLinks so PROOF packets can be routed to it
        let link: Link
        do {
            link = try await transport.initiateLink(to: destination, identity: localIdentity)
            let linkId = await link.linkId
            let linkIdHex = linkId.prefix(8).map { String(format: "%02x", $0) }.joined()
        } catch {
            throw error
        }

        // Also store in our delivery links for message routing
        deliveryLinks[destinationHash] = link

        // Wait for link to become active (with timeout)
        // Link will transition: pending -> handshake -> active
        // when PROOF packet is received
        // Scaled by distance, as Python does, rather than a flat 30 s. The hop
        // count is already in hand from the path lookup above, and a peer one
        // hop away in the same room does not need the budget of an eight-hop
        // path — nor should an eight-hop path be cut off at the budget of a peer
        // in the same room.
        // Less with a mailbox to fall back on: 16 hops is a wait of 102 s.
        let establishmentBudget = await dialTime(
            for: message, hops: hopsToRecipient,
            budget: LXMFConstants.linkEstablishmentTimeout(hops: hopsToRecipient))
        // Published so the pump diagnostic can report the budget actually being
        // waited on. It used to assert a flat 30 s from memory, which stopped
        // being true when the budget became per-hop, and a field log that
        // misstates the number it is explaining is worse than one that says
        // nothing.
        linkWaits[destinationHash] = establishmentBudget
        defer { linkWaits[destinationHash] = nil }
        do {
            try await waitForLinkActive(link, timeout: establishmentBudget)
        } catch {
            // Clean up stale pending link from transport to prevent accumulation.
            // Without this, each failed attempt leaves a stale entry in pendingLinks,
            // causing link establishment delay (each retry creates a new link_id but
            // old ones are never cleaned up, and the receiver may respond to an old one).
            let linkId = await link.linkId
            let linkIdHex = linkId.prefix(8).map { String(format: "%02x", $0) }.joined()
            routerLogger.warning("Cleaning up stale pending link \(linkIdHex)")
            await transport.unregisterLink(linkId: linkId)
            deliveryLinks.removeValue(forKey: destinationHash)
            if let slower, await slower.state == .active {
                // The better route didn't answer. Drop it, so the next message
                // doesn't wait on it too, and use the link that works.
                if let routeInterface {
                    _ = await transport.linkNeverAnswered(to: destinationHash, over: routeInterface, emitted: routeEmitted)
                }
                deliveryLinks[destinationHash] = slower
                return slower
            }

            // A link that never came up is the one signal a client gets that
            // its path is wrong. Python acts on it twice over: the transport
            // expires the path on a non-relaying node (`Transport.py:699-716`)
            // and LXMF asks for a new one (`LXMRouter.py:2800-2802`). This port's
            // transport leaves the first half to whoever gave up on the link, so
            // it has to happen here — without it a client kept dialling a dead
            // route until the attempts ran out.
            //
            // That was survivable while every launch began with an empty path
            // table. It is not with a restored one: a route remembered from
            // yesterday through a repeater that has since gone would be tried
            // eight times and never replaced.
            //
            // With another connection up, the message gets one try over that
            // before the mailbox (#380), and the request for its route is not
            // held to the usual interval: the dead route may have been the
            // answer to the last one.
            //
            // One try more when the peer itself has answered over a connection
            // not tried yet. A server is often quicker to answer, with a route
            // that is dead too, and the peer's answer comes in during that dial.
            //
            // With this the only connection, the one try more is for a route
            // from a newer announce. The working one often follows the dead one
            // by seconds, and used to find the message at the mailbox already.
            var unanswered = unansweredRoutes[destinationHash] ?? UnansweredRoutes()
            var retry = false
            if let routeInterface {
                let other = await transport.linkNeverAnswered(to: destinationHash, over: routeInterface, emitted: routeEmitted)
                let first = unanswered.tried.isEmpty && staleRouteWaits[destinationHash] == nil
                unanswered.tried.insert(routeInterface)
                unanswered.emitted = max(unanswered.emitted, routeEmitted)
                unanswered.nothingElseUp = !other
                let next = other ? await pathTable?.lookup(destinationHash: destinationHash) : nil
                retry = first || next.map { $0.hopCount <= 1 && !unanswered.tried.contains($0.interfaceId) } ?? false
            }
            requestPath(destinationHash, automated: !retry || unanswered.nothingElseUp)
            // So the delivery pass treats this as a wait, not an attempt.
            dialNeverConnected.insert(destinationHash)
            unansweredRoutes[destinationHash] = retry ? unanswered : nil
            throw error
        }

        // The peer answered. Whatever this router remembered about it being
        // unreachable is now wrong, so drop it rather than hold the next
        // message off for the rest of the window.
        linkBackoff.removeValue(forKey: destinationHash)
        staleRouteWaits.removeValue(forKey: destinationHash)
        unansweredRoutes.removeValue(forKey: destinationHash)

        return link
    }

    /// Get local identity for link establishment.
    ///
    /// Returns the router's identity for signing link requests.
    private func getLinkIdentity() -> Identity {
        // Access the identity through the enclosing LXMRouter actor
        // This is set during router initialization
        return identity
    }

    /// Wait for link to become active with timeout.
    ///
    /// - Parameters:
    ///   - link: Link to wait for
    ///   - timeout: Maximum time to wait
    /// - Throws: LXMFError if timeout expires or link fails
    private func waitForLinkActive(_ link: Link, timeout: TimeInterval) async throws {
        let deadline = Date().addingTimeInterval(timeout)
        let linkId = await link.linkId
        let linkIdHex = linkId.prefix(8).map { String(format: "%02x", $0) }.joined()
        routerLogger.info("Waiting for link \(linkIdHex) to become active (timeout=\(timeout)s)")

        // Poll link state until active or timeout
        var lastState: LinkState = .pending
        var pollCount = 0
        while Date() < deadline {
            let state = await link.state
            pollCount += 1
            if pollCount % 10 == 0 {
                routerLogger.debug("Poll #\(pollCount): link \(linkIdHex) state=\(String(describing: state))")
            }
            if state != lastState {
                routerLogger.info("Link \(linkIdHex) state changed: \(String(describing: lastState)) -> \(String(describing: state))")
                lastState = state
            }
            switch state {
            case .active:
                routerLogger.info("Link \(linkIdHex) is now active")
                // Wait a bit for remote to set up its packet callback
                // This is needed because Python's LXMF sets up packet_callback
                // in link_established callback, which might race with our send
                try? await Task.sleep(for: .milliseconds(100))
                routerLogger.debug("Link \(linkIdHex) ready to send")
                return
            case .closed:
                routerLogger.warning("Link \(linkIdHex) closed unexpectedly")
                throw LXMFError.linkFailed("Link closed unexpectedly")
            default:
                // Still pending or handshaking, wait and retry
                try? await Task.sleep(for: .milliseconds(100))
            }
        }

        // Timeout - link didn't become active
        routerLogger.error("Link \(linkIdHex) establishment timed out (state=\(String(describing: lastState)), polls=\(pollCount))")
        throw LXMFError.linkFailed("Link establishment timed out after \(timeout) seconds")
    }

    // MARK: - Link-packet proof timeout

    /// How long a link packet waits for its delivery proof.
    ///
    /// Python: `PacketReceipt` on a link destination times out at
    /// `max(link.rtt * TRAFFIC_TIMEOUT_FACTOR, TRAFFIC_TIMEOUT_MIN_MS / 1000)`
    /// (`Packet.py:428`; the factor is 6 and the minimum 5 ms, `Link.py:81-82`).
    ///
    /// The floor here is deliberately higher than Python's (see
    /// `port-deviations.md`). An RTT of zero is what this port's `Link` holds
    /// until one is measured, and five milliseconds after it would tear down a
    /// link that is working; and a phone on cellular sees RTT swings a desktop
    /// on Ethernet does not, where six of one sample is a hair trigger for
    /// rebuilding a link that was merely slow.
    static func linkPacketTimeout(rtt: TimeInterval) -> TimeInterval {
        max(rtt * 6, linkPacketTimeoutFloor)
    }

    static let linkPacketTimeoutFloor: TimeInterval = 5

    #if DEBUG
    /// Test seam: record a send as awaiting its proof without a wire.
    func setAwaitingLinkProofForTesting(_ waiting: AwaitingLinkProof) {
        awaitingLinkProof[waiting.message.hash] = waiting
    }
    #endif

    /// Record a message about to go as one packet.
    func registerAwaitingLinkProof(_ message: LXMessage, link: Link?, proofHash: Data) -> UUID {
        let token = UUID()
        awaitingLinkProof[message.hash] = AwaitingLinkProof(message: message,
                                                            link: link,
                                                            proofHash: proofHash,
                                                            token: token)
        return token
    }

    /// Start the clock on a packet that has now left.
    ///
    /// Nothing to time if its proof already arrived during the send.
    func startLinkPacketTimer(for messageHash: Data, token: UUID, link: Link?) async {
        guard awaitingLinkProof[messageHash]?.token == token else { return }
        awaitingLinkProof[messageHash]?.sentAt = Date()
        let timeout: TimeInterval
        if let link {
            timeout = Self.linkPacketTimeout(rtt: await link.rtt)
        } else if let peer = awaitingLinkProof[messageHash]?.message.destinationHash {
            // Python `DELIVERY_RETRY_WAIT`, or a round trip if that is longer.
            timeout = await attemptSchedule(towards: peer, pathRequest: false, floor: Self.DELIVERY_RETRY_WAIT).wait
        } else {
            return
        }
        Task { [weak self] in
            try? await Task.sleep(for: .seconds(timeout))
            await self?.linkPacketTimedOut(messageHash: messageHash, token: token)
        }
    }

    /// Python `LXMessage.__link_packet_timed_out` (`LXMessage.py:616-621`):
    /// tear the link down and put the message back to OUTBOUND.
    ///
    /// Without it a small message whose proof never came back stayed at "Sent"
    /// for good. That is what a text to a build 24 tester's contact did, in the
    /// same thread as a photo that would not send — both on a link the hub had
    /// already forgotten, because the socket under it had been replaced. The
    /// link still read `.active`, so nothing retried and nothing said why.
    func linkPacketTimedOut(messageHash: Data, token: UUID) async {
        // A router that has been shut down — an identity replace restarts the
        // node with a new one — must not act on its predecessor's sends.
        guard !isShutdown else { return }
        guard let waiting = awaitingLinkProof[messageHash], waiting.token == token else { return }
        awaitingLinkProof.removeValue(forKey: messageHash)
        returningToQueue[messageHash] = waiting.message
        defer { returningToQueue.removeValue(forKey: messageHash) }

        // Python's receipt is culled on timeout, so a proof arriving after this
        // point is ignored rather than raced against the resend.
        // One sent without a link is still listened for: it has no link to tear
        // down, and may have crossed a slow mesh.
        if waiting.link != nil { await transport?.removeProofCallback(truncatedHash: waiting.proofHash) }

        // Only a message still sitting at "sent" is retried. Delivered means
        // the proof won the race; cancelled or failed means someone else has
        // concluded it, and either way it is not this timer's to reopen.
        // And a message that is no longer stored at all was deleted by the user;
        // re-queueing it would write the row back and send it again.
        guard let stored = try? await database.getMessage(id: messageHash), stored.state == .sent else {
            return
        }

        let hashHex = messageHash.prefix(8).map { String(format: "%02x", $0) }.joined()

        // Python tears the link down here unconditionally. That is right for
        // the case this exists for — a link the hub forgot, which carries
        // nothing at all — and wrong for a healthy LoRa link whose proof is
        // merely queued behind a photo's parts on the radio: closing it fails
        // the photo, which starts again from its first part. Anything heard on
        // the link since this packet left says it is alive, so then only the
        // message is retried.
        let heardSince: Bool
        if let sentAt = waiting.sentAt, let lastIn = await waiting.link?.lastInboundAt {
            heardSince = lastIn > sentAt
        } else {
            heardSince = false
        }
        if waiting.link == nil {
            routerLogger.warning("No delivery proof for \(hashHex, privacy: .public); retrying")
        } else if heardSince {
            routerLogger.warning("No delivery proof for \(hashHex, privacy: .public), but its link is still carrying traffic; retrying the message on it")
        } else {
            routerLogger.warning("No delivery proof for \(hashHex, privacy: .public) and nothing heard on its link; tearing the link down and retrying")
            await waiting.link?.close()
        }

        guard !isCancelled(messageHash) else { return }
        var retry = waiting.message
        retry.state = .outbound
        let plan = await attemptSchedule(towards: retry.destinationHash, pathRequest: false,
                                         floor: Self.PATH_REQUEST_WAIT)
        retry.nextDeliveryAttempt = Date().addingTimeInterval(plan.wait)
        retry.maxDeliveryAttempts = plan.limit
        if let link = waiting.link, !heardSince, let sentAt = waiting.sentAt {
            await leaveDeadLink(link, sentAt: sentAt, retry: &retry)
        }
        // Cancelled during the waits above, or during the write below.
        guard !isCancelled(messageHash) else { return }
        try? await database.updateMessageState(id: messageHash, state: .outbound)
        guard !isCancelled(messageHash) else { return }
        notifyUpdate(retry)
        if !pendingOutbound.contains(where: { $0.hash == messageHash }) {
            pendingOutbound.append(retry)
        }
        kickOutbound()
    }

    /// Someone who closed Hail leaves a link here that takes a message and says
    /// nothing. With a mailbox in reach that counts as an unanswered dial: the
    /// route goes, another is asked for, and the message waits seconds for it.
    private func leaveDeadLink(_ link: Link, sentAt: Date, retry: inout LXMessage) async {
        guard let transport, let dead = await link.attachedInterfaceId,
              await directTimeLeft(for: retry) != nil else { return }
        let peer = retry.destinationHash
        directUntil[retry.hash]? -= Date().timeIntervalSince(sentAt)
        let route = await pathTable?.lookup(destinationHash: peer)
        if let route, route.interfaceId != dead {
            // Another way is known already.
            retry.nextDeliveryAttempt = Date()
            return
        }
        let emitted = route?.latestEmissionTimestamp ?? 0
        let other = await transport.linkNeverAnswered(to: peer, over: dead, emitted: emitted)
        var unanswered = unansweredRoutes[peer] ?? UnansweredRoutes()
        unanswered.tried.insert(dead)
        unanswered.emitted = max(unanswered.emitted, emitted)
        unanswered.nothingElseUp = !other
        unansweredRoutes[peer] = unanswered
        if staleRouteWaits[peer] == nil { staleRouteWaits[peer] = Self.PATH_REQUEST_WAIT }
        requestPath(peer)
        let until = Date().addingTimeInterval(await routeWait(within: directTimeLeft(for: retry)) ?? 0)
        linkBackoff[peer] = until
        retry.nextDeliveryAttempt = until
        retry.awaitingPath = true
    }

    // MARK: - Proof-callback registration helper

    /// Register a delivery-proof callback on `transport` keyed by the
    /// truncated hash of `packet`, then send the encrypted link DATA.
    /// On send failure, remove the callback and rethrow so a stale
    /// entry doesn't sit in `pendingProofCallbacks` forever.
    ///
    /// Mirrors python's
    /// `lxm_packet.send().set_delivery_callback(__mark_delivered)` for
    /// the DIRECT/PACKET branch in `LXMessage.send()`. Without this,
    /// small DIRECT messages stop at `.sent` on the swift sender even
    /// when the receiver has acked, because the proof comes back over
    /// the link as a `.proof` packet whose truncated hash matches
    /// the *outbound* packet — that's what the callback is keyed on.
    ///
    /// Extracted from `sendDirect` so the registration / error-cleanup
    /// path is unit-testable in isolation: a real `sendDirect` test
    /// would have to drive an active link with derived keys to reach
    /// this block, but the logic itself is independent of link state.
    ///
    /// - Parameters:
    ///   - packet: encrypted link DATA packet to send. The packet is
    ///     addressed to the linkId; `transport.sendLinkData` routes
    ///     it to the link's pinned `attached_interface` per python
    ///     `Transport.outbound` (RNS/Transport.py:1122-1130).
    ///   - signingKey: the link peer's signing key; a proof signed with any
    ///     other key is ignored.
    ///   - messageHash: hash of the LXMessage; the proof callback
    ///     calls `handleDeliveryProofReceived(messageHash:)` with
    ///     this so the right outbound message advances to `.delivered`.
    ///   - transport: transport actor to register the callback on
    ///     and send through.
    internal func sendLinkDataWithProofCallback(
        packet: Packet,
        signingKey: Data,
        messageHash: Data,
        transport: ReticulumTransport
    ) async throws {
        let packetTruncatedHash = packet.getTruncatedHash()
        let expectedProof = ExpectedProof(packetHash: packet.getFullHash(), signingKey: signingKey)
        await transport.registerProofCallback(expectedProof) { [weak self] in
            await self?.handleDeliveryProofReceived(messageHash: messageHash)
        }
        do {
            try await transport.sendLinkData(packet: packet)
        } catch {
            await transport.removeProofCallback(truncatedHash: packetTruncatedHash)
            throw error
        }
    }

    /// End a transfer that would take long, once a faster connection to the same
    /// person is up, so that it starts again there.
    ///
    /// A file sent while Hail was in the background goes over Bluetooth, at a few
    /// kilobytes a second. Without this it stayed there for an hour with both
    /// phones open again. It has to start over, since a link can't change
    /// interface, so it moves only once, and only when `isWorthMoving`.
    private func moveToFasterRoute(_ messageHash: Data, on link: Link, sent: Int, of total: Int, since started: Date) async -> Bool {
        let elapsed = Date().timeIntervalSince(started)
        guard elapsed > 5, sent < total, movedTransfers[messageHash] == nil, let transport else { return false }
        let peer = await link.destinationHash
        guard await transport.hasFasterRoute(to: peer, than: link) else { return false }
        let newMtu = await transport.nextHopInterfaceHwMtu(for: peer) ?? 0
        guard Self.isWorthMoving(elapsed: elapsed, sent: sent, of: total,
                                 toLargerParts: newMtu > (await link.mtu)) else { return false }
        movedTransfers[messageHash] = true
        routerLogger.info("Moving a transfer to a faster connection")
        // Its resource fails with it, and the message goes back in the queue.
        await link.close()
        return true
    }

    /// Whether a transfer finishes sooner by starting again on a better connection.
    ///
    /// With over 20 s left, yes. A photo has less than that left on Bluetooth,
    /// and Nearby Wi-Fi sends it whole in a second or two, so 5 s is enough when
    /// the other connection takes larger parts and at least half is still to go.
    /// Without the first condition a send over the internet, which ranks below
    /// Bluetooth and is faster, would move to it. Without the second a large
    /// file would start over near its end.
    static func isWorthMoving(elapsed: TimeInterval, sent: Int, of total: Int, toLargerParts: Bool) -> Bool {
        guard sent > 0 else { return true }
        let left = elapsed / Double(sent) * Double(total - sent)
        return left > 20 || (toLargerParts && left > 5 && sent * 2 <= total)
    }

    /// Poll an outbound resource and report how far it has got.
    ///
    /// Ends on its own when the resource stops transferring, so nothing has to
    /// remember to cancel it: a completed, failed or abandoned transfer leaves
    /// `state` somewhere other than `.transferring` and the loop returns.
    ///
    /// ## Cadence
    ///
    /// This was half a second, on the reasoning that parts land slowly on the
    /// bearers where a bar is worth having. That reasoning was about the DATA
    /// and the complaint is about the FEEL: at 500 ms a bar visibly steps, and
    /// stepping is the thing that reads as somebody else's progress bar rather
    /// than the system's.
    ///
    /// So: an eighth of a second while parts are moving, which is faster than a
    /// person can see individual updates, and a slow tick once a transfer has
    /// gone quiet. The slow tick is not a compromise on responsiveness — the
    /// interval drops back to fast on the very next movement — it is there
    /// because the transfers that take longest are the ones on LoRa, where
    /// waking eight times a second for minutes to observe a number that has not
    /// changed is battery spent on nothing.
    ///
    /// The other half of feeling native is not here at all. Polling rate only
    /// decides how soon a change is NOTICED; what stops the bar stepping is
    /// animating between values, which is done where the bar is drawn.
    /// Poll interval while a transfer is actually moving.
    ///
    /// An eighth of a second. Fast enough that the bar's motion is limited by
    /// the animation rather than by when the number was read, which is the
    /// difference between a bar that glides and one that steps.
    static let progressPollActive: Duration = .milliseconds(125)

    /// Poll interval once a transfer has gone quiet, and the reason this is not
    /// simply the fast interval everywhere: a LoRa transfer can sit for minutes
    /// between parts, and eight wake-ups a second through that is real battery
    /// on the bearer least able to spare it.
    static let progressPollIdle: Duration = .milliseconds(750)

    /// How many quiet polls before backing off — two seconds at the fast rate.
    static let quietPollsBeforeBackoff = 16

    func startOutboundProgressReporting(for resource: Resource,
                                        on link: Link,
                                        messageHash: Data,
                                        totalParts: Int) {
        guard totalParts > 1 else { return }
        Task { [weak self] in
            var lastReported = -1
            var lastPolled = -1
            var quietPolls = 0
            var started = Date()
            while !Task.isCancelled {
                // The chain first, the head second.
                //
                // `sendResource` returns segment ONE of a split transfer, and a
                // payload over MAX_EFFICIENT_SIZE (1 MB) is split — which a
                // photo routinely is. Polling the head alone would fill the bar
                // when the first megabyte was gone and then stop, so a 3 MB
                // send would read as finished with two thirds still to go.
                //
                // Scaling by segment keeps one honest 0…1 across the whole
                // transfer: completed segments, plus how far the current one
                // has got, over the total. The last segment is smaller than the
                // rest, so the final stretch moves faster than the others —
                // which is the truth, not an artefact.
                let sent: Int
                let total: Int
                if let chain = await link.outboundSegmentProgress(head: resource), chain.numParts > 0 {
                    let perSegment = chain.numParts
                    sent = (chain.segmentIndex - 1) * perSegment + chain.partsSent
                    total = perSegment * chain.totalSegments
                } else {
                    sent = await resource.partsSent
                    total = totalParts
                }

                if sent != lastReported {
                    lastReported = sent
                    let wrapper = await self?.delegateWrapper
                    await MainActor.run { [weak self] in
                        guard let self else { return }
                        wrapper?.delegate?.router(self,
                                                  didAdvanceOutbound: messageHash,
                                                  partsSent: sent,
                                                  totalParts: total)
                    }
                }

                // The head stands for the whole transfer and is not concluded
                // until the final segment is proven, so its state is still the
                // right thing to end on.
                let state = await resource.state
                // Another transfer has the link. Its time starts with its turn.
                if state == .queued { started = Date() }
                guard state == .queued || state == .transferring || state == .advertised || state == .awaitingProof else { return }

                if state == .transferring, await self?.moveToFasterRoute(
                    messageHash, on: link, sent: sent, of: total, since: started) == true { return }

                if sent != lastPolled {
                    lastPolled = sent
                    quietPolls = 0
                } else {
                    quietPolls += 1
                }
                // Two seconds of no movement before backing off, so an ordinary
                // gap between parts never slows the bar down.
                let interval = quietPolls >= Self.quietPollsBeforeBackoff
                    ? Self.progressPollIdle
                    : Self.progressPollActive
                try? await Task.sleep(for: interval)
            }
        }
    }
}


// MARK: - Delivery Errors

extension LXMFError {
    /// Transport not available for sending
    public static let transportNotAvailable = LXMFError.linkFailed("Transport not available")

    /// Destination not found in path table
    public static let destinationNotFound = LXMFError.noPath

}
