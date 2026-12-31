// Copyright (c) 2026 Torlando Tech LLC.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  LXMRouter+Destinations.swift
//  LXMFSwift
//
//  LXMF destination registration and delivery packet handling.
//  Registers destinations with transport to receive inbound LXMF messages.
//
//  Reference: LXMF/LXMRouter.py lines 1714-1799 (lxmf_delivery)
//

import Foundation
import ReticulumSwift
import os.log

private let routerLogger = Logger(subsystem: "net.reticulum.lxmf", category: "LXMRouter")

// MARK: - LXMF Resource Handler

/// Resource callback handler for LXMF direct delivery over links.
///
/// When a resource transfer completes on an LXMF delivery link, the
/// assembled data is delivered to the router, and proven once it is saved.
///
/// Reference: Python LXMF/LXMRouter.py delivery_resource_concluded()
final class LXMFResourceHandler: ResourceCallbacks, @unchecked Sendable {
    private let router: LXMRouter

    init(router: LXMRouter) {
        self.router = router
    }

    /// Delivers the message before the transfer is proven, so that the proof
    /// says it was saved. Python delivers in `delivery_resource_concluded`,
    /// after the proof.
    func resourceAssembled(_ resource: Resource) async -> Bool {
        // Only a resource that completed is a message. A failed or cancelled
        // one may still hold partly assembled bytes. Upstream LXMF-swift
        // 917af5a.
        guard await resource.state == .complete else {
            routerLogger.warning("Resource assembled without completing; not delivering")
            return false
        }
        // Get assembled data from the completed resource
        guard let data = await resource.assembledData else {
            routerLogger.warning("Resource assembled but no data available")
            return false
        }

        routerLogger.info("Resource transfer complete, delivering \(data.count) bytes to LXMF")
        // Resource transfers always travel over an established link, so this is
        // unambiguously a DIRECT delivery. Python: delivery_resource_concluded()
        // calls lxmf_delivery(..., method=LXMessage.DIRECT). LXMRouter.py:1878.
        //
        // A resource has no single packet to read an interface off, so the
        // link it ran over stands in: every part arrived on the interface the
        // link is attached to. Hail patch; before it, every photo arrived
        // with no interface at all.
        let interface: String?
        if let link = await resource.link {
            interface = await link.attachedInterfaceId
        } else {
            interface = nil
        }
        let outcome = await router.receiveDelivery(
            data,
            physicalStats: interface.map { PhysicalStats(receivingInterface: $0) },
            method: .direct
        )
        routerLogger.info("Resource delivery: \(String(describing: outcome))")
        return await router.confirms(outcome, of: data)
    }
}

extension LXMRouter {

    // MARK: - Inbound size limit

    /// The largest message taken over a direct link. Python's default is 1 MB
    /// (`DELIVERY_LIMIT`); this is higher because a photo or video too big for
    /// a mailbox is sent directly. Only an incoming transfer is held to it: a
    /// mailbox sync states its own limit (`deliveryPerTransferLimitKB`).
    public static let maxDeliveryBytes = 100_000_000

    /// Room for messages still arriving, for the whole process. Every router
    /// uses the same one, so several identities don't multiply it.
    ///
    /// The background number is lower because iOS closes the biggest apps
    /// first when a phone runs short of memory.
    public static let sharedInboundTransferBudget = InboundTransferBudget(
        maxTransferBytes: maxDeliveryBytes,
        maxTotalBytes: maxDeliveryBytes * 2,
        maxBackgroundBytes: maxDeliveryBytes / 2)

    // MARK: - Delivery Destinations

    /// Register a destination to receive LXMF messages.
    ///
    /// When a packet is received for this destination, it will be routed to
    /// the router's lxmfDelivery handler for unpacking and processing.
    ///
    /// Also registers a link callback so that inbound links to this destination
    /// are configured for resource transfer (needed for large messages).
    ///
    /// Reference: Python LXMF/LXMRouter.py delivery_link_established()
    ///
    /// - Parameters:
    ///   - destination: Destination to register for LXMF delivery
    ///   - stampCost: Optional stamp cost to enforce (nil = no stamping required)
    public func registerDeliveryDestination(_ destination: Destination, stampCost: Int? = nil) async throws {
        let destHex = destination.hash.prefix(8).map { String(format: "%02x", $0) }.joined()
        routerLogger.info("registerDeliveryDestination: destHash=\(destHex)")

        // Store destination and optional stamp cost
        deliveryDestinations[destination.hash] = (destination, stampCost)
        routerLogger.debug("Stored in deliveryDestinations, count=\(self.deliveryDestinations.count)")

        // Register destination with transport if available
        guard let transport = transport else {
            routerLogger.error("Transport not available for delivery registration")
            throw LXMFError.transportNotAvailable
        }

        // `deliveryPacket` sends the proof, once the message is saved.
        await transport.setOwnerSendsProofs(for: destination.hash)
        await transport.registerDestination(destination)
        routerLogger.info("Registered destination with transport")

        // Register callback to receive packets for this destination
        // IMPORTANT: Use registerAsync to ensure callback is registered before returning
        let callbackManager = await transport.getCallbackManager()
        routerLogger.debug("Got callbackManager, registering callback for \(destHex)")
        await callbackManager.registerAsync(destinationHash: destination.hash) { [weak self] (data: Data, packet: Packet) in
            routerLogger.info("Delivery callback invoked for dest=\(destHex), dataLen=\(data.count)")
            guard let self = self else {
                routerLogger.error("Router deallocated in delivery callback")
                return
            }
            Task {
                await self.deliveryPacket(data, packet)
            }
        }
        routerLogger.debug("Callback registered successfully")

        // Register link callback for resource-based direct delivery
        // When a remote peer establishes a link to our delivery destination,
        // we need to accept resources (large LXMF messages sent via Resource transfer).
        // Reference: Python LXMF/LXMRouter.py delivery_link_established() lines 1847-1852
        let resourceHandler = LXMFResourceHandler(router: self)
        let budget = inboundTransferBudget
        await transport.registerDestinationLinkCallback(for: destination.hash) { [resourceHandler] (link: Link) async in
            routerLogger.info("Inbound link established, configuring resource handling")
            // Before the strategy that accepts: Python refuses an oversize
            // delivery by its advertised size (LXMRouter.py
            // `delivery_resource_advertised`).
            await link.setInboundTransferBudget(budget)
            await link.setResourceStrategy(.acceptAll)
            await link.setResourceCallbacks(resourceHandler)
            routerLogger.debug("Resource strategy=acceptAll, callbacks set")
        }
        routerLogger.debug("Link callback registered for resource handling")
    }

    /// Handle delivery packet received for LXMF destination.
    ///
    /// This is called when a packet arrives for a registered LXMF destination.
    /// The delivery proof is sent LAST, and not at all for a message that could
    /// not be saved, so that its sender tries again. Nor for one from somebody
    /// blocked, or one dropped for want of a stamp: a proof reads as Delivered.
    /// Anything else refused for good is still proven: the packet arrived, and
    /// sending it again changes nothing.
    ///
    /// Python proves first (LXMF/LXMRouter.py delivery_packet() lines 1817-1818).
    /// See port-deviations.md.
    ///
    /// - Parameters:
    ///   - data: Packet data
    ///   - packet: Parsed packet header and metadata
    public func deliveryPacket(_ data: Data, _ packet: Packet) async {
        let destHex = packet.destination.prefix(8).map { String(format: "%02x", $0) }.joined()
        routerLogger.info("deliveryPacket: destType=\(String(describing: packet.header.destinationType)), destHash=\(destHex), dataLen=\(data.count)")

        // STEP 1: Reconstruct full LXMF data based on packet type and classify the
        // delivery method. Mirrors Python LXMRouter.delivery_packet() lines 1820-1828:
        //   if packet.destination_type != RNS.Destination.LINK: method = OPPORTUNISTIC
        //   else:                                                method = DIRECT
        var lxmfData = Data()
        let method: LXDeliveryMethod

        if packet.header.destinationType != .link {
            // Opportunistic: data is missing destination hash prefix
            // Prepend destination hash from packet
            lxmfData.append(packet.destination)
            lxmfData.append(data)
            method = .opportunistic
            routerLogger.debug("Opportunistic: prepended destHash, lxmfData len=\(lxmfData.count)")
        } else {
            // Direct over link: data is complete LXMF message (small, fits in a single
            // link DATA packet — large messages take the resource path which is handled
            // by LXMFResourceHandler.resourceConcluded above).
            lxmfData = data
            method = .direct
            routerLogger.debug("Link delivery: using data as-is, lxmfData len=\(lxmfData.count)")
        }

        // STEP 2: Route to delivery handler for unpacking and validation
        // What the radio measured for this packet, where the connection it
        // came in on takes readings; absent otherwise. Python does the same in
        // `delivery_packet` (`get_packet_rssi`/`_snr`/`_q` by packet hash).
        let radio = await transport?.radioStats(forPacketHash: packet.getFullHash())
        // The header count is what the last transport node wrote: 0 from a
        // neighbour, one more per node that forwarded it. This stack does not
        // increment on receipt (Python does, `packet.hops += 1`), so the +1
        // here gives the path table's convention, where 1 means direct.
        let stats = PhysicalStats(rssi: radio?.rssi, snr: radio?.snr, q: radio?.quality,
                                  receivingInterface: packet.receivingInterface,
                                  hops: Int(packet.header.hopCount) + 1)
        routerLogger.info("Delivering \(lxmfData.count) bytes, method=\(String(describing: method)), interface=\(packet.receivingInterface ?? "nil")")
        let outcome = await receiveDelivery(lxmfData, physicalStats: stats, method: method)
        routerLogger.info("Packet delivery: \(String(describing: outcome))")

        // STEP 3: Confirm it, by signing the packet's hash
        // Reference: Python Packet.prove() -> Identity.prove()
        guard confirms(outcome, of: lxmfData) else { return }
        await sendDeliveryProof(for: packet)
    }

    /// Send a delivery proof for a received packet.
    ///
    /// The proof is a PROOF packet containing:
    /// - Destination: Truncated hash of received packet (16 bytes)
    /// - Data: Ed25519 signature of the full packet hash (64 bytes)
    ///
    /// This proves to the sender that we received their packet.
    /// The proof is routed back using the packet hash as destination,
    /// which transport nodes can match to pending deliveries.
    ///
    /// Reference: Python RNS Identity.prove() lines 807-818
    ///
    /// - Parameter packet: The received packet to prove
    private func sendDeliveryProof(for packet: Packet) async {
        guard let transport = transport else {
            routerLogger.error("Cannot send proof: transport not available")
            return
        }

        // Link-delivered packets (DIRECT) need a link-context proof
        // (explicit format: 32-byte hash + 64-byte signature, addressed
        // to the link, signed with the link's signing key). The
        // standalone SINGLE-implicit proof we emit for OPPORTUNISTIC
        // would be silently rejected by python's
        // PacketReceipt.validate_link_proof (which requires explicit
        // format and validates against the link's peer_sig_pub), so
        // DIRECT outbound state would never advance to `delivered`
        // even though the message arrived.
        if packet.header.destinationType == .link,
           let link = await transport.getLink(linkId: packet.destination) {
            do {
                try await link.provePacket(packet)
                let hashHex = packet.getFullHash().prefix(8).map { String(format: "%02x", $0) }.joined()
                routerLogger.info("Link delivery proof sent for packet \(hashHex)")
            } catch {
                routerLogger.error("Failed to send link delivery proof: \(error)")
            }
            return
        }

        // Compute packet hash (used as proof destination and signature input)
        let packetHash = packet.getFullHash()
        let proofDestination = packet.getTruncatedHash()

        let hashHex = packetHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        let destHex = proofDestination.prefix(8).map { String(format: "%02x", $0) }.joined()
        routerLogger.info("Generating proof: packetHash=\(hashHex), proofDest=\(destHex)")

        // Sign the packet hash with our identity
        let signature: Data
        do {
            signature = try identity.sign(packetHash)
            let sigHex = signature.prefix(8).map { String(format: "%02x", $0) }.joined()
            routerLogger.debug("Signed with identity, signature[0:8]=\(sigHex)")
        } catch {
            routerLogger.error("Failed to sign packet hash: \(error)")
            return
        }

        // Create PROOF packet
        // Reference: Python Packet.py PROOF type = 0x03
        // Header: HEADER_1, destinationType=SINGLE, packetType=PROOF
        let proofHeader = PacketHeader(
            headerType: .header1,
            hasContext: false,
            hasIFAC: false,
            transportType: .broadcast,
            destinationType: .single,
            packetType: .proof,
            hopCount: 0
        )

        let proofPacket = Packet(
            header: proofHeader,
            destination: proofDestination,
            transportAddress: nil,
            context: 0x00,  // NONE context
            data: signature  // 64-byte Ed25519 signature (implicit proof mode)
        )

        // Send proof via transport
        do {
            try await transport.send(packet: proofPacket)
            routerLogger.info("Delivery proof sent successfully to \(destHex)")
        } catch {
            routerLogger.error("Failed to send delivery proof: \(error)")
        }
    }

    // MARK: - Announce Handling

    /// Handle received announce to cache stamp cost.
    ///
    /// When an announce is received, extract any LXMF stamp cost from the
    /// app_data field and cache it for future outbound messages.
    ///
    /// - Parameter announce: Parsed announce packet
    public func handleAnnounce(_ announce: ParsedAnnounce) {
        // Cache stamp cost from announce app_data if present
        if let appData = announce.appData {
            cacheStampCost(fromAppData: appData, for: announce.destinationHash)
        }
    }

    /// Cache a peer's announced stamp cost, from the app data alone.
    ///
    /// The app is what hears announces — `NodeService` runs the announce pump —
    /// and it has the destination hash and the app data, not a `ParsedAnnounce`
    /// it could rebuild without inventing the fields it does not have. This is
    /// the seam that was missing: `handleAnnounce` was public and called by
    /// nothing, so `outboundStampCosts` stayed empty for the life of the
    /// process and every message went out unstamped.
    public func cacheStampCost(fromAppData appData: Data, for destination: Data) {
        guard let cost = parseStampCostFromAppData(appData) else {
            // An announce with no cost means they charge nothing now. Python
            // stores None on every announce; leaving the old cost here kept
            // stamping for a peer who had stopped asking, and, now that costs
            // are saved and capped, could refuse every message to someone who
            // once asked for more than the ceiling.
            if outboundStampCosts.removeValue(forKey: destination) != nil { scheduleStampCostSave() }
            return
        }
        // Nothing to do, and nothing to write, when the same cost was heard
        // within the day.
        let now = Date()
        if let (heard, known) = outboundStampCosts[destination], known == cost,
           now.timeIntervalSince(heard) < Self.STAMP_COST_REFRESH { return }
        outboundStampCosts[destination] = (now, cost)
        // This runs for every announce heard, from anyone: the table is held
        // to its limit here, and the file is written once for a burst.
        outboundStampCosts = Self.trimmedStampCosts(outboundStampCosts, now: now)
        scheduleStampCostSave()
    }

    /// Take in costs another identity on this device has heard. The newer
    /// reading of each wins.
    public func adoptStampCosts(_ costs: [Data: (Date, Double)]) {
        outboundStampCosts = Self.trimmedStampCosts(outboundStampCosts.merging(costs) { $0.0 >= $1.0 ? $0 : $1 })
        scheduleStampCostSave()
    }

    /// Parse a peer's required stamp cost out of its announce.
    ///
    /// Python: `LXMF.stamp_cost_from_app_data` (LXMF.py:174-185). Two announce
    /// formats exist and only the newer one carries a cost:
    ///
    ///  * **0.5.0+** — app_data is a msgpack *array* whose element [1] is the
    ///    cost. Recognised by its first byte being a fixarray (`0x90...0x9f`)
    ///    or `0xdc` (array 16), which is the same sniff Python does rather than
    ///    a full decode-and-hope.
    ///  * **Original** — app_data is the display name as bare bytes. No cost,
    ///    and reading one out of it would be reading a name as a number.
    ///
    /// This returned nil unconditionally with a TODO, so a peer demanding a
    /// stamp was indistinguishable from one that does not — and Hail's
    /// messages to it would be dropped on arrival with nothing on this side
    /// explaining why.
    func parseStampCostFromAppData(_ appData: Data) -> Double? {
        guard let first = appData.first else { return nil }
        let isNewFormat = (first >= 0x90 && first <= 0x9F) || first == 0xDC
        guard isNewFormat else { return nil }

        guard let value = try? unpackLXMF(appData),
              case .array(let elements) = value,
              elements.count >= 2 else { return nil }

        // A propagation-node announce is not a delivery announce, and element
        // [1] means something different in each.
        //
        // Python calls `stamp_cost_from_app_data` only for delivery announces
        // and validates propagation ones separately through
        // `pn_announce_data_is_valid`. Hail's announce pump has no aspect to
        // filter on — it calls `cacheStampCost` for every announce it hears —
        // so the shape has to be refused here instead.
        //
        // It matters because element [1] of a propagation announce is the
        // *timebase*: `PropagationNodeService.announceAppData` packs
        // `.uint(UInt64(now.timeIntervalSince1970))` there. Read as a cost that
        // is about 1.79 billion, and one message addressed to that node then
        // asks `LXStamper` for a stamp with 1.79 billion leading zero bits.
        guard !Self.looksLikePropagationAnnounce(elements) else { return nil }

        // LXMF 1.3 announces `[name, ceil(cost), functionality, cost]`: element
        // [3], when it is a number, is the real (possibly fractional) cost and
        // wins over the rounded-up [1] (LXMF.py `stamp_cost_from_app_data`).
        let parsed: Double
        if elements.count > 3, let real = Self.number(elements[3]) { parsed = real }
        else if let whole = Self.number(elements[1]) { parsed = whole }
        else { return nil }

        // The bound Python states and this port had dropped.
        //
        // `LXMRouter.set_inbound_stamp_cost` accepts a cost only when
        // `1 <= stamp_cost < 255` and returns False otherwise. That upper limit
        // is not arbitrary: a stamp is a SHA-256 digest, so at most 256 leading
        // zero bits exist and a cost of 256 or more can never be satisfied by
        // any input. Without this, `generateStampParallel`'s `while !found`
        // loop is provably non-terminating — on every core, on the cooperative
        // pool, starving the announce pump and the interface read loops with it.
        //
        // A cost this side of the bound but still large is merely expensive,
        // which is the peer's prerogative to ask and `handleOutbound`'s caller
        // to wear.
        return Self.acceptedStampCost(parsed)
    }

    /// A msgpack number of any width as a Double; nil for anything else.
    static func number(_ value: LXMFMessagePackValue) -> Double? {
        switch value {
        case .uint(let v): return Double(v)
        case .int(let v): return Double(v)
        case .float(let v): return v.isFinite ? Double(v) : nil
        case .double(let v): return v.isFinite ? v : nil
        default: return nil
        }
    }

    /// A learned cost as it is kept: above 0 and below 255 (beyond 255 no stamp
    /// can exist), quantised to 1/256 as RNS 1.6 does (`quantize_cost`). Costs
    /// above `Stamps.costCap` are kept as heard, so the ceiling refuses them
    /// with the peer's own number rather than a clamped one.
    static func acceptedStampCost(_ cost: Double) -> Double? {
        guard cost.isFinite, cost > 0, cost < 255 else { return nil }
        let kept = cost <= Stamps.costCap ? Stamps.quantizeCost(cost) : cost
        return kept > 0 ? kept : nil
    }

    /// Whether these elements are a propagation-node announce rather than a
    /// delivery one.
    ///
    /// Mirrors `LXMF.pn_announce_data_is_valid` (LXMF.py) on the fields that
    /// distinguish the two shapes: a propagation announce carries at least
    /// seven elements, a bool at [2] saying whether it is a propagation node,
    /// and the stamp costs as a *list* at [5]. A delivery announce has its
    /// feature flags at [2] and nothing at [5].
    static func looksLikePropagationAnnounce(_ elements: [LXMFMessagePackValue]) -> Bool {
        guard elements.count >= 7 else { return false }
        guard case .bool = elements[2] else { return false }
        guard case .array = elements[5] else { return false }
        return true
    }
}
