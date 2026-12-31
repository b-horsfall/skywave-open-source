// Copyright (c) 2026 Torlando Tech LLC.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  LXMRouter.swift
//  LXMFSwift
//
//  LXMF message router with in-memory queues, outbound processing, and delivery callbacks.
//  Matches Python LXMF LXMRouter pattern for message routing and delivery.
//
//  Reference: LXMF/LXMRouter.py
//  - handleOutbound: lines 1627-1672
//  - lxmfDelivery: lines 1714-1799
//  - processOutbound: lines 2496-2700
//

import Foundation
import CryptoKit
import ReticulumSwift
import os.log

private let routerLogger = Logger(subsystem: "net.reticulum.lxmf", category: "LXMRouter")

/// LXMF message router actor.
///
/// Manages outbound message queues, processes delivery attempts, handles incoming messages,
/// and invokes delegate callbacks. Uses in-memory arrays as primary queue with database persistence.
///
/// Queue pattern (from research):
/// - In-memory arrays (pendingOutbound, failedOutbound) are PRIMARY
/// - Database provides persistence across restarts
/// - Load from database on startup
/// - Persist changes async (non-blocking)
public actor LXMRouter {

    // MARK: - Constants

    /// Maximum delivery attempts before moving to failed queue
    public static let MAX_DELIVERY_ATTEMPTS = 8

    /// Maximum delivery attempts without path before requesting path
    public static let MAX_PATHLESS_TRIES = 4

    /// Time to wait after requesting path before next attempt
    public static let PATH_REQUEST_WAIT: TimeInterval = 15

    /// How long a message that may use the mailbox waits for a newer route
    /// when its dial went unanswered and nothing else is connected.
    public static let NEWER_ROUTE_WAIT: TimeInterval = 5

    /// How long a direct message with a mailbox in reach looks for a way to its
    /// recipient, from the first try. After that it is the mailbox's.
    public static let DIRECT_TIME: TimeInterval = 10

    /// The longest one unanswered dial may take out of that, for a recipient
    /// near by or beside the server. A link that comes up at all takes about a
    /// second there.
    public static let QUICK_DIAL: TimeInterval = 5

    /// Floor on the wait between two delivery attempts. Python
    /// `LXMRouter.DELIVERY_RETRY_WAIT` (LXMRouter.py:34); here it is only the
    /// threshold above which a medium counts as slow in `scheduleAttempt`,
    /// because this port's own backoff is already longer.
    public static let DELIVERY_RETRY_WAIT: TimeInterval = 10

    /// How long a path request for one destination is not repeated while a
    /// slow interface is online. LXMF 1.2.0 (LXMRouter.py:36).
    public static let PATH_REQUEST_DEBOUNCE: TimeInterval = 60

    /// Below this many bits per second an online interface makes the whole
    /// node "slow" for path-request purposes. LXMF 1.2.0 (LXMRouter.py:37).
    public static let SLOW_INTERFACE_BITRATE: Double = 2000

    /// Interval between outbound processing cycles
    public static let PROCESSING_INTERVAL: TimeInterval = 1

    /// Duplicate detection cache expiry (1 hour)
    /// How long a delivered message is remembered, so a re-delivery is
    /// recognised rather than shown again as new.
    ///
    /// Python: `MESSAGE_EXPIRY * 6.0`, where `MESSAGE_EXPIRY = 30*24*60*60`
    /// (LXMRouter.py:38, and the sweep in `clean_transient_id_caches` at
    /// :1005-1025) — 180 days. This was one hour, which on a delay-tolerant
    /// network is not a duplicate window at all: a propagation node holding a
    /// message for a day and offering it again on the next sync was offering
    /// something this router had forgotten.
    public static let DUPLICATE_CACHE_EXPIRY: TimeInterval = 30 * 24 * 60 * 60 * 6

    /// Maximum age (seconds) for pending outbound messages before marking as failed.
    /// Prevents crash loops from stuck messages that can never be delivered.
    /// Set high (24h) to avoid prematurely failing messages on slow mesh networks.
    public static let MAX_OUTBOUND_AGE: TimeInterval = 86400  // 24 hours

    /// The age limit this router applies, `MAX_OUTBOUND_AGE` unless a caller
    /// shortened it. Hail patch (Hail #193): lets a debug build reach
    /// Not Delivered in minutes on a device instead of a day.
    private(set) var maxOutboundAge: TimeInterval = MAX_OUTBOUND_AGE

    /// Set the outbound age limit. Clamped to at least 30 s.
    public func setMaxOutboundAge(_ seconds: TimeInterval) {
        maxOutboundAge = max(30, seconds)
    }

    /// When a message was last sent again by hand. Its own timestamp is part
    /// of what was signed and stays, so without this a text older than the
    /// limit failed the moment Try Again queued it.
    private var resentAt: [Data: Date] = [:]

    /// How long a message has been trying to get out.
    private func outboundAge(_ message: LXMessage, now: Date = Date()) -> TimeInterval {
        let written = now.timeIntervalSince1970 - message.timestamp
        guard let resent = resentAt[message.hash] else { return written }
        return min(written, now.timeIntervalSince(resent))
    }

    // MARK: - Properties

    /// Local identity for signing outbound messages
    public let identity: Identity

    /// Database for message persistence
    internal let database: LXMFDatabase

    /// In-memory pending outbound queue (PRIMARY).
    /// `internal` (not `private`) so cross-file extensions in this module
    /// can read/mutate it — specifically `LXMRouter+Propagation.swift`'s
    /// `handlePropagationSignalingPacket` needs to flip the most recent
    /// in-flight propagated message to `.rejected` when the propagation
    /// node sends `LXMPeer.ERROR_INVALID_STAMP` over the link's packet
    /// callback.
    internal var pendingOutbound: [LXMessage] = []

    /// In-memory failed outbound queue
    private var failedOutbound: [LXMessage] = []

    // MARK: Waiting without spending attempts (port deviation; see port-deviations.md)

    /// False while the node has nothing online to carry a message. Pending
    /// messages are then neither attempted nor counted.
    private var carrierAvailable: Bool
    /// Messages already reported as waiting for a connection, so each says so once.
    private var carrierWaitReported: Set<Data> = []
    /// The last wait between path requests for a message with no path, by hash.
    private var pathWaits: [Data: TimeInterval] = [:]

    /// Messages for the mailbox that first give their recipient a moment to
    /// be found. See `handleOutbound(_:lookingFor:)`.
    private var recipientLooks: Set<Data> = []
    /// Messages last reported as waiting, so leaving the wait is reported too.
    private var reportedWaiting: Set<Data> = []
    public static let WAITING_FOR_CONNECTION = "waiting for a connection"
    public static let WAITING_FOR_ROUTE = "waiting for a route"
    public static let WAITING_FOR_MAILBOX = "waiting for a route to the mailbox"
    /// Since when requests for the mailbox's path have gone unanswered.
    private var mailboxSilentSince: Date?
    public static let HANDED_TO_PROPAGATION = "no direct route, handed to the propagation node"
    /// Reported when a message that was waiting is about to be tried.
    public static let ATTEMPT_STARTED = "attempt started"
    /// Ceiling on the doubling wait between path requests for one message.
    public static let MAX_PATH_REQUEST_WAIT: TimeInterval = 600
    /// The last wait after an offer the recipient didn't answer, by message.
    /// Kept while the message is out of the queue being offered again.
    private(set) var offerWaits: [Data: TimeInterval] = [:]
    /// How long a message handed to the mailbox after a failed direct try keeps
    /// from going direct again, by message, doubling with each failure. Only a
    /// mailbox with no path sends it back (#387). Kept while the message is out
    /// of the queue being sent.
    private(set) var directRests: [Data: (wait: TimeInterval, until: Date)] = [:]
    public static let WAITING_FOR_ANSWER = "connected, but the other device isn't taking it yet"
    /// Ceiling on that wait. Shorter than for a path: the recipient is there,
    /// and may only need to open the app.
    public static let MAX_OFFER_WAIT: TimeInterval = 300

    /// Tell the router whether anything is online to carry a message.
    public func setCarrierAvailable(_ available: Bool) {
        guard available != carrierAvailable else { return }
        carrierAvailable = available
        carrierWaitReported.removeAll()
    }

    /// A connection came up, the first or another one: a new chance of a path.
    /// Every message waiting for one asks again at the next pass, which the
    /// one-second pump runs while anything is pending.
    public func connectionCameUp() {
        pathWaits.removeAll()
        for i in pendingOutbound.indices
        where pendingOutbound[i].awaitingPath || staleRouteWaits[pendingOutbound[i].destinationHash] != nil
            || refusedByConnection.contains(pendingOutbound[i].hash)
            || offerWaits[pendingOutbound[i].hash] != nil {
            pendingOutbound[i].nextDeliveryAttempt = nil
        }
        staleRouteWaits.removeAll()
        unansweredRoutes.removeAll()
        linkBackoff.removeAll()
        refusedByConnection.removeAll()
        offerWaits.removeAll()
        mailboxSilentSince = nil
        // One try over the new connection, and then the wait goes on growing:
        // a nearby link that comes and goes would otherwise restart it for good.
        for hash in directRests.keys { directRests[hash]?.until = .distantPast }
    }

    /// Something this router sent to `destination` arrived: it is reachable now.
    /// Every message still queued to it is due at the next pass, and the
    /// backoffs that held it are dropped.
    func peerProvedReachable(_ destination: Data) {
        linkBackoff.removeValue(forKey: destination)
        staleRouteWaits.removeValue(forKey: destination)
        unansweredRoutes.removeValue(forKey: destination)
        var woke = false
        for i in pendingOutbound.indices where pendingOutbound[i].destinationHash == destination {
            pathWaits.removeValue(forKey: pendingOutbound[i].hash)
            directRests.removeValue(forKey: pendingOutbound[i].hash)
            if pendingOutbound[i].nextDeliveryAttempt != nil {
                pendingOutbound[i].nextDeliveryAttempt = nil
                woke = true
            }
        }
        if woke { kickOutbound() }
    }

    /// Queue a stored outbound message again, unchanged: same hash, timestamp
    /// and signed bytes, so a recipient that already took it drops the copy
    /// (Python `lxmf_delivery` → `has_message`; here the duplicate check in
    /// `lxmfDelivery`). Nothing new goes on the wire. Refused while it is still
    /// queued or a transfer of it is under way. One waiting on a link proof may
    /// go again, which is what Leave in Mailbox is for.
    @discardableResult
    public func resend(_ hash: Data, method: LXDeliveryMethod) async -> Bool {
        guard !pendingOutbound.contains(where: { $0.hash == hash }),
              !pendingResourceDeliveries.values.contains(hash),
              !pendingPropagationSends.contains(hash),
              var message = try? await database.getMessage(id: hash),
              !message.incoming, message.state != .delivered else { return false }
        cancelledHashes.removeAll { $0 == hash }
        message.method = method
        message.state = .outbound
        message.deliveryAttempts = 0
        message.nextDeliveryAttempt = nil
        let now = Date()
        resentAt = resentAt.filter { now.timeIntervalSince($0.value) <= maxOutboundAge }
        resentAt[hash] = now
        pendingOutbound.append(message)
        try? await database.updateMessageState(id: hash, state: .outbound)
        notifyUpdate(message)
        kickOutbound()
        return true
    }

    /// Stop pending messages from being sent: the next pass removes them
    /// without trying them. One already on its way cannot be recalled.
    public func cancelPending(_ hash: Data) async { await cancelPending { $0.hash == hash } }
    /// One-to-one messages to someone. A group's copy to the same person
    /// belongs to the group, not to the conversation with them.
    public func cancelPending(to destination: Data) async {
        await cancelPending { $0.destinationHash == destination && !$0.isGroupMessage }
    }

    /// Also covers a message that has left the queue but is still in flight
    /// (a resource transfer or a delivery proof outstanding), which could
    /// otherwise be re-queued; and writes `.cancelled` to each one's row, so a
    /// relaunch does not restore it. The write is an UPDATE: a row the app has
    /// already deleted stays deleted.
    public func cancelPending(where matches: @Sendable (LXMessage) -> Bool) async {
        var hashes: [Data] = []
        // Recorded before the first `await` below: a pass suspended in a send
        // checks `isCancelled`, so the hash must be in the set the moment the
        // state changes, not after the in-flight lookup.
        for i in pendingOutbound.indices where matches(pendingOutbound[i]) {
            pendingOutbound[i].state = .cancelled
            hashes.append(pendingOutbound[i].hash)
            if !cancelledHashes.contains(pendingOutbound[i].hash) { cancelledHashes.append(pendingOutbound[i].hash) }
        }
        let queued = Set(pendingOutbound.map(\.hash))
        for hash in inFlightHashes where !queued.contains(hash) {
            var message = awaitingLinkProof[hash]?.message ?? returningToQueue[hash]
            if message == nil { message = try? await database.getMessage(id: hash) }
            if let message, matches(message) { hashes.append(hash) }
        }
        for hash in hashes where !cancelledHashes.contains(hash) { cancelledHashes.append(hash) }
        trimCancelled()
        for hash in hashes { try? await database.updateMessageState(id: hash, state: .cancelled) }
    }

    /// Messages that have left the queue and may still come back to it or
    /// write their row: a delivery proof or a resource transfer is outstanding.
    var inFlightHashes: Set<Data> {
        Set(awaitingLinkProof.keys).union(returningToQueue.keys)
            .union(pendingResourceDeliveries.values).union(pendingPropagationSends)
    }

    /// Forget the oldest cancels past the bound, but never one still queued or
    /// in flight: that is exactly the one a late write would bring back.
    private func trimCancelled() {
        guard cancelledHashes.count > Self.CANCELLED_MEMORY else { return }
        let live = Set(pendingOutbound.map(\.hash)).union(inFlightHashes)
        while cancelledHashes.count > Self.CANCELLED_MEMORY,
              let oldest = cancelledHashes.firstIndex(where: { !live.contains($0) }) {
            cancelledHashes.remove(at: oldest)
        }
    }

    /// Cancelled messages, newest last. Kept after a message leaves the queue,
    /// because a send already in flight finishes later and must not write its
    /// row back or be retried. Bounded: the oldest are forgotten.
    private var cancelledHashes: [Data] = []
    static let CANCELLED_MEMORY = 500
    func isCancelled(_ hash: Data) -> Bool { cancelledHashes.contains(hash) }

    /// A copy taken before a send and written back after it carries the state
    /// from before the send; a cancel that landed meanwhile is put back.
    private func reapplyCancel(_ hash: Data) {
        if isCancelled(hash) { pendingOutbound[hash: hash].state = .cancelled }
    }

    /// Why each pending message's last delivery attempt threw, by message hash.
    ///
    /// The attempt budget is spent by errors, and it was reporting only that the
    /// budget ran out. `notifyFailure` was called with a flat
    /// `.maxAttemptsExceeded`, so a message that failed eight times with
    /// `invalidDestination` — a wrong address, unfixable by waiting — reached
    /// the app indistinguishable from one that simply never found a route. Both
    /// read as "it didn't send." One is a bug the user can act on and the other
    /// is the mesh working as designed.
    ///
    /// Deliberately NOT used to fail early. Every error on this path was checked
    /// against the question "could an identical retry ever succeed?" and they
    /// nearly all can: `noPath` throws on attempts 1-3 *before* the router has
    /// requested a route, `linkFailed` means a peer was asleep, and even
    /// `invalidDestination` reads `pathEntry.publicKeys`, which a later announce
    /// replaces. Dropping a message early on a delay-tolerant network is a worse
    /// failure than retrying a doomed one, so the budget is left exactly as it
    /// was and only the *reporting* is repaired.
    private var lastDeliveryError: [Data: LXMFError] = [:]

    /// Duplicate detection cache: id -> when it was delivered.
    ///
    /// **Two kinds of key live in here, and that is deliberate — it is what
    /// Python does.** `lxmf_delivery` records `message.hash` (LXMRouter.py:1629);
    /// `lxmf_propagation` records `RNS.Identity.full_hash(lxmf_data)` — the
    /// *transient* ID — for anything that arrived through a propagation node
    /// (:1583). The two are different hashes over different bytes:
    /// `message.hash` covers destination + source + payload and excludes the
    /// signature and stamp, while the transient ID is taken over the whole
    /// packed message.
    ///
    /// `has_message(transient_id)` — which is what the sync's LIST filter calls
    /// — consults this one dictionary, so it is the propagation write that
    /// makes sync deduplication work at all. This port had only the delivery
    /// write, so `filterTransientIds` compared node-supplied transient IDs
    /// against a table of message hashes: two hash spaces, never a match, and
    /// every sync re-fetched the entire mailbox.
    ///
    /// Mirrored in memory, persisted to `delivered_transient_ids`.
    var deliveredTransientIDs: [Data: Date] = [:]

    /// Incoming messages being written, by message hash. A second copy that
    /// arrives meanwhile waits for the first one's answer.
    private var inboundSaves: [Data: Task<Result<Void, Error>, Never>] = [:]

    /// Told what every look in a mailbox came to. See `MailboxCheck`.
    var onMailboxCheck: (@Sendable (MailboxCheck) -> Void)?

    /// The look in a mailbox that is running, or the last one.
    var mailboxCheck = MailboxCheck()

    /// How many messages the last sync fetched and could not save. They were
    /// not acknowledged, so they are still in the mailbox.
    public internal(set) var lastSyncNotSaved = 0

    /// Remember a delivered id, in memory and on disk.
    ///
    /// The write is fired and not awaited: losing one row to a crash costs a
    /// single message shown twice, where blocking the delivery path on a disk
    /// write costs every message its latency.
    func rememberDelivered(_ id: Data, at when: Date = Date()) {
        deliveredTransientIDs[id] = when
        let database = self.database
        Task.detached { try? await database.recordDeliveredTransientID(id, at: when) }
    }

    /// Mark a message as already here, because it came by another way than this
    /// router. A later copy, from a mailbox or a resend, is then a duplicate.
    /// Hail patch, for linked devices.
    public func noteDelivered(_ messageHash: Data) {
        rememberDelivered(messageHash)
    }

    /// Whether a sync tells the node to delete what this device has received.
    /// Hail patch: a node deletes what one device acknowledges, for every
    /// device that shares the address. So of a person's linked devices only one
    /// empties the mailbox, and the rest read it and leave it as it was.
    public private(set) var emptiesMailbox = true

    public func setEmptiesMailbox(_ empties: Bool) {
        emptiesMailbox = empties
    }

    /// Hail patch: which custom types are signals rather than messages, and
    /// the last few seen. See LXMRouter+Signals.
    var signalPrefixes: [String] = []
    var recentSignals: [Data] = []

    /// Cached stamp costs from announces: destination_hash -> (timestamp, cost)
    public var outboundStampCosts: [Data: (Date, Double)] = [:]

    /// Where the learned costs are kept, beside the database and the ticket
    /// book. Nil for an in-memory router. Python keeps `outbound_stamp_costs`
    /// on disk the same way (LXMRouter.py:273-283, :1295): without it a
    /// relaunch writes unstamped until the peer is heard announcing again, and
    /// a peer enforcing its cost drops what arrives.
    var stampCostsURL: URL?

    /// Python `STAMP_COST_EXPIRY` (LXMRouter.py:43).
    static let STAMP_COST_EXPIRY: TimeInterval = 45 * 24 * 60 * 60

    /// How stale the stored time of an unchanged cost may get before it is
    /// written again. Keeps hearing the same announce from costing a write.
    static let STAMP_COST_REFRESH: TimeInterval = 24 * 60 * 60

    /// The learned costs as they are stored: hex destination -> [heard, cost].
    static func loadStampCosts(from url: URL, now: Date = Date()) -> [Data: (Date, Double)] {
        guard let data = try? Data(contentsOf: url),
              let stored = try? JSONDecoder().decode([String: [Double]].self, from: data) else { return [:] }
        var costs: [Data: (Date, Double)] = [:]
        for (hex, entry) in stored {
            guard entry.count == 2, entry[0].isFinite, let cost = Self.acceptedStampCost(entry[1]),
                  hex.count == 32, let destination = TicketBook.bytes(hex) else { continue }
            let heard = Date(timeIntervalSince1970: entry[0])
            // Python `clean_outbound_stamp_costs`.
            guard now.timeIntervalSince(heard) < STAMP_COST_EXPIRY else { continue }
            costs[destination] = (heard, cost)
        }
        return trimmedStampCosts(costs, now: now)
    }

    /// The most learned costs kept. Every announce heard that carries a cost
    /// adds one, and anyone can announce, so without a limit a flood grows the
    /// table and its file for as long as it lasts. Python has no limit.
    static let STAMP_COST_LIMIT = 2000

    /// How long a change to the learned costs waits before it is written, so
    /// a burst of announces is one write of the file and not one each.
    var stampCostSaveDelay: Duration = .seconds(5)
    private var stampCostSaveTask: Task<Void, Never>?

    /// The costs with the expired ones gone (Python `clean_outbound_stamp_costs`,
    /// which runs only at load) and no more than the limit, most recently
    /// heard kept.
    static func trimmedStampCosts(_ costs: [Data: (Date, Double)], now: Date = Date()) -> [Data: (Date, Double)] {
        var kept = costs.filter { now.timeIntervalSince($0.value.0) < STAMP_COST_EXPIRY }
        let over = kept.count - STAMP_COST_LIMIT
        if over > 0 {
            // ponytail: a sort per insert once the table is full. It is 2000
            // entries; a heap if the limit ever grows by orders of magnitude.
            for (destination, _) in kept.sorted(by: { $0.value.0 < $1.value.0 }).prefix(over) {
                kept[destination] = nil
            }
        }
        return kept
    }

    /// Write the learned costs shortly, unless a write is already on its way.
    func scheduleStampCostSave() {
        guard stampCostsURL != nil, stampCostSaveTask == nil else { return }
        let delay = stampCostSaveDelay
        stampCostSaveTask = Task { [weak self] in
            try? await Task.sleep(for: delay)
            guard !Task.isCancelled else { return }
            await self?.flushStampCosts()
        }
    }

    /// Write the learned costs now if a write is waiting.
    func flushStampCosts() {
        guard let waiting = stampCostSaveTask else { return }
        waiting.cancel()
        stampCostSaveTask = nil
        saveStampCosts()
    }

    func saveStampCosts() {
        guard let url = stampCostsURL else { return }
        var stored: [String: [Double]] = [:]
        for (destination, entry) in outboundStampCosts {
            stored[TicketBook.key(destination)] =
                [entry.0.timeIntervalSince1970, entry.1]
        }
        do {
            try JSONEncoder().encode(stored).write(to: url, options: .atomic)
        } catch {
            routerLogger.error("Could not save learned stamp costs: \(error.localizedDescription, privacy: .public)")
        }
    }

    /// The most messages one mailbox sync asks for, or nil for all of them.
    /// Python `propagation_transfer_max_messages`, where 0 (PR_ALL_MESSAGES)
    /// means all (LXMRouter.py:510-516, :1593).
    public var syncMaxMessages: Int?

    /// The size, in kilobytes, a sync tells the node it will take. The node
    /// skips anything that would pass it. Python `delivery_per_transfer_limit`,
    /// default DELIVERY_LIMIT = 1000 (LXMRouter.py:64, :1600).
    public var deliveryPerTransferLimitKB = PropagationConstants.DEFAULT_PER_TRANSFER_LIMIT

    /// What limits messages arriving over direct links. Read when a delivery
    /// destination is registered. A variable only so a test can use its own.
    var inboundTransferBudget = LXMRouter.sharedInboundTransferBudget

    /// Cross-actor setter for the two sync limits.
    public func setSyncLimits(maxMessages: Int?, transferLimitKB: Int) {
        syncMaxMessages = maxMessages.flatMap { $0 > 0 ? $0 : nil }
        deliveryPerTransferLimitKB = max(1, transferLimitKB)
    }

    /// The highest announced cost this router pays without asking. A message
    /// to anyone asking more fails with `.stampCostTooHigh`. A variable only so
    /// a test can hold a stamp in flight.
    var stampCostCeiling = LXStamper.MAX_UNATTENDED_COST

    /// Messages as they were stamped for a mailbox, so a retry sends the same
    /// copy. Newest last. See `sendPropagated`.
    var mailboxCopies: [(hash: Data, cost: Double, nonExpanded: Bool, data: Data)] = []

    /// Messages whose stamp a mailbox has refused once. The first refusal is
    /// answered with a new stamp, the next one is final.
    var refusedStamps: Set<Data> = []

    /// How often each may have been the one refused: a mailbox closed the link
    /// while it had more than one message to check. See `takeBackAccepted`.
    var sharedRefusals: [Data: Int] = [:]

    /// Refused for the first time before the transfer's own end was handled.
    var refusedInFlight: Set<Data> = []

    /// The link each upload in `pendingPropagationSends` went over.
    var uploadLinks: [Data: Data] = [:]

    /// A large message a mailbox acknowledged. It checks the stamp only then.
    struct AcceptedUpload {
        let hash: Data
        let link: Data?
        let at: Date
        let refusedBefore: Bool
        let sharedRefusals: Int
    }
    var acceptedUploads: [AcceptedUpload] = []

    /// The last links a mailbox closed from its side.
    var closedUploadLinks: [Data] = []

    /// How long after acknowledging a message a mailbox can still refuse it.
    static let STAMP_CHECK_WINDOW: TimeInterval = 30

    /// Proof of work in flight, so `shutdown` can stop it.
    private var stampTasks: [UUID: Task<(stamp: Data?, rounds: Int), Never>] = [:]

    /// Generate a stamp off this actor, stoppable by cancelling the caller or
    /// by `shutdown`. Python's equivalent is `LXStamper.cancel_work`.
    func generateStamp(messageID: Data, cost: Double,
                       expandRounds: Int = LXStamper.EXPAND_ROUNDS) async -> (stamp: Data?, rounds: Int) {
        guard !isShutdown else { return (nil, 0) }
        let id = UUID()
        let task = Task.detached(priority: .utility) {
            await LXStamper.generateStamp(messageID: messageID, cost: cost, expandRounds: expandRounds)
        }
        stampTasks[id] = task
        defer { stampTasks[id] = nil }
        return await withTaskCancellationHandler { await task.value } onCancel: { task.cancel() }
    }

    /// The cost a message to this destination would have to be paid for with
    /// work: the announced cost, unless a ticket from them stands in for it.
    /// Nil when nothing would be computed.
    public func unpaidStampCost(for destination: Data) -> Double? {
        guard let (_, cost) = outboundStampCosts[destination], cost > 0,
              tickets.outboundTicket(for: destination, now: Date().timeIntervalSince1970) == nil
        else { return nil }
        return cost
    }

    /// Whether a message whose stamp does not meet this device's cost is
    /// dropped. Off, the message is accepted and only marked. Python
    /// `_enforce_stamps`, default False (LXMRouter.py:103).
    public var enforceStamps = false

    /// Tickets held in both directions. See `TicketBook`.
    public internal(set) var tickets = TicketBook()

    /// Where the ticket book is kept, beside the database. Nil for an
    /// in-memory router.
    var ticketBookURL: URL?

    /// Messages that left carrying a ticket, and who they went to, so the
    /// delivery proof can record that the ticket arrived. The message itself
    /// is out of `pendingOutbound` by the time its proof comes back, so looking
    /// there found nothing and a ticket rode on every message. Oldest dropped
    /// past `MAX_TICKET_CARRIERS`: a ticket that is not noted is only sent
    /// again.
    var ticketCarriers: [(hash: Data, destination: Data)] = []
    static let MAX_TICKET_CARRIERS = 64

    /// Whether anything queued is being tried now.
    public var processingOutbound: Bool { activePasses > 0 }

    /// Passes in progress. See `processOutbound`: each has its own recipients.
    private var activePasses = 0

    /// The one scheduled re-arm of the outbound pump.
    ///
    /// Every completed pass used to end with a bare
    /// `Task { sleep(1s); await processOutbound() }` — no handle, nothing to
    /// cancel, nothing counting them. The reentrancy guard on `processOutbound`
    /// stops two passes running at once, but it never stopped two *chains*
    /// existing: any external kick that found the pump idle ran a pass, and that
    /// pass armed a second 1 Hz chain of its own. Chains started at different
    /// phases never collide with each other, so they coexist indefinitely and
    /// the pump's cost grows with session length and send count. That is the
    /// shape of "at times feels pretty sluggish": nothing is wrong on the first
    /// send, and everything is wrong an hour later.
    ///
    /// One handle, cancelled before it is replaced, is the whole fix. Both the
    /// timer re-arm (`scheduleNextPass`) and every external kick
    /// (`kickOutbound`) go through it, so at most one is ever outstanding, and
    /// an empty queue arms nothing at all.
    private var pumpRearmTask: Task<Void, Never>?

    /// Peers whose link establishment failed recently, and when it is worth
    /// trying them again.
    ///
    /// `linkFailedThisPass` (local to `processOutbound`) already stops one
    /// sleeping peer from charging every one of its queued messages a full
    /// establishment timeout *within* a pass. It is scoped to that pass and
    /// nothing survives it, so the next pass — one second later — starts paying
    /// again from scratch, and a message queued to that peer between passes pays
    /// the full wait on a peer that was unreachable moments ago.
    ///
    /// This carries the same fact across passes for `PATH_REQUEST_WAIT`, which
    /// is the interval a deferral already uses, so the observable retry cadence
    /// does not change. It cannot make a message fail: the deferral it drives
    /// undoes the attempt increment, exactly as the in-pass one does, so the
    /// `MAX_DELIVERY_ATTEMPTS` budget is untouched. It is cleared the moment a
    /// link to that peer does come up.
    var linkBackoff: [Data: Date] = [:]

    /// Peers whose last link never came up, from `getOrEstablishLink` to the
    /// handler of the throw it leaves behind, in the same pass. See
    /// `staleRouteWaits`.
    var dialNeverConnected: Set<Data> = []

    /// How long the next dial to a peer is held off after a link that never
    /// came up, doubling from `PATH_REQUEST_WAIT` to `MAX_PATH_REQUEST_WAIT`.
    ///
    /// A route that is remembered but dead is the common case, not the rare
    /// one: the path table survives a relaunch, and a hub answers a path
    /// request for a peer that has gone from its own table. Each cycle is a
    /// path, a dial, a timeout. Counting those as attempts failed the message
    /// in about nine minutes. A dial that never connected is evidence about
    /// the route, not about the peer, so it is a wait, not an attempt.
    /// Cleared when a link to the peer comes up and when a connection does.
    var staleRouteWaits: [Data: TimeInterval] = [:]

    /// Peers whose dial went unanswered. Their messages wait once for a route
    /// that is worth another dial before they go to the mailbox (#380).
    var unansweredRoutes: [Data: UnansweredRoutes] = [:]

    /// The routes to one peer that were dialled and not answered.
    struct UnansweredRoutes {
        var tried: Set<String> = []
        /// When the newest announce behind them was made, by the peer's clock.
        var emitted: UInt64 = 0
        /// No other interface was connected at the last dial.
        var nothingElseUp = false
    }

    /// When a message's time to find a direct way is up, by message. See
    /// `directTimeLeft`.
    var directUntil: [Data: Date] = [:]

    /// Messages whose last try was refused by the only connection up. The next
    /// connection to come up makes them due.
    private var refusedByConnection: Set<Data> = []

    /// When this router last asked the network for each destination, so its own
    /// retry machinery does not repeat a request that cannot have been answered
    /// yet. LXMF 1.2.0 `path_request_times` (LXMRouter.py:115, 1774-1787).
    var pathRequestTimes: [Data: Date] = [:]

    /// Flag to stop the processing loop (for shutdown)
    private(set) var isShutdown: Bool = false

    /// Delegate for message callbacks (wrapper holds weak reference to delegate)
    public var delegateWrapper: DelegateWrapper?

    /// Transport for message delivery (optional, set via setTransport)
    public var transport: ReticulumTransport?

    /// Path table for route lookup (accessed via transport)
    public var pathTable: PathTable?

    /// Active and pending links for direct delivery
    public var deliveryLinks: [Data: Link] = [:]

    /// Messages whose transfer was ended to start again on a faster connection,
    /// true until it is back in the queue. Each moves only once.
    var movedTransfers: [Data: Bool] = [:]

    /// A message sent as a single packet, over a link or straight to its
    /// recipient, waiting for its delivery proof.
    ///
    /// Python gets this for free: `LXMessage.send()` sets a timeout callback on
    /// the packet receipt (`LXMessage.py:483`), and the message object stays in
    /// `pending_outbound` until it concludes. Here the message leaves the queue
    /// as soon as it is sent and the transport's proof callbacks have no
    /// timeout at all, so this holds what the timeout needs — the message as it
    /// was sent (with its attempt count), the link, and the proof key.
    struct AwaitingLinkProof {
        let message: LXMessage
        /// Nil when it did not go over one.
        let link: Link?
        let proofHash: Data
        /// When the packet left. Anything the link carries after this is proof
        /// the link is alive, whatever became of this one packet's proof.
        var sentAt: Date?
        /// Distinguishes this send from a later one of the same message, so a
        /// stale timer cannot act on a retry that has since been armed.
        let token: UUID
    }

    /// Keyed by message hash. See `AwaitingLinkProof`.
    var awaitingLinkProof: [Data: AwaitingLinkProof] = [:]

    /// Messages whose proof never came, on their way back to the queue. In
    /// neither list meanwhile, a cancel would not find them and they would be
    /// sent anyway.
    var returningToQueue: [Data: LXMessage] = [:]

    /// Map outbound resource hash → message hash for delivery confirmation.
    /// When RESOURCE_PRF is received, we look up the message hash here to mark it delivered.
    public var pendingResourceDeliveries: [Data: Data] = [:]

    /// Outbound resource hashes that correspond to PROPAGATED messages.
    ///
    /// Membership in this set causes `handleResourceTransferComplete` to
    /// treat RESOURCE_PRF as "propagation node accepted the upload" rather
    /// than "recipient acked delivery". The end-state distinction matches
    /// python `LXMessage.__mark_propagated` (LXMF/LXMessage.py:568-578)
    /// which caps PROPAGATED at `state = SENT`, vs `__mark_delivered`
    /// (LXMessage.py:556-566) which advances OPP/DIRECT to DELIVERED.
    /// Without this set, large PROPAGATED messages (which use Resource
    /// transfer rather than the small-packet path at
    /// LXMRouter+Propagation.swift:173-216) incorrectly advance to
    /// DELIVERED in the iOS UI — the sender NEVER learns when the
    /// recipient syncs the message down from the propagation node, so
    /// claiming "delivered" is a false positive.
    public var pendingPropagationResources: Set<Data> = []

    /// FIFO of message hashes for currently in-flight PROPAGATED sends.
    ///
    /// Populated at the top of `sendPropagated` (before any `await`)
    /// and drained when the send concludes — success (proof received
    /// for the small-packet path; RESOURCE_PRF → `handlePropagationAccepted`
    /// for the resource path), timeout, or failure.
    ///
    /// Required because `handlePropagationSignalingPacket` (the
    /// `ERROR_INVALID_STAMP` handler) historically scanned
    /// `pendingOutbound` for the most-recent entry with
    /// `state == .sending`, but that scan is **structurally dead**:
    ///
    ///   - Small-packet path: `processOutbound` copies the message
    ///     (`var msg = pendingOutbound[i]`), calls `sendPropagated`,
    ///     and writes the copy back only AFTER the call returns.
    ///     During the 15s `waitForPacketProof` window — exactly when
    ///     a STAMP rejection signal would arrive — `pendingOutbound[i].state`
    ///     is still `.outbound`. The scan matches nothing.
    ///   - Resource path: `pendingOutbound[i] = msg` runs synchronously
    ///     and then `indicesToRemove` fires at end of the iteration.
    ///     The PN's async signal arrives AFTER the slot is removed.
    ///     The scan matches nothing.
    ///
    /// FIFO of message hashes survives both async windows because it's
    /// actor-isolated state mutated outside the per-send `var msg`
    /// copy lifecycle. The handler pops the OLDEST hash (FIFO
    /// `removeFirst`, not LIFO `popLast`) because the propagation
    /// node evaluates uploaded messages' stamps in arrival order —
    /// so the first ERROR_INVALID_STAMP signal corresponds to the
    /// first (oldest) in-flight send. Looks the popped hash up by
    /// HASH (stable across async boundaries) in `pendingOutbound`
    /// AND falls through to a DB-only update when the message has
    /// already been removed (resource path), so neither path silently
    /// drops the rejection.
    public var pendingPropagationSends: [Data] = []

    /// Message hashes that received an `ERROR_INVALID_STAMP` signal
    /// while their send was in flight. Consulted by `sendPropagated`
    /// at the end of the small-packet branch (after the proof wait)
    /// to abort with `.rejected` instead of the normal `.sent` /
    /// `.outbound` outcome. Set membership is the one signal that
    /// races against `pendingOutbound[i] = msg` writeback after a
    /// successful proof — without it, a PN that both rejects-the-stamp
    /// AND fires-a-late-proof (unlikely but possible) would leave the
    /// message recorded `.sent` despite the rejection.
    public var pendingPropagationRejections: Set<Data> = []

    /// Active propagation links (separate cache from delivery links)
    public var propagationLinks: [Data: Link] = [:]

    /// Outbound propagation node hash (16 bytes).
    /// When set, .propagated delivery sends messages to this node.
    public var outboundPropagationNode: Data?

    /// Cross-actor setter for `outboundPropagationNode`. Convenience
    /// wrapper so callers don't need `await router.outboundPropagationNode = ...`
    /// (which is not currently allowed for actor-isolated `var`s from
    /// outside the actor).
    public func setOutboundPropagationNode(_ destinationHash: Data?) {
        outboundPropagationNode = destinationHash
        // A new mailbox is a new chance of a path: ask for it at the next pass.
        connectionCameUp()
    }

    /// Whether a direct message falls back to the mailbox when it cannot be
    /// delivered (Sideband's `try_propagation_on_fail`).
    ///
    /// `LXMessage.tryPropagationOnFail` lives in memory only and is not stored
    /// with the message, so every queue restored at launch came back with it
    /// false. iOS relaunches the app all the time, so a queued direct message
    /// could in practice never fall back to the mailbox (#133). The router
    /// holds the rule as well, and `handToPropagation` reads either.
    public private(set) var propagationFallback = false

    public func setPropagationFallback(_ enabled: Bool) {
        propagationFallback = enabled
        for i in pendingOutbound.indices where pendingOutbound[i].method == .direct {
            pendingOutbound[i].tryPropagationOnFail = enabled
        }
    }

    /// Cross-actor setter for `propagationStampCost`. Same rationale as
    /// `setOutboundPropagationNode` — exposed so test harnesses can pin
    /// the stamp cost manually instead of waiting for it to be derived
    /// from the propagation node's announce app-data.
    ///
    /// Nil when the node's announce has not been heard. Messages for it then
    /// wait: a stamp made for the wrong cost is refused, and one on a larger
    /// message is refused after the upload was confirmed, which loses it.
    public func setPropagationStampCost(_ cost: Double?, nonExpanded: Bool = false) {
        let known = cost ?? 0
        propagationStampCost = known.isFinite ? Stamps.quantizeCost(min(max(known, 0), Stamps.costCap)) : 0
        propagationAcceptsNonExpanded = nonExpanded
        let waited = !propagationCostIsKnown
        propagationCostIsKnown = cost != nil
        guard waited, propagationCostIsKnown else { return }
        for i in pendingOutbound.indices where pendingOutbound[i].method == .propagated && pendingOutbound[i].awaitingPath {
            pendingOutbound[i].nextDeliveryAttempt = nil
        }
        kickOutbound()
    }

    /// False while the selected node's cost has yet to be heard.
    public private(set) var propagationCostIsKnown = true

    /// The selected node's per-message limit in bytes, from its announce. A
    /// direct message bigger than this is never handed to the node: the node
    /// would refuse it, and the retries would end in a failure that names
    /// nothing. Nil when unknown, which hands everything over as before.
    public var propagationPerMessageLimit: Int?

    /// Cross-actor setter for `propagationPerMessageLimit`.
    public func setPropagationPerMessageLimit(_ bytes: Int?) {
        propagationPerMessageLimit = bytes.flatMap { $0 > 0 ? $0 : nil }
    }

    /// The selected node announced LXMF 1.3.2+, which accepts stamps on the
    /// non-expanded workblock — the only kind practical at its 22.5 default.
    public var propagationAcceptsNonExpanded = false

    /// Stamp cost required by the selected propagation node.
    /// Set when selecting a propagation node (from PropagationNodeInfo.stampCost).
    /// 0 = no stamp work required (any 32-byte stamp accepted).
    public var propagationStampCost: Double = 0

    /// Current sync state for UI observation.
    public var syncState = PropagationTransferState()

    /// Set while `collectMail(from:)` runs, so the delegate hears nothing.
    var syncIsQuiet = false

    /// What the last quiet sync collected.
    var quietSyncNewMessages = 0

    /// Registered delivery destinations
    public var deliveryDestinations: [Data: (Destination, Int?)] = [:]

    /// Ratchet manager for forward secrecy on inbound message decryption.
    /// Set from AppServices after enabling ratchets on the delivery destination.
    public var ratchetManager: RatchetManager?

    /// Identity recall cache: identity hash -> Identity
    /// Used to look up source identities for signature validation during unpack.
    /// Populated by registerIdentity() or from announces.
    private var identityCache: [Data: Identity] = [:]

    // MARK: - Delegate Wrapper

    /// Wrapper for weak delegate reference in actor context.
    ///
    /// Swift actors can't directly hold weak references to @MainActor protocols,
    /// so we use a class wrapper to hold the weak reference.
    public class DelegateWrapper: @unchecked Sendable {
        public weak var delegate: LXMRouterDelegate?

        public init(delegate: LXMRouterDelegate) {
            self.delegate = delegate
        }
    }

    // MARK: - Initialization

    /// Create LXMF router.
    ///
    /// - Parameters:
    ///   - identity: Local identity for signing outbound messages
    ///   - databasePath: Path to SQLite database (use ":memory:" for testing)
    /// - Throws: DatabaseError if database initialization fails
    public init(identity: Identity, databasePath: String, carrierAvailable: Bool = true) async throws {
        self.identity = identity
        self.carrierAvailable = carrierAvailable
        self.database = try LXMFDatabase(path: databasePath)

        // Python keeps `available_tickets` beside its other state and cleans
        // it on load (LXMRouter.py:289-308).
        if databasePath != ":memory:" {
            let url = URL(fileURLWithPath: databasePath + ".tickets.json")
            self.ticketBookURL = url
            if let data = try? Data(contentsOf: url),
               var book = try? JSONDecoder().decode(TicketBook.self, from: data) {
                book.clean(now: Date().timeIntervalSince1970)
                self.tickets = book
            }
            let costs = URL(fileURLWithPath: databasePath + ".stampcosts.json")
            self.stampCostsURL = costs
            self.outboundStampCosts = Self.loadStampCosts(from: costs)
        }

        // Older builds stored a failed try as `.sending`, which the queue below
        // does not load: the message was never tried again and never failed.
        do {
            try await database.reopenInterruptedSends(
                notBefore: Date().addingTimeInterval(-Self.MAX_OUTBOUND_AGE), attemptLimit: Self.MAX_DELIVERY_ATTEMPTS)
        } catch {
            routerLogger.warning("Failed to reopen interrupted sends: \(error)")
        }

        // Load pending outbound from database (restore after crash/restart)
        // Wrapped in do/catch to prevent corrupt messages from crashing init
        do {
            let pending = try await database.loadPendingOutbound()
            self.pendingOutbound = pending
        } catch {
            routerLogger.warning("Failed to load pending outbound: \(error). Starting with empty queue.")
            self.pendingOutbound = []
        }

        // And what left without its proof coming back before the app closed.
        // The timer that would have sent it again went with the process. Same
        // hash and bytes, so somebody who did get it drops the copy and
        // confirms it. It gets at least one try, whatever it had used.
        do {
            for var message in try await database.loadUnprovenOutbound(
                notBefore: Date().addingTimeInterval(-Self.MAX_OUTBOUND_AGE)) {
                message.state = .outbound
                message.deliveryAttempts = min(message.deliveryAttempts, Self.MAX_DELIVERY_ATTEMPTS - 1)
                try await database.updateMessageState(id: message.hash, state: .outbound)
                self.pendingOutbound.append(message)
            }
            self.pendingOutbound.sort { $0.timestamp < $1.timestamp }
        } catch {
            routerLogger.warning("Failed to load messages waiting for a proof: \(error)")
        }

        // Load failed outbound from database
        do {
            let failed = try await database.loadFailedOutbound()
            self.failedOutbound = failed
        } catch {
            routerLogger.warning("Failed to load failed outbound: \(error). Starting with empty queue.")
            self.failedOutbound = []
        }

        // Restore the duplicate cache. Python loads its equivalent at startup
        // (LXMRouter.py:236); this port started every launch with an empty one,
        // so the first sync after a relaunch treated the whole mailbox as new.
        do {
            let cutoff = Date().addingTimeInterval(-Self.DUPLICATE_CACHE_EXPIRY)
            self.deliveredTransientIDs = try await database.loadDeliveredTransientIDs(notBefore: cutoff)
        } catch {
            routerLogger.warning("Failed to load delivered transient IDs: \(error). Starting empty.")
            self.deliveredTransientIDs = [:]
        }

        // Start the outbound processing loop if there are pending messages.
        // Through the same single handle as everything else, so a restored queue
        // starts exactly one chain.
        if !pendingOutbound.isEmpty {
            routerLogger.info("Starting outbound processor with \(self.pendingOutbound.count) pending messages")
            kickOutbound()
        }
    }

    // MARK: - Delegate Management

    /// Set the router delegate.
    ///
    /// - Parameter delegate: Delegate to receive callbacks (held weakly)
    public func setDelegate(_ delegate: LXMRouterDelegate?) {
        // A pass run before there was anyone to tell did not really report.
        carrierWaitReported.removeAll()
        if let delegate = delegate {
            self.delegateWrapper = DelegateWrapper(delegate: delegate)
        } else {
            self.delegateWrapper = nil
        }
    }

    // MARK: - Lifecycle Management

    /// Shutdown the router, stopping the processing loop.
    ///
    /// Call this when the router is no longer needed to clean up background tasks.
    public func shutdown() {
        isShutdown = true
        // Learned stamp costs are written a few seconds late; not past here.
        flushStampCosts()
        // Kill the outstanding re-arm too. `isShutdown` alone only stops the
        // *next* pass from doing work; the sleeping task would still wake, hop
        // the actor and return, and on a restart-after-shutdown it would race
        // the new chain.
        pumpRearmTask?.cancel()
        pumpRearmTask = nil
        // And any proof of work: nothing will send what it produces.
        for task in stampTasks.values { task.cancel() }
    }

    /// Restart the router after a shutdown.
    ///
    /// Call this after reconnection to re-enable message processing.
    /// The router must have a new transport set before calling this.
    public func restart() {
        isShutdown = false
        // Deliberately does not kick the pump. `shutdown()` cancels the re-arm,
        // so nothing is armed here — the caller is expected to set a transport
        // and then call `kickOutbound()`, because a pass run before the
        // transport exists spends a delivery attempt per due message on a
        // failure that has nothing to do with the network. (There are currently
        // no callers of `restart()` at all; this is the contract if one appears.)
    }

    // MARK: - Transport Management

    /// Set the transport for message delivery.
    ///
    /// - Parameter transport: ReticulumTransport instance for sending packets
    public func setTransport(_ transport: ReticulumTransport) async {
        self.transport = transport
        // Access path table from transport for route lookups
        self.pathTable = await transport.getPathTable()
    }

    /// Set the ratchet manager for forward secrecy on sync decryption.
    ///
    /// - Parameter manager: The ratchet manager (or nil to disable)
    public func setRatchetManager(_ manager: RatchetManager?) {
        self.ratchetManager = manager
    }

    // MARK: - Identity Management

    /// Register an identity for signature validation.
    ///
    /// When a message is received, the router looks up the source identity from
    /// this cache to validate the signature. Identities are typically registered
    /// from received announces.
    ///
    /// - Parameter identity: Identity to register
    public func registerIdentity(_ identity: Identity) {
        // Store under LXMF delivery destination hash (not raw identity hash)
        // This matches Python's Identity.recall() which uses destination hash
        let destHash = Destination.hash(identity: identity, appName: "lxmf", aspects: ["delivery"])
        identityCache[destHash] = identity
    }

    /// Whether a message from this person has ever been kept, which means they
    /// have this device's keys. True when that can't be read, so that nothing
    /// extra is sent.
    public func hasMessage(from destinationHash: Data) async -> Bool {
        (try? await database.hasIncomingMessage(in: destinationHash)) ?? true
    }

    /// The recipient's identity, if this router knows their keys at all.
    ///
    /// Python's `Identity.recall(hash)`: our own delivery destinations first,
    /// then any destination heard announcing (whether or not its path has since
    /// expired), then the identities registered from announces and earlier
    /// sessions. Whether the recipient can be *reached* is a separate question,
    /// answered by the path table; a message for the mailbox needs only this.
    func recipientIdentity(for destinationHash: Data) async -> Identity? {
        if let local = deliveryDestinations[destinationHash]?.0.identity { return local }
        if let entry = await pathTable?.recall(destinationHash: destinationHash),
           let identity = try? Identity(publicKeyBytes: entry.publicKeys) {
            return identity
        }
        return identityCache[destinationHash]
    }

    /// Recall an identity by its hash.
    ///
    /// - Parameter hash: Identity hash (16 bytes)
    /// - Returns: Identity if found in cache, nil otherwise
    public func recallIdentity(_ hash: Data) -> Identity? {
        return identityCache[hash]
    }

    // MARK: - Outbound Message Handling

    /// Handle outbound message.
    ///
    /// Sets state to OUTBOUND, packs the message (generates hash and signature),
    /// adds to pending queue, persists to database, and triggers processing.
    ///
    /// - Parameter message: Message to send (must have sourceIdentity)
    /// - Parameter grace: For a message to the mailbox whose recipient has no
    ///   path: how long to look for one first. Found in that time, the message
    ///   goes direct. It is queued and saved at once either way.
    /// - Throws: LXMFError if packing fails
    ///
    /// Reference: Python LXMRouter.handle_outbound() lines 1627-1672
    public func handleOutbound(_ message: inout LXMessage, lookingFor grace: TimeInterval = 0) async throws {
        // Set state to OUTBOUND
        message.state = .outbound

        // If asked, include a ticket so the recipient can reply without
        // generating a stamp. It is a field, so it has to be in place before
        // the message is packed and hashed. Python: LXMRouter.py:1839-1841.
        if message.includeTicket, message.packed == nil,
           let ticket = tickets.generate(for: message.destinationHash, now: Date().timeIntervalSince1970) {
            var fields = message.fields ?? [:]
            fields[LXMFConstants.FIELD_TICKET] = [ticket.expires, ticket.ticket] as [Any]
            message.fields = fields
            saveTickets()
        }

        // Pack message (generates hash and signature)
        if message.packed == nil {
            _ = try message.pack()
        }

        // Remembered by hash for the delivery proof. See `ticketCarriers`.
        if message.fields?[LXMFConstants.FIELD_TICKET] != nil,
           !ticketCarriers.contains(where: { $0.hash == message.hash }) {
            ticketCarriers.append((message.hash, message.destinationHash))
            if ticketCarriers.count > Self.MAX_TICKET_CARRIERS { ticketCarriers.removeFirst() }
        }

        // A ticket from this recipient stands in for the stamp, whatever
        // their cost and whether or not one was heard: Python's `get_stamp`
        // tries the ticket first (LXMessage.py:301-308).
        if message.stamp == nil,
           let ticket = tickets.outboundTicket(for: message.destinationHash, now: Date().timeIntervalSince1970) {
            message.stamp = TicketBook.stamp(ticket: ticket, messageID: message.hash)
            message.packed = nil
            _ = try message.pack()
        }

        // Pay the recipient's stamp, if they announced a price.
        //
        // Python does this in `handle_outbound` — take the cost cached from the
        // peer's announce, put it on the message, and let `pack()` generate the
        // stamp (LXMRouter.py:1756-1760, LXMessage.py:371-373). Here the cost
        // was read, discarded into `if let (_, _) = …`, and a TODO said
        // "messages are sent without stamps". A peer or node with a cost set
        // drops those on arrival, and nothing on this side would ever say why.
        //
        // **Two passes, and the message keeps its identity across them.**
        // `generateStamp` is proof-of-work over the message hash, so the hash
        // has to exist first; and it is async, while `pack()` is not. Packing
        // twice is safe because the hash is computed over the payload *without*
        // the stamp — Python is explicit about that ordering (LXMessage.py:365-373)
        // and this port reproduces it — so the second pass recomputes the same
        // hash, which is what everything keys on: the database, the duplicate
        // cache, and the resource-to-message mapping.
        //
        // The *signature* does change, because CryptoKit's Ed25519 is
        // randomised — two signings of the same bytes give two different,
        // equally valid signatures. That is fine and is asserted in
        // `StampCostTests`: what matters is that the re-signed message still
        // verifies, which it does, over the same signed part.
        if let (_, cost) = outboundStampCosts[message.destinationHash],
           cost > 0,
           message.stamp == nil {
            // The cost is the peer's say-so, and each step doubles the work.
            // Above the ceiling the message fails here, with the number,
            // rather than running every core for as long as a stranger chose.
            guard cost <= Double(stampCostCeiling) else {
                throw LXMFError.stampCostTooHigh(cost: cost, mailbox: false)
            }
            let hash = message.hash
            let (stamp, rounds) = await generateStamp(messageID: hash, cost: cost)
            guard let stamp else {
                if Task.isCancelled || isShutdown { throw CancellationError() }
                // The stamper refused — an unsatisfiable cost, or a cancelled
                // group. Shipping the 32 zero bytes it used to return meant the
                // peer rejected the message with ERROR_INVALID_STAMP and
                // nothing on this side ever said why.
                throw LXMFError.stampGenerationFailed(cost: cost)
            }
            message.stamp = stamp
            // Force the re-pack: `pack()` is a no-op once `packed` is set.
            message.packed = nil
            _ = try message.pack()
            routerLogger.info("Stamped message \(hash.prefix(4).map { String(format: "%02x", $0) }.joined(), privacy: .public) at cost \(cost, privacy: .public) in \(rounds, privacy: .public) rounds")
        }

        // Auto-fallback from opportunistic if message exceeds single-packet limit.
        // For opportunistic, the data sent is packed[DEST_LENGTH:] which must fit in a single
        // encrypted RNS packet. If too large, use the fallbackMethod (.direct or .propagated).
        // Reference: Python LXMessage.pack() lines 400-406
        if message.method == .opportunistic, let packed = message.packed {
            let packedPayloadSize = packed.count - (2 * LXMFConstants.DESTINATION_LENGTH + LXMFConstants.SIGNATURE_LENGTH)
            if packedPayloadSize > LXMFConstants.ENCRYPTED_PACKET_MAX_CONTENT {
                let fallback = message.fallbackMethod ?? .direct
                routerLogger.info("Message too large for opportunistic (\(packedPayloadSize) > \(LXMFConstants.ENCRYPTED_PACKET_MAX_CONTENT)), falling back to \(String(describing: fallback))")
                message.method = fallback
            } else {
                routerLogger.info("Message fits in opportunistic: \(packedPayloadSize) bytes")
            }
        }

        if grace > 0, message.method == .propagated, propagationFallback, await !hasPath(message.destinationHash) {
            recipientLooks.insert(message.hash)
            message.nextDeliveryAttempt = Date().addingTimeInterval(grace)
            requestPath(message.destinationHash, automated: true)
        }

        // Add to pending outbound queue
        pendingOutbound.append(message)

        // Persist to database before processing so the message survives force-quit
        do {
            try await database.saveMessage(message)
        } catch {
            routerLogger.error("Failed to persist message: \(error)")
        }

        // Trigger outbound processing, without standing there for it.
        //
        // This used to be `await processOutbound()`, so a send did not return
        // until every other due message in the queue had been attempted —
        // including inline link waits of `6 + 6 × hops` seconds for peers that
        // are not answering. One unreachable-but-routed peer in the queue held
        // the composer for about twelve seconds before the user's own bubble
        // appeared. The caller now waits only for enqueue-and-persist, which is
        // all it ever needed; the pass still runs immediately and still makes
        // this message's first attempt, so nothing about delivery changes.
        kickOutbound()
    }

    // MARK: - Inbound Message Handling

    /// Handle incoming LXMF message delivery.
    ///
    /// Unpacks message, validates signature, checks for duplicates, validates stamp if required,
    /// stores in database, updates conversation, and invokes delegate callback.
    ///
    /// - Parameters:
    ///   - data: Packed LXMF wire format
    ///   - physicalStats: Optional physical layer statistics (RSSI, SNR, Q)
    ///   - method: Delivery method actually used to receive this message
    ///     (`.opportunistic` for single-packet delivery, `.direct` for link delivery,
    ///     `.propagated` for messages pulled from a propagation node). When nil,
    ///     the value defaulted by `LXMessage.unpackFromBytes` is preserved.
    /// - Returns: True if message was accepted, false if rejected (duplicate, invalid signature, etc.)
    ///   or not saved. A caller that confirms what it received needs to tell
    ///   those apart: see `receiveDelivery`.
    ///
    /// Reference: Python LXMRouter.lxmf_delivery() lines 1730-1815 (which takes a `method` kwarg
    /// and assigns `message.method = method` when provided).
    @discardableResult
    public func lxmfDelivery(
        _ data: Data,
        physicalStats: PhysicalStats? = nil,
        method: LXDeliveryMethod? = nil
    ) async -> Bool {
        await receiveDelivery(data, physicalStats: physicalStats, method: method) == .accepted
    }

    /// What became of an incoming message.
    enum InboundOutcome: Sendable {
        /// Saved, and handed to the delegate.
        case accepted
        /// Already here.
        case duplicate
        /// Refused for good: malformed, badly signed, and so on.
        case rejected
        /// Good, but without the stamp this device insists on, so dropped.
        /// Not confirmed: its sender would be shown Delivered.
        case unstamped
        /// Saved, or already here, and of no use to the app: see
        /// `setTurnsAway`. Not confirmed, for the same reason.
        case turnedAway
        /// Good, and could not be saved just now. The only one that must not
        /// be confirmed to whoever sent it.
        case notSaved
    }

    /// Addresses the person has blocked. Their messages are still saved, so
    /// that unblocking brings the conversation back whole, and are never
    /// confirmed to them.
    private var blockedSources: Set<Data> = []

    public func setBlockedSources(_ sources: Set<Data>) { blockedSources = sources }

    /// The app's own say on a good message: true for one it will not show,
    /// whose sender is not to be told it was delivered.
    private var turnsAway: (@Sendable (LXMessage) async -> Bool)?

    /// Messages turned away, so that a repeat of one is not confirmed later,
    /// when the app would take a new one. It is still not shown: the app gets
    /// each message once. Oldest first.
    private var turnedAway: [Data] = []

    /// Set before the address is live, like the block list.
    public func setTurnsAway(_ test: (@Sendable (LXMessage) async -> Bool)?) { turnsAway = test }

    /// Ask the app about a message that is saved or already here. Only one that
    /// came straight from its sender: a mailbox is always told.
    private func outcome(_ outcome: InboundOutcome, for message: LXMessage) async -> InboundOutcome {
        guard message.method == .direct || message.method == .opportunistic, let turnsAway else { return outcome }
        if turnedAway.contains(message.hash) { return .turnedAway }
        guard await turnsAway(message) else { return outcome }
        turnedAway.append(message.hash)
        if turnedAway.count > 500 { turnedAway.removeFirst() }
        return .turnedAway
    }

    /// Whether to tell the sender of a message that arrived straight from them
    /// that it was delivered.
    ///
    /// A mailbox is another matter: what it handed over is always
    /// acknowledged, or it would offer the same message at every sync.
    func confirms(_ outcome: InboundOutcome, of data: Data) -> Bool {
        switch outcome {
        case .notSaved, .unstamped, .turnedAway: return false
        case .accepted, .duplicate, .rejected:
            return !blockedSources.contains(Data(data.dropFirst(16).prefix(16)))
        }
    }

    /// `lxmfDelivery`, saying why a message was not accepted.
    func receiveDelivery(
        _ data: Data,
        physicalStats: PhysicalStats? = nil,
        method: LXDeliveryMethod? = nil
    ) async -> InboundOutcome {
        let dataHex = data.prefix(16).map { String(format: "%02x", $0) }.joined()
        routerLogger.info("Entry: \(data.count) bytes, prefix=\(dataHex), method=\(String(describing: method))")

        do {
            // Extract source hash to look up identity for signature validation
            // LXMF format: [dest_hash 16B][src_hash 16B][signature 64B][payload...]
            guard data.count >= 32 else {
                routerLogger.warning("REJECTED: too short (\(data.count) < 32)")
                return .rejected
            }
            let destinationHash = data.subdata(in: 0..<16)
            let sourceHash = data.subdata(in: 16..<32)
            let srcHex = sourceHash.prefix(4).map { String(format: "%02x", $0) }.joined()

            // Self-echo detection: a TCP relay broadcasts every packet
            // to all connected clients including the original sender,
            // so our own outbound LXMF messages echo back as inbound.
            // The original fix (LXMF-swift commit 9992795 "fix(lxmf):
            // prevent relay self-echo from overwriting outbound
            // messages", 2026-02-05) silenced these to keep the DB
            // record's `incoming` flag from being overwritten.
            //
            // The current narrowed form rejects only when the dest is
            // someone else (`destinationHash != localDeliveryHash`)
            // AND the method is non-propagated. Three legitimate
            // self-loop cases are intentionally allowed through:
            //
            //  1. PROPAGATION sync — we deliberately pulled this from
            //     the propagation node (`method == .propagated`).
            //  2. Self-send via DIRECT — link target is our own
            //     delivery destination; the inbound dest IS us.
            //  3. Self-send via OPPORTUNISTIC — same as #2 but single-
            //     packet. Also exercised by the iOS smoke harness
            //     (`opp_bidirectional`) and by multi-device-via-same-
            //     identity UX flows.
            //
            // The remaining rejection case — broadcast echo of an
            // outbound to someone else — is the bug case the original
            // 2026-02-05 fix targeted: source=us, destination=other,
            // method=direct/opp, packet bounced off the TCP relay back
            // into our inbound path. Those still get silenced.
            //
            // python ref: LXMF/LXMRouter.py has no self-echo gate;
            // duplicate-hash detection is the only mechanism. Documented
            // in port-deviations.md.
            let localDeliveryHash = Destination.hash(identity: identity, appName: "lxmf", aspects: ["delivery"])
            if sourceHash == localDeliveryHash
                && destinationHash != localDeliveryHash
                && method != .propagated {
                routerLogger.info("REJECTED: self-echo from \(srcHex) via \(String(describing: method))")
                return .rejected
            }

            // Look up source identity from cache for signature validation
            let sourceIdentity = identityCache[sourceHash]
            routerLogger.info("source=\(srcHex), identityCached=\(sourceIdentity != nil)")

            // Unpack message from wire format, passing source identity if known
            var message = try LXMessage.unpackFromBytes(data, sourceIdentity: sourceIdentity)
            // A stranger's first message carries their keys. Only a pair that
            // hashes to the address it came from, and signed the message, is
            // the sender's: as much proof as an announce gives.
            if sourceIdentity == nil, let keys = message.fields?[LXMFConstants.FIELD_SENDER_KEYS] as? Data,
               let sender = try? Identity(publicKeyBytes: keys),
               Destination.hash(identity: sender, appName: "lxmf", aspects: ["delivery"]) == sourceHash,
               let signed = try? LXMessage.unpackFromBytes(data, sourceIdentity: sender), signed.signatureValidated {
                registerIdentity(sender)
                message = signed
            }
            let msgHashHex = message.hash.prefix(4).map { String(format: "%02x", $0) }.joined()
            let fieldsDesc = message.fields?.keys.map { String(format: "0x%02x", $0) }.joined(separator: ",") ?? "nil"
            routerLogger.info("Unpacked: hash=\(msgHashHex) contentLen=\(message.content.count) fields=[\(fieldsDesc)] sigValid=\(message.signatureValidated) unverified=\(String(describing: message.unverifiedReason))")

            // Override the default method (which `unpackFromBytes` always sets to `.direct`)
            // with the actual delivery method observed by the caller. This matches Python
            // LXMRouter.lxmf_delivery(): `if method: message.method = method`.
            if let method = method {
                message.method = method
            }

            // Validate signature (silent drop if invalid, per Python behavior)
            // If source identity is unknown, accept but mark unverified
            if message.signatureValidated == false && message.unverifiedReason == .signatureInvalid {
                routerLogger.warning("REJECTED: invalid signature from \(srcHex)")
                return .rejected
            }

            // A signal is not correspondence: it goes to the delegate and
            // never reaches the inbox. Before the stamp check, because a stamp
            // buys a place in the inbox. See LXMRouter+Signals.
            if isSignal(message) {
                return receiveSignal(message)
            }

            // Keep a ticket the sender included, but only from a message
            // whose signature proves who sent it. Python: LXMRouter.py:1917-1928.
            let now = Date().timeIntervalSince1970
            if message.signatureValidated,
               let entry = message.fields?[LXMFConstants.FIELD_TICKET] as? [Any], entry.count > 1,
               let expires = Self.seconds(entry[0]), now < expires,
               // Finite and no further out than twice what a ticket is issued
               // for. Python takes any number; here an infinite one cannot be
               // written as JSON, so one such ticket stopped the whole book
               // from saving.
               expires.isFinite, expires <= now + 2 * Double(LXMFConstants.TICKET_EXPIRY),
               let ticket = entry[1] as? Data, ticket.count == LXMFConstants.TICKET_LENGTH {
                tickets.remember(ticket, expires: expires, from: sourceHash)
                saveTickets()
            }

            // Check the stamp against this device's cost, if it has one.
            // Python: LXMRouter.py:1930-1950. A paper message is exempt from
            // enforcement there (`no_stamp_enforcement`, :2558) and here.
            if let required = deliveryDestinations[message.destinationHash]?.1 {
                let valid = Self.stampMeets(cost: required, message: message,
                                            tickets: tickets.inboundTickets(for: sourceHash, now: now))
                message.stampValid = valid
                if !valid, enforceStamps, message.method != .paper {
                    routerLogger.notice("REJECTED: stamp below cost \(required) from \(srcHex)")
                    return .unstamped
                }
            }

            // Check duplicate (transient ID = message hash)
            if deliveredTransientIDs[message.hash] != nil {
                routerLogger.info("REJECTED: duplicate hash=\(msgHashHex)")
                return await outcome(.duplicate, for: message)
            }
            // Or one being saved at this moment, which counts once it is.
            if let saving = inboundSaves[message.hash] {
                routerLogger.info("Another copy of \(msgHashHex) is being saved")
                switch await saving.value {
                case .success: return await outcome(.duplicate, for: message)
                case .failure(let error): return LXMFDatabase.isRefusal(error) ? .rejected : .notSaved
                }
            }

            // Apply physical stats if provided
            if let stats = physicalStats {
                message.rssi = stats.rssi
                message.snr = stats.snr
                message.q = stats.q
                message.receivingInterface = stats.receivingInterface
                message.hops = stats.hops
            }

            // Collected from a mailbox: name the one it came out of. Sync
            // only ever talks to `outboundPropagationNode`.
            if message.method == .propagated {
                message.mailboxNode = outboundPropagationNode
            }

            // Mark as incoming
            message.incoming = true

            // Filed no later than it arrived, for the app as for the database.
            // The packed bytes, and the hash over them, keep the sender's date.
            message.timestamp = LXMessage.receivedDate(claimed: message.timestamp, at: Date())

            // Store in database and await completion so message is persisted
            // before the delegate callback triggers UI reload.
            //
            // A message that is not saved is not delivered: it is neither
            // remembered nor handed on, and the caller must not confirm it, so
            // that its sender tries again and its mailbox keeps it.
            let toSave = message
            let database = self.database
            let saving = Task<Result<Void, Error>, Never> {
                // Each try waits 5 seconds for a lock. Given up, a message from a
                // mailbox stays there until the next look, which may be long off.
                var tries = 1
                while true {
                    do { return .success(try await database.saveMessage(toSave, awaitingApp: true)) } catch {
                        guard LXMFDatabase.isLocked(error), tries < 3 else { return .failure(error) }
                    }
                    tries += 1
                    try? await Task.sleep(nanoseconds: 200_000_000)
                }
            }
            inboundSaves[message.hash] = saving
            let saved = await saving.value
            inboundSaves[message.hash] = nil
            if case .failure(let error) = saved {
                let refused = LXMFDatabase.isRefusal(error)
                routerLogger.error("Failed to save \(msgHashHex) (\(refused ? "refused" : "will be sent again")): \(error)")
                guard !refused else { return .rejected }
                if let wrapper = delegateWrapper, let delegate = wrapper.delegate {
                    Task { @MainActor in delegate.router(self, didFailToSave: toSave, error: error) }
                }
                return .notSaved
            }

            // Add to duplicate cache with current timestamp. The key is
            // `message.hash`, matching Python's `lxmf_delivery`; the
            // propagation path adds the transient ID separately.
            rememberDelivered(message.hash)

            // Clean expired entries from duplicate cache
            cleanDuplicateCache()

            // Before the app has it, so that both go by the same member list.
            let result = await outcome(.accepted, for: message)

            // Invoke delegate callback on main actor
            let hasDelegate = delegateWrapper?.delegate != nil
            routerLogger.info("ACCEPTED: hash=\(msgHashHex) contentLen=\(message.content.count) fields=[\(fieldsDesc)] hasDelegate=\(hasDelegate)")
            if let wrapper = delegateWrapper, let delegate = wrapper.delegate {
                Task { @MainActor in
                    delegate.router(self, didReceiveMessage: message)
                }
            }

            return result

        } catch {
            // Invalid message format, signature failed, etc.
            // Python silently drops malformed messages
            routerLogger.error("REJECTED: unpack/validation error: \(error)")
            return .rejected
        }
    }

    // MARK: - Messages the app has not had

    /// Received messages saved and never handed to the app, oldest first. The
    /// app was killed in between, after their senders were told they arrived.
    public func messagesAwaitingApp() async -> [Data] {
        do { return try await database.messagesAwaitingApp() } catch {
            routerLogger.error("Could not look for messages the app has not had: \(error)")
            return []
        }
    }

    /// The app has taken this message, from the delegate or from
    /// `messagesAwaitingApp`.
    public func markHandedToApp(_ id: Data) async {
        do { try await database.markHandedToApp(id: id) } catch {
            routerLogger.error("Could not note that the app has a message: \(error)")
        }
    }

    /// A stored message as it was when it arrived, its signature's verdict
    /// included. The packed bytes alone read as unverified.
    public func receivedMessage(_ id: Data) async -> LXMessage? {
        guard let record = try? await database.getMessageRecord(id: id), record.incoming,
              var message = try? record.toLXMessage() else { return nil }
        if record.signatureVerified == true {
            message.signatureValidated = true
            message.unverifiedReason = nil
        }
        return message
    }

    // MARK: - Outbound Processing

    /// Process outbound message queue.
    ///
    /// Iterates pending messages, attempts delivery based on method and state,
    /// moves to failed queue after MAX_DELIVERY_ATTEMPTS, and schedules next processing.
    ///
    /// IMPORTANT: Actual transport delivery (send packet, establish link) deferred to Plan 06-06.
    /// For now, this prepares messages but doesn't send.
    ///
    /// Reference: Python LXMRouter.process_outbound() lines 2496-2700
    /// When the current pass started, or nil when the pump is idle.
    private var processingStartedAt: Date?

    /// Kicks dropped because a pass was already running, since the last time
    /// anyone read the pump state. Reset by that read — see
    /// `outboundPumpState`.
    private var processingSkipsSinceRead: Int = 0

    /// Kicks dropped over the whole life of this router.
    private var processingSkipsTotal: Int = 0

    /// The link-establishment budgets being waited on now, in seconds, by
    /// recipient.
    ///
    /// Set by `getOrEstablishLink` from
    /// `LXMFConstants.linkEstablishmentTimeout(hops:)`, so anything reporting on
    /// a stalled pump can say the number actually being waited on rather than a
    /// constant it remembers.
    var linkWaits: [Data: TimeInterval] = [:]

    /// What the outbound pump is doing, for anything that needs to explain a
    /// queue that is not moving.
    ///
    /// Exists because nothing could tell "working through a slow queue" from
    /// "stopped". Both look like messages sitting at `.outbound` with no lines
    /// underneath them.
    public struct OutboundPumpState: Sendable {
        /// Whether a pass is in flight right now.
        public let isRunning: Bool
        /// How long the current pass has been running, or nil when idle.
        public let runningFor: TimeInterval?
        /// Messages still queued.
        public let queued: Int
        /// Kicks dropped since this state was last read.
        ///
        /// A window, not a tally. It used to be a lifetime counter that was
        /// never reset and was sampled only at backgrounding boundaries, so a
        /// number that only ever climbed read as a live stall when it was a
        /// running total of every kick the router had ever dropped. A window can
        /// go back to zero, which is the whole point: zero means nothing is
        /// being dropped *now*.
        public let skippedKicks: Int
        /// Kicks dropped over the whole life of this router, for the rare reader
        /// that genuinely wants the tally.
        public let skippedKicksTotal: Int
        /// The longest link-establishment budget being waited on now, in seconds,
        /// or nil when the pump is not waiting on a link.
        ///
        /// The budget is per-hop — `PER_HOP_TIMEOUT + PER_HOP_TIMEOUT * hops`,
        /// so 12 s at one hop, not the flat 30 s that reporting used to assert.
        /// Reporting the number in hand beats quoting a constant that moved.
        public let waitingOnLinkFor: TimeInterval?
    }

    /// Reading this consumes the skip window.
    ///
    /// `skippedKicks` is defined as "since last read", so the read is what ends
    /// the window. There is one consumer; if a second one appears, the two will
    /// divide the count between them rather than each seeing the whole of it,
    /// and this should become an explicit `takeOutboundPumpState()`.
    public var outboundPumpState: OutboundPumpState {
        let window = processingSkipsSinceRead
        processingSkipsSinceRead = 0
        return OutboundPumpState(
            isRunning: processingOutbound,
            runningFor: processingStartedAt.map { Date().timeIntervalSince($0) },
            queued: pendingOutbound.count,
            skippedKicks: window,
            skippedKicksTotal: processingSkipsTotal,
            waitingOnLinkFor: linkWaits.values.max())
    }

    /// The most recipients tried at the same time.
    ///
    /// Python opens a link per recipient and waits for none of them. A few at
    /// once is enough that somebody who does not answer holds up nobody else,
    /// without filling a slow radio with everybody's link requests together.
    static let MAX_PARALLEL_PEERS = 4

    /// Recipients being tried now. Their messages belong to that pass until it
    /// is done with them: this is what keeps a conversation in order, and what
    /// makes it safe for another pass to run beside it.
    private var busyPeers: Set<Data> = []

    /// The mailbox takes one message at a time: it names no message when it
    /// refuses one, so only one may be waiting on its answer.
    private var mailboxBusy = false

    /// Try every message that is due, and return when each has been tried.
    ///
    /// Messages to one person go one after another. Different people are tried
    /// side by side, `MAX_PARALLEL_PEERS` at most, and another pass may start
    /// meanwhile for anyone not already being tried: so a message written while
    /// this one waits on somebody who does not answer still leaves at once.
    public func processOutbound() async {
        // Don't process if shutdown
        guard !isShutdown else {
            return
        }

        var waiting: [(peer: Data, hashes: [Data])] = []
        var position: [Data: Int] = [:]
        for message in pendingOutbound where !busyPeers.contains(message.destinationHash) && mayBeDue(message) {
            if let at = position[message.destinationHash] {
                waiting[at].hashes.append(message.hash)
            } else {
                position[message.destinationHash] = waiting.count
                waiting.append((message.destinationHash, [message.hash]))
            }
        }

        if activePasses == 0 { processingStartedAt = Date() }
        activePasses += 1

        // Armed before the work as well as after it: what falls due while this
        // pass waits on somebody is not held up by them.
        scheduleNextPass()

        await withTaskGroup(of: Void.self) { group in
            var running = 0
            while true {
                while busyPeers.count < Self.MAX_PARALLEL_PEERS,
                      let next = waiting.firstIndex(where: { lane in
                          !busyPeers.contains(lane.peer) && !(mailboxBusy && usesMailbox(lane.hashes))
                      }) {
                    let lane = waiting.remove(at: next)
                    let mailbox = usesMailbox(lane.hashes)
                    busyPeers.insert(lane.peer)
                    if mailbox { mailboxBusy = true }
                    running += 1
                    group.addTask { await self.work(through: lane.hashes, to: lane.peer, mailbox: mailbox) }
                }
                // Whatever is left belongs to another pass or is waiting for
                // one to finish. The next tick looks again.
                guard running > 0 else { break }
                await group.next()
                running -= 1
            }
        }

        activePasses -= 1
        if activePasses == 0 { processingStartedAt = nil }

        // Drop link backoffs that have expired, so the table stays the size of
        // the peers actually being talked to rather than every peer ever tried.
        let now = Date()
        linkBackoff = linkBackoff.filter { $0.value > now }

        // Re-arm — through the single handle, and only while there is something
        // to come back to.
        scheduleNextPass()
    }

    /// Whether a pass has any reason to look at a message: anything but one
    /// whose wait only the clock ends, or already told it has no connection.
    /// A queue that is only waiting costs a glance a second and no more.
    private func mayBeDue(_ message: LXMessage) -> Bool {
        let now = Date()
        guard message.state == .outbound, message.deliveryAttempts < attemptLimit(message),
              outboundAge(message, now: now) <= maxOutboundAge else { return true }
        guard carrierAvailable else { return !carrierWaitReported.contains(message.hash) }
        return message.awaitingPath || recipientLooks.contains(message.hash)
            || (message.nextDeliveryAttempt ?? now) <= now
    }

    private func usesMailbox(_ hashes: [Data]) -> Bool {
        let hashes = Set(hashes)
        return pendingOutbound.contains { $0.method == .propagated && hashes.contains($0.hash) }
    }

    /// Try one recipient's messages in the order they were written.
    private func work(through hashes: [Data], to peer: Data, mailbox: Bool) async {
        defer {
            busyPeers.remove(peer)
            if mailbox { mailboxBusy = false }
        }
        // Whether this recipient's link already failed on this pass.
        //
        // Python stores one link per destination — `self.direct_links[hash] =
        // RNS.Link(...)` at LXMRouter.py:2832 — so N messages to one peer share
        // a single attempt. This port removes the link on failure, so without
        // this every message queued behind the first would pay the full
        // establishment timeout again.
        var linkFailed = false
        for hash in hashes {
            guard !isShutdown, let before = pendingOutbound.first(where: { $0.hash == hash }) else { continue }
            if await tryDelivery(of: hash, linkFailed: &linkFailed) {
                leaveQueue(hash)
                continue
            }
            // A send that threw leaves it at `.sending`, but it is waiting.
            if pendingOutbound.first(where: { $0.hash == hash })?.state == .sending {
                pendingOutbound[hash: hash].state = .outbound
            }
            if let after = pendingOutbound.first(where: { $0.hash == hash }),
                      after.state != before.state || after.deliveryAttempts != before.deliveryAttempts {
                // Only what moved. `saveMessage` rewrites the packed message,
                // hundreds of kilobytes for a photo, in a write transaction on
                // the pool the transcript reads through; doing it for the whole
                // queue on every pass was a visible stall. The next attempt's
                // time has no column, so a pushed-back one writes nothing.
                await persistPendingState(onlyHashes: [hash])
            }
        }
    }

    /// Take a message that is finished with out of the queue, and what was
    /// remembered about it.
    private func leaveQueue(_ hash: Data) {
        // The first with this hash: a transfer that failed at once may have
        // queued it again behind the copy that is leaving.
        guard let i = pendingOutbound.firstIndex(where: { $0.hash == hash }) else { return }
        let left = pendingOutbound.remove(at: i)
        let peer = left.destinationHash
        // One being offered again also leaves the queue, and keeps its wait.
        if [.failed, .cancelled, .rejected].contains(left.state) { offerWaits.removeValue(forKey: hash) }
        // So does one sent direct, until its proof comes: it may be back.
        if ![.outbound, .sending].contains(left.state), left.state != .sent || left.method == .propagated {
            directRests.removeValue(forKey: hash)
        }
        lastDeliveryError.removeValue(forKey: hash)
        pathWaits.removeValue(forKey: hash)
        recipientLooks.remove(hash)
        directUntil.removeValue(forKey: hash)
        carrierWaitReported.remove(hash)
        reportedWaiting.remove(hash)
        refusedByConnection.remove(hash)
        // Nothing left for this peer: the next message to it starts fresh.
        if !pendingOutbound.contains(where: { $0.destinationHash == peer }) {
            staleRouteWaits.removeValue(forKey: peer)
            unansweredRoutes.removeValue(forKey: peer)
        }
    }

    /// One look at one queued message: try it if it is due.
    ///
    /// - Returns: whether it is finished with, and leaves the queue.
    private func tryDelivery(of hash: Data, linkFailed: inout Bool) async -> Bool {
        // As it stands before anything below suspends.
        let queued = pendingOutbound[hash: hash]

        // Check if message already delivered
        if queued.state == .delivered {
            return true
        }

        // Check if message cancelled
        if queued.state == .cancelled {
            notifyFailure(queued, reason: .invalidStateTransition(from: .outbound, to: .cancelled))
            return true
        }

        // Check if message rejected (terminal — mirrors python
        // LXMRouter.py:2552-2556: `state == REJECTED` removes
        // from `pending_outbound` and fires the failed callback).
        // The most common source is
        // `handlePropagationSignalingPacket` setting `.rejected`
        // on an ERROR_INVALID_STAMP from the propagation node;
        // `handleOutboundResourceFailed` also sets `.rejected`
        // on a DIRECT-path resource REJECTED conclusion
        // (LXMessage.py:597). Without this guard the rejected
        // message would fall into the per-method `switch` below
        // and burn the retry budget on a known-terminal message.
        //
        // notifyFailure is intentionally NOT called here: the
        // signal handler / resource handler that set `.rejected`
        // is responsible for delegate notification (it has the
        // failure reason context — stampValidationFailed vs
        // resource REJECTED — that `processOutbound` does not).
        if queued.state == .rejected {
            return true
        }

        // Check if message has been pending too long (prevents crash loops from stuck messages)
        let messageAge = outboundAge(queued)
        if messageAge > maxOutboundAge {
            pendingOutbound[hash: hash].state = .failed
            let expiredMsg = pendingOutbound[hash: hash]
            failedOutbound.append(expiredMsg)
            Task.detached { [database] in
                try? await database.updateMessageState(id: expiredMsg.hash, state: .failed)
            }
            let destHex = expiredMsg.destinationHash.prefix(8).map { String(format: "%02x", $0) }.joined()
            routerLogger.warning("Message expired (age=\(Int(messageAge))s): dest=\(destHex)")
            notifyFailure(expiredMsg, reason: .maxAttemptsExceeded)
            return true
        }

        // Direct attempts spent, and a propagation node is set: hand the
        // message to the node instead of failing it. Sideband's
        // `try_propagation_on_fail`. Without this a message queued as
        // direct while a path existed never reached the mailbox once the
        // path went away (Day and iPad mini, 14 Dec 2026).
        if queued.deliveryAttempts >= attemptLimit(queued),
           handToPropagation(of: hash, afterFailure: true) {
            return false
        }

        // Check if max delivery attempts exceeded
        if queued.deliveryAttempts >= attemptLimit(queued) {
            pendingOutbound[hash: hash].state = .failed
            let failedMsg = pendingOutbound[hash: hash]
            failedOutbound.append(failedMsg)

            // Update database
            Task.detached { [database] in
                try? await database.updateMessageState(id: failedMsg.hash, state: .failed)
            }

            // Notify delegate with the error that actually burned the
            // budget, falling back to the generic reason when the last
            // throw was not an LXMFError (or when the message aged out
            // without ever being attempted).
            notifyFailure(failedMsg, reason: lastDeliveryError[failedMsg.hash] ?? .maxAttemptsExceeded)
            lastDeliveryError.removeValue(forKey: failedMsg.hash)
            return true
        }

        // Nothing to carry it is not an attempt. The message stays pending.
        if !carrierAvailable {
            if carrierWaitReported.insert(hash).inserted {
                reportedWaiting.insert(hash)
                notifyDeferred(queued, attempt: queued.deliveryAttempts,
                               retryIn: Self.PROCESSING_INTERVAL, reason: Self.WAITING_FOR_CONNECTION)
            }
            return false
        }

        // Check if should attempt delivery now
        let destHex = queued.destinationHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        let shouldAttempt = await shouldAttemptDelivery(queued)
        if !shouldAttempt {
            return false
        }

        // The first dial went unanswered. A new route is tried at once;
        // without one by the end of the wait it is the mailbox, and a message
        // that may not use it goes on as before.
        let recipient = queued.destinationHash
        if queued.method == .direct, unansweredRoutes[recipient] != nil {
            if await hasNewRoute(recipient) {
                linkBackoff[recipient] = nil
            } else if let until = linkBackoff[recipient], until > Date() {
                // Queued behind the message that dialled: the same wait.
                pendingOutbound[hash: hash].nextDeliveryAttempt = until
                pendingOutbound[hash: hash].awaitingPath = true
                reportedWaiting.insert(hash)
                notifyDeferred(pendingOutbound[hash: hash], attempt: queued.deliveryAttempts,
                               retryIn: until.timeIntervalSinceNow, reason: Self.WAITING_FOR_ROUTE)
                return false
            } else if handToPropagation(of: hash, afterFailure: true) {
                return false
            } else {
                unansweredRoutes[recipient] = nil
            }
        }

        // An attempt that never reached the network is not an attempt. With
        // no path, ask for one and look again later, doubling the wait so a
        // slow link is not asked every few seconds for a day. A path
        // arriving ends the wait early (`shouldAttemptDelivery`).
        //
        // An opportunistic message keeps its pathless tries first, counted
        // as they always were; this takes over at the pass where the
        // opportunistic branch below would have asked for the path.
        //
        // A message for the mailbox needs a path to the propagation node,
        // not to its recipient, and waits for that the same way. With no
        // node set it goes on to the propagated branch, which waits for one.
        let pathlessTry = pendingOutbound[hash: hash].method == .opportunistic
            && pendingOutbound[hash: hash].deliveryAttempts + 1 < Self.MAX_PATHLESS_TRIES
        // The other way round too: a message for a mailbox this device
        // cannot reach goes direct once the recipient itself is reachable.
        // Two messages on the mini sat "Waiting for a Route…" for a day,
        // waiting on a path to a mailbox it would never hear again, while a
        // live link to their recipient carried newer messages past them.
        // Not straight after a direct try failed, though: see `mayGoDirect`.
        if pendingOutbound[hash: hash].method == .propagated, mayGoDirect(pendingOutbound[hash: hash]),
           let node = outboundPropagationNode, await !hasPath(node),
           await hasPath(pendingOutbound[hash: hash].destinationHash) {
            pendingOutbound[hash: hash].method = .direct
            pendingOutbound[hash: hash].awaitingPath = false
            routerLogger.info("Mailbox unreachable, recipient reachable: sending \(destHex) direct")
        }
        // Nor does a message that has been waiting go to the mailbox once the
        // recipient turns up. A first text to a new contact waits for their
        // announce, which brings their keys and the route together; it went to
        // the mailbox a second later, past a phone that was open.
        let looked = recipientLooks.remove(hash) != nil
        if pendingOutbound[hash: hash].method == .propagated, looked || pathWaits[hash] != nil,
           propagationFallback, mayGoDirect(pendingOutbound[hash: hash]),
           await hasPath(pendingOutbound[hash: hash].destinationHash) {
            pendingOutbound[hash: hash].method = .direct
            pendingOutbound[hash: hash].tryPropagationOnFail = true
            pendingOutbound[hash: hash].awaitingPath = false
            routerLogger.info("The recipient turned up: sending \(destHex) direct")
        }
        let pathTarget = pendingOutbound[hash: hash].method == .propagated
            ? outboundPropagationNode : pendingOutbound[hash: hash].destinationHash
        // A message for the mailbox can be handed over only once it can be
        // encrypted to its recipient. With no keys for them at all, ask the
        // network for their path — the answer carries their announce, and
        // so their keys — rather than spending the budget on attempts that
        // can only throw "no path". Only asking for the node's path, which
        // this device already had, is why such a message never left: it ran
        // out its eight tries without one request for the recipient.
        var waitTarget: Data?
        if pendingOutbound[hash: hash].method == .propagated,
           await recipientIdentity(for: pendingOutbound[hash: hash].destinationHash) == nil {
            waitTarget = pendingOutbound[hash: hash].destinationHash
        } else if let pathTarget, await !hasPath(pathTarget) {
            waitTarget = pathTarget
        } else if pendingOutbound[hash: hash].method == .propagated, !propagationCostIsKnown {
            // The answer to a path request is the node's announce, which says
            // what a stamp costs.
            waitTarget = pathTarget
        }
        let needsMailbox = pendingOutbound[hash: hash].method == .propagated && waitTarget != nil
            && waitTarget == outboundPropagationNode
        if pendingOutbound[hash: hash].method == .propagated, waitTarget == nil { mailboxSilentSince = nil }
        if let waitTarget, !pathlessTry {
            // The first path request has had its wait and found nothing.
            // (Build 51, 8ee1e58: a direct message goes to the mailbox.)
            let left = await directTimeLeft(for: pendingOutbound[hash: hash])
            if pathWaits[hash] != nil || left == 0, handToPropagation(of: hash) {
                pathWaits[hash] = nil
                return false
            }
            let wait = min(pathWaits[hash].map { $0 * 2 } ?? Self.PATH_REQUEST_WAIT, Self.MAX_PATH_REQUEST_WAIT)
            pathWaits[hash] = wait
            requestPath(waitTarget, automated: true)
            // A message for a mailbox that can't be found goes direct once its
            // recipient has a path, so look for them as well.
            let recipient = pendingOutbound[hash: hash].destinationHash
            if pendingOutbound[hash: hash].method == .propagated, waitTarget != recipient, await !hasPath(recipient) {
                requestPath(recipient, automated: true)
            }
            let pause = await min(wait, routeWait(within: left) ?? wait)
            pendingOutbound[hash: hash].nextDeliveryAttempt = Date().addingTimeInterval(pause)
            pendingOutbound[hash: hash].awaitingPath = true
            reportedWaiting.insert(hash)
            // Named only once the mailbox has had time to answer.
            var reason = Self.WAITING_FOR_ROUTE
            if needsMailbox {
                let since = mailboxSilentSince ?? Date()
                mailboxSilentSince = since
                if Date().timeIntervalSince(since) >= Self.PATH_REQUEST_WAIT { reason = Self.WAITING_FOR_MAILBOX }
            }
            notifyDeferred(pendingOutbound[hash: hash], attempt: pendingOutbound[hash: hash].deliveryAttempts,
                           retryIn: pause, reason: reason)
            return false
        }
        pathWaits[hash] = nil
        if reportedWaiting.remove(hash) != nil {
            notifyDeferred(pendingOutbound[hash: hash], attempt: pendingOutbound[hash: hash].deliveryAttempts,
                           retryIn: 0, reason: Self.ATTEMPT_STARTED)
        }

        // Increment delivery attempts
        pendingOutbound[hash: hash].deliveryAttempts += 1
        pendingOutbound[hash: hash].awaitingPath = false
        let started = Date()

        // Attempt delivery based on method
        var finished = false
        do {
            switch pendingOutbound[hash: hash].method {
            case .opportunistic:
                // Opportunistic delivery: single packet via transport
                let destHashHex = pendingOutbound[hash: hash].destinationHash.prefix(8).map { String(format: "%02x", $0) }.joined()
                routerLogger.info("Processing opportunistic to \(destHashHex), attempts=\(self.pendingOutbound[hash: hash].deliveryAttempts)")

                // Check if we need path and don't have one
                let hasPathForOpp = await hasPath(pendingOutbound[hash: hash].destinationHash)

                if pendingOutbound[hash: hash].deliveryAttempts >= Self.MAX_PATHLESS_TRIES, !hasPathForOpp {
                    // Request path and wait
                    requestPath(pendingOutbound[hash: hash].destinationHash, automated: true)
                    _ = await scheduleAttempt(of: hash, towards: pendingOutbound[hash: hash].destinationHash, pathRequest: true)
                } else {
                    // Attempt send (copy out for inout async call, then write back)
                    routerLogger.debug("Calling sendOpportunistic for \(destHashHex)")
                    var msg = pendingOutbound[hash: hash]
                    try await sendOpportunistic(&msg)
                    pendingOutbound[hash: hash] = msg
                    reapplyCancel(hash)
                    routerLogger.info("sendOpportunistic completed for \(destHashHex)")
                    finished = true

                    let snapshot = pendingOutbound[hash: hash]
                    if snapshot.state == .sent {
                        try? await database.markAwaitingProof(id: hash, state: .sent, attempts: snapshot.deliveryAttempts)
                    }
                }

            case .direct:
                // Direct delivery: over link
                let destHashHex = pendingOutbound[hash: hash].destinationHash.prefix(8).map { String(format: "%02x", $0) }.joined()
                let hasPathToRecipient = await hasPath(pendingOutbound[hash: hash].destinationHash)
                let attempt = pendingOutbound[hash: hash].deliveryAttempts
                routerLogger.info("Direct delivery: dest=\(destHashHex), hasPath=\(hasPathToRecipient), attempt=\(attempt)")
                routerLogger.debug("Checking path to \(destHashHex), hasPath=\(hasPathToRecipient)")
                let peer = pendingOutbound[hash: hash].destinationHash
                let backedOff = linkBackoff[peer].map { Date() < $0 } ?? false
                if linkFailed || backedOff {
                    // A link attempt to this peer already failed — either a
                    // sibling message paid the establishment timeout earlier
                    // in this pass, or one did within the last
                    // `PATH_REQUEST_WAIT` seconds in an earlier pass.
                    // Charging this message for the same answer is the
                    // multiplication the in-pass set was added to remove;
                    // `linkBackoff` carries that fact across the one-second
                    // gap between passes, where it used to be forgotten.
                    //
                    // The attempt increment is undone: the budget exists to
                    // count tries against the network, and this message
                    // never reached it. So this can delay an attempt but can
                    // never fail a message.
                    pendingOutbound[hash: hash].deliveryAttempts -= 1
                    let left = await directTimeLeft(for: pendingOutbound[hash: hash])
                    if left == 0, handToPropagation(of: hash, afterFailure: true) { return false }
                    let pause = await routeWait(within: left) ?? Self.PATH_REQUEST_WAIT
                    pendingOutbound[hash: hash].nextDeliveryAttempt = Date().addingTimeInterval(pause)
                    notifyDeferred(pendingOutbound[hash: hash],
                                   attempt: pendingOutbound[hash: hash].deliveryAttempts,
                                   retryIn: pause,
                                   reason: linkFailed
                                       ? "link to this peer already failed on this pass"
                                       : "link to this peer failed moments ago")
                } else if hasPathToRecipient {
                    // Attempt link-based send (copy out for inout async call)
                    routerLogger.info("Starting sendDirect to \(destHashHex)")
                    var msg = pendingOutbound[hash: hash]
                    do {
                        try await sendDirect(&msg)
                    } catch {
                        // Record before rethrowing, so the siblings behind
                        // this one in the same pass are spared the wait —
                        // and so is anything queued to this peer before the
                        // backoff expires. `getOrEstablishLink` clears the
                        // backoff the moment a link to this peer does come
                        // up, so a peer that wakes is not held off.
                        //
                        // Both records are set on any `sendDirect` throw,
                        // not only an establishment timeout, which is the
                        // predicate the in-pass set already used. A throw
                        // from packing or encryption is not evidence about
                        // the peer, but the cost of treating it as such is
                        // one deferral that spends no attempt budget.
                        // Cancelled once the link was up: that says nothing
                        // about the peer, so it is not recorded as a link failure.
                        if isCancelled(msg.hash) {
                            pendingOutbound[hash: hash] = msg
                            reapplyCancel(hash)
                            throw error
                        }
                        linkFailed = true
                        linkBackoff[pendingOutbound[hash: hash].destinationHash] =
                            Date().addingTimeInterval(Self.PATH_REQUEST_WAIT)
                        pendingOutbound[hash: hash] = msg
                        reapplyCancel(hash)
                        throw error
                    }
                    pendingOutbound[hash: hash] = msg
                    reapplyCancel(hash)
                    routerLogger.info("sendDirect completed to \(destHashHex)")
                    finished = true

                    // DB persistence policy mirrors the PROPAGATED
                    // branch's two-path treatment. Greptile flagged
                    // (PR #7 round 5) that the previous unconditional
                    // `Task.detached { .sent }` here left a large
                    // DIRECT resource transfer with the DB at `.sent`
                    // immediately after `sendDirect` returned — even
                    // though the resource was still in flight. A
                    // crash before RESOURCE_PRF arrived would leave
                    // the message "sent" on disk with no
                    // re-enqueue, and the recipient would never get
                    // it.
                    //
                    // Now branched the same way as PROPAGATED
                    // (LXMRouter.swift:805-842):
                    //   - sendDirect's small-packet path returns
                    //     with state=.sent; persist `.sent` via
                    //     `updateMessageState` (state-column only).
                    //   - sendDirect's resource path returns with
                    //     state=.sending; persist `.outbound` via
                    //     full-record `saveMessage` so
                    //     `deliveryAttempts` is carried into the DB
                    //     and a crash between here and the
                    //     resource callback re-enqueues the
                    //     message at the right attempt count.
                    // Both writes are awaited inside the actor so
                    // the callback writes (`.delivered` for
                    // success, `.outbound` again for re-enqueue,
                    // `.rejected`/`.cancelled` for terminals) are
                    // strictly serialized after this one. Without
                    // the await, a fast RESOURCE_PRF could land
                    // its `.delivered` write before this
                    // `.outbound` write and get clobbered.
                    let snapshot = pendingOutbound[hash: hash]
                    if snapshot.state == .sending {
                        var outboundSnapshot = snapshot
                        outboundSnapshot.state = .outbound
                        if !isCancelled(snapshot.hash) { try? await database.saveMessage(outboundSnapshot) }
                    } else {
                        if !isCancelled(hash) {
                            // With the attempts it has used: a relaunch
                            // before the proof comes picks it up from here.
                            try? await database.markAwaitingProof(id: hash, state: snapshot.state,
                                                                  attempts: snapshot.deliveryAttempts)
                        }
                    }
                } else {
                    // Need path first
                    routerLogger.notice("No path to \(destHashHex), requesting path")
                    requestPath(pendingOutbound[hash: hash].destinationHash, automated: true)
                    let wait = await scheduleAttempt(of: hash, towards: pendingOutbound[hash: hash].destinationHash, pathRequest: true)
                    notifyDeferred(pendingOutbound[hash: hash],
                                   attempt: pendingOutbound[hash: hash].deliveryAttempts,
                                   retryIn: wait,
                                   reason: "no path yet — path requested")
                }

            case .propagated:
                let destHashHex = pendingOutbound[hash: hash].destinationHash.prefix(8).map { String(format: "%02x", $0) }.joined()

                guard let nodeHash = outboundPropagationNode else {
                    // Propagation node not yet configured - don't count as attempt, retry soon
                    //
                    // Note this is the one path that does NOT age out: the
                    // undo means the budget never advances, so a message
                    // here retries every three seconds indefinitely. That is
                    // deliberate — the node is expected to arrive — but it
                    // is exactly the shape that looks like a hang from
                    // outside, so it is reported like every other deferral.
                    pendingOutbound[hash: hash].deliveryAttempts -= 1  // Undo increment
                    pendingOutbound[hash: hash].nextDeliveryAttempt = Date().addingTimeInterval(3)
                    notifyDeferred(pendingOutbound[hash: hash],
                                   attempt: pendingOutbound[hash: hash].deliveryAttempts,
                                   retryIn: 3,
                                   reason: "waiting for a propagation node to be set")
                    break
                }

                let hasPathToNode = await hasPath(nodeHash)

                if hasPathToNode {
                    var msg = pendingOutbound[hash: hash]
                    try await sendPropagated(&msg)
                    pendingOutbound[hash: hash] = msg
                    reapplyCancel(hash)
                    finished = true

                    // Mirror python LXMRouter.py:2675-2728 +
                    // LXMessage.send() (LXMessage.py:498-512):
                    // PROPAGATED+RESOURCE leaves message.state =
                    // .sending in memory until the resource-
                    // completion callback (handlePropagationAccepted
                    // / handleOutboundResourceFailed) fires when
                    // RESOURCE_PRF or a resource-conclusion is
                    // received. Persisting `.sent` unconditionally
                    // here would lie to consumers (background
                    // fetch, app re-launch) about a message whose
                    // upload may still fail — they would skip the
                    // retry and the message would be silently
                    // stuck.
                    //
                    // The small-packet branch of sendPropagated
                    // (LXMRouter+Propagation.swift:202-207) DOES
                    // await proof inline before returning and
                    // sets message.state = .sent there, so only
                    // for the resource path is the in-memory
                    // state still .sending at this point.
                    //
                    // DB-persistence policy for the resource path:
                    // we deliberately do NOT persist `.sending` to
                    // the DB. `loadPendingOutbound()` filters
                    // strictly on `state == .outbound`
                    // (LXMFDatabase.swift:459-468), so a `.sending`
                    // row is invisible to the restart queue and a
                    // crash during the in-flight window (this
                    // detached write → resource callback) would
                    // permanently strand the message.
                    //
                    // Instead we persist a full message record
                    // with state `.outbound` (safe fallback —
                    // restart-recoverable) and the CURRENT
                    // `deliveryAttempts` count. The in-flight
                    // callbacks (handlePropagationAccepted,
                    // handleOutboundResourceFailed) overwrite this
                    // with the real terminal state when they fire.
                    // Using `saveMessage` (full record) rather
                    // than `updateMessageState` (state column
                    // only) is load-bearing — without persisting
                    // `deliveryAttempts`, a resource-failure
                    // re-enqueue via `handleOutboundResourceFailed`
                    // would reload `deliveryAttempts = 0` from the
                    // DB and effectively grant unlimited retries,
                    // bypassing `MAX_DELIVERY_ATTEMPTS`.
                    // ORDERING NOTE — awaited (not detached) on
                    // purpose. The matching `.sent` write in
                    // `handlePropagationAccepted` is also awaited
                    // inside the actor, so the two are serialized
                    // by the actor's mailbox: this `.outbound`
                    // write completes before `handlePropagationAccepted`
                    // can run, so a fast RESOURCE_PRF can NEVER
                    // observe its `.sent` write being clobbered
                    // by a late-landing `.outbound` write. If
                    // either of these is changed back to
                    // `Task.detached`, the race greptile flagged
                    // (4/5 round, PR #7) returns:
                    //
                    //   T0: processOutbound detaches `.outbound`
                    //   T1: sendPropagated returns
                    //   T2: RESOURCE_PRF arrives (fast network)
                    //   T3: handlePropagationAccepted detaches `.sent`
                    //   T4: global executor runs `.sent` before
                    //       `.outbound` (no order guarantee)
                    //   T5: next launch: `.outbound` row → re-send
                    //       of an already-propagated message.
                    //
                    // The DB write is cheap (single-row UPDATE on
                    // GRDB's serial write pool) and the actor
                    // suspension during this `await` is bounded —
                    // any queued mailbox work (including
                    // `handlePropagationAccepted` triggered by an
                    // already-in-flight RESOURCE_PRF callback)
                    // simply runs after the await, preserving the
                    // observable order.
                    let snapshot = pendingOutbound[hash: hash]
                    if snapshot.state == .sending {
                        // Resource path: in-memory state is still
                        // `.sending` because RESOURCE_PRF hasn't
                        // arrived yet. Persist `.outbound` (NOT
                        // `.sending` — see policy comment above)
                        // via full-record `saveMessage` so
                        // `deliveryAttempts` is carried into the
                        // DB. `handlePropagationAccepted` (or
                        // `handleOutboundResourceFailed`) will
                        // overwrite this row when the callback
                        // fires. On crash before either callback,
                        // restart re-loads the `.outbound` row
                        // and retries.
                        var outboundSnapshot = snapshot
                        outboundSnapshot.state = .outbound
                        if !isCancelled(snapshot.hash) { try? await database.saveMessage(outboundSnapshot) }
                    } else {
                        // Small-packet path (sendPropagated set
                        // `state = .sent` after `waitForPacketProof`
                        // returned true — see
                        // LXMRouter+Propagation.swift:204-206).
                        // No callback will fire to overwrite the
                        // DB; this write IS the terminal state.
                        // Use `updateMessageState` (state column
                        // only) — `deliveryAttempts` need not be
                        // re-persisted because the message is
                        // already removed from `pendingOutbound`
                        // and there's no retry path that would
                        // re-read it.
                        //
                        // Greptile round 4 (P1) caught a bug here
                        // where the previous unconditional
                        // `saveMessage(.outbound)` clobbered the
                        // `.sent` state for small-packet successes,
                        // causing duplicate-propagation on restart.
                        mailboxCopies.removeAll { $0.hash == hash }
                        refusedStamps.remove(hash)
                        sharedRefusals[hash] = nil
                        if !isCancelled(hash) { try? await database.markInMailbox(id: hash) }
                    }
                } else {
                    requestPath(nodeHash, automated: true)
                    let wait = await scheduleAttempt(of: hash, towards: nodeHash, pathRequest: true)
                    notifyDeferred(pendingOutbound[hash: hash],
                                   attempt: pendingOutbound[hash: hash].deliveryAttempts,
                                   retryIn: wait,
                                   reason: "no path to the propagation node yet — path requested")
                }

            default:
                // Unknown method, skip
                break
            }
        } catch where dialNeverConnected.remove(pendingOutbound[hash: hash].destinationHash) != nil
                    && pendingOutbound[hash: hash].method == .direct {
            // The link never came up: the route is stale, the peer was not
            // tested. Not an attempt (the increment above is undone), and
            // not retried at once: the wait doubles each time, so a
            // message to a peer that is off asks a slow link for a path
            // every ten minutes, not every few seconds, until it is aged
            // out. Reported as what it is, waiting for a route.
            let peer = pendingOutbound[hash: hash].destinationHash
            var wait = min(staleRouteWaits[peer].map { $0 * 2 } ?? Self.PATH_REQUEST_WAIT,
                           Self.MAX_PATH_REQUEST_WAIT)
            staleRouteWaits[peer] = wait
            if unansweredRoutes[peer]?.nothingElseUp == true {
                if mayUseMailbox(pendingOutbound[hash: hash]) {
                    wait = Self.NEWER_ROUTE_WAIT
                } else {
                    unansweredRoutes[peer] = nil
                }
            } else if unansweredRoutes[peer] != nil,
                      let short = await routeWait(within: directTimeLeft(for: pendingOutbound[hash: hash])) {
                wait = short
            }
            // Siblings queued to this peer are held off for the same time,
            // so a backlog is not a dial every few seconds.
            linkBackoff[peer] = Date().addingTimeInterval(wait)
            pendingOutbound[hash: hash].deliveryAttempts -= 1
            let retry = unansweredRoutes[peer] != nil
            if !retry, handToPropagation(of: hash, afterFailure: true) { return false }
            pendingOutbound[hash: hash].nextDeliveryAttempt = Date().addingTimeInterval(wait)
            // Not `awaitingPath`: a path ends that wait at once, and the
            // path that just failed us is the kind a hub keeps answering
            // with. Only the clock, or a connection coming up, ends this.
            // The exception is the one retry over a new route, which
            // `hasNewRoute` ends, and it does not count that kind.
            pendingOutbound[hash: hash].awaitingPath = retry
            reportedWaiting.insert(hash)
            notifyDeferred(pendingOutbound[hash: hash], attempt: pendingOutbound[hash: hash].deliveryAttempts,
                           retryIn: wait, reason: Self.WAITING_FOR_ROUTE)
        } catch {
            let target = pendingOutbound[hash: hash].method == .propagated
                ? (outboundPropagationNode ?? pendingOutbound[hash: hash].destinationHash)
                : pendingOutbound[hash: hash].destinationHash
            let refused = Self.neverLeft(error)
            if refused, await !routeStands(target, since: started) {
                // The route's own connection would not take it, and the
                // transport has dropped that route and asked for another
                // over one that works. Nothing was tried against the
                // network, so it was not an attempt. The answer ends the
                // wait by arriving. When the next route is refused as well,
                // it is the mailbox for a message that may use it, and the
                // clock alone for one that may not.
                //
                // A refusal that left the route standing is the only
                // connection there is refusing, and counts as it always did.
                let peer = pendingOutbound[hash: hash].destinationHash
                let before = staleRouteWaits[peer]
                var wait = min(before.map { $0 * 2 } ?? Self.PATH_REQUEST_WAIT, Self.MAX_PATH_REQUEST_WAIT)
                staleRouteWaits[peer] = wait
                pendingOutbound[hash: hash].deliveryAttempts -= 1
                if before != nil, handToPropagation(of: hash, afterFailure: true) { return false }
                if let short = await routeWait(within: directTimeLeft(for: pendingOutbound[hash: hash])) {
                    // The end of this wait is the mailbox, not another one.
                    wait = short
                    unansweredRoutes[peer] = UnansweredRoutes()
                }
                if before == nil { linkBackoff[peer] = nil }
                pendingOutbound[hash: hash].nextDeliveryAttempt = Date().addingTimeInterval(wait)
                pendingOutbound[hash: hash].awaitingPath = before == nil
                reportedWaiting.insert(hash)
                notifyDeferred(pendingOutbound[hash: hash], attempt: pendingOutbound[hash: hash].deliveryAttempts,
                               retryIn: wait, reason: Self.WAITING_FOR_ROUTE)
                return finished
            }
            if refused { refusedByConnection.insert(hash) }

            // Kept so the eventual `.failed` can say what actually went
            // wrong rather than "attempts exceeded". Only LXMFError is
            // recorded: a rethrow from ReticulumSwift is not one of these
            // cases and there is no honest case to map it onto, so those
            // still surface as `.maxAttemptsExceeded`.
            if let lxmfError = error as? LXMFError {
                lastDeliveryError[hash] = lxmfError
            }

            // Delivery failed, will retry on next cycle
            // Schedule retry with exponential backoff
            let backoffSeconds = await scheduleAttempt(
                of: hash, towards: target, pathRequest: false,
                floor: min(Double(pendingOutbound[hash: hash].deliveryAttempts) * Self.PATH_REQUEST_WAIT, 300.0))
            let destHex = pendingOutbound[hash: hash].destinationHash.prefix(8).map { String(format: "%02x", $0) }.joined()
            routerLogger.error("Delivery failed for \(destHex): \(error.localizedDescription), retrying in \(backoffSeconds)s")
            notifyDeferred(pendingOutbound[hash: hash],
                           attempt: pendingOutbound[hash: hash].deliveryAttempts,
                           retryIn: backoffSeconds,
                           reason: error.localizedDescription)
        }
        return finished
    }

    /// Arm the next timed pass, replacing any re-arm already outstanding.
    ///
    /// An empty queue arms nothing: an idle pump should cost nothing at all, and
    /// the next `kickOutbound` starts it again. This is the only place the
    /// one-second cadence is created, so the chain can never fork.
    private func scheduleNextPass() {
        pumpRearmTask?.cancel()
        pumpRearmTask = nil
        guard !isShutdown, !pendingOutbound.isEmpty else { return }
        pumpRearmTask = Task { [weak self] in
            try? await Task.sleep(for: .seconds(Self.PROCESSING_INTERVAL))
            guard !Task.isCancelled else { return }
            // Clear the handle *before* running the pass. Cancelling a task from
            // inside itself would set the cancellation flag on the pass that is
            // about to run, and `waitForLinkActive` polls with
            // `try? await Task.sleep` — which returns instantly once cancelled,
            // turning a patient wait into a busy spin.
            await self?.releasePumpRearmHandle()
            await self?.processOutbound()
        }
    }

    /// Forget the re-arm handle without cancelling it.
    ///
    /// Called by the re-arm task itself once it has woken; see the note in
    /// `scheduleNextPass` for why it must not cancel itself.
    private func releasePumpRearmHandle() {
        pumpRearmTask = nil
    }

    /// Ask the pump to look at the queue, without waiting for it.
    ///
    /// This is what every external caller wants: a new send, a resource-failure
    /// re-enqueue, startup with a restored queue. None of them need the pass's
    /// result, and waiting for one is expensive — a pass attempts *every* due
    /// message, including inline link waits of `6 + 6 × hops` seconds for peers
    /// that are not answering, so `await processOutbound()` from a send meant
    /// the composer held for the whole queue's worth of other people's
    /// timeouts before the user's own bubble appeared.
    ///
    /// Delivery semantics are unchanged: the pass still runs immediately (no
    /// sleep), so the first attempt for the message just enqueued happens in
    /// that same pass — the caller simply does not stand there for it.
    ///
    /// It goes through `pumpRearmTask` like the timer does, so a kick can never
    /// leave a second chain behind it.
    public func kickOutbound() {
        guard !isShutdown else { return }
        // Everybody with something queued is being tried already, and the next
        // pass is armed. Counted so the diagnostic can tell a busy pump from a
        // dead one.
        if activePasses > 0, pendingOutbound.allSatisfy({ busyPeers.contains($0.destinationHash) }) {
            processingSkipsSinceRead += 1
            processingSkipsTotal += 1
            return
        }
        pumpRearmTask?.cancel()
        pumpRearmTask = Task { [weak self] in
            guard !Task.isCancelled else { return }
            await self?.releasePumpRearmHandle()
            await self?.processOutbound()
        }
    }

    // MARK: - Utility Methods

    /// Clean expired entries from duplicate detection cache.
    ///
    /// Removes entries older than DUPLICATE_CACHE_EXPIRY (1 hour).
    private func cleanDuplicateCache() {
        let now = Date()
        let expiry = Self.DUPLICATE_CACHE_EXPIRY
        let cutoff = now.addingTimeInterval(-expiry)

        let before = deliveredTransientIDs.count
        deliveredTransientIDs = deliveredTransientIDs.filter { (_, timestamp) in
            timestamp >= cutoff
        }
        // Only touch the disk when the memory sweep actually removed something.
        // At a 180-day window that is rare, and this runs on every inbound
        // message.
        guard deliveredTransientIDs.count != before else { return }
        let database = self.database
        Task.detached { try? await database.pruneDeliveredTransientIDs(before: cutoff) }
    }

    /// Notify delegate of message failure.
    ///
    /// - Parameters:
    ///   - message: Failed message
    ///   - reason: Error causing failure
    /// `internal` (was `private`) so cross-file extensions in this module
    /// can fire delegate failure callbacks. Specifically
    /// `LXMRouter+Propagation`'s ERROR_INVALID_STAMP signal handler needs
    /// to notify the delegate when the propagation node rejects a stamp.
    internal func notifyFailure(_ message: LXMessage, reason: LXMFError) {
        if let wrapper = delegateWrapper, let delegate = wrapper.delegate {
            Task { @MainActor in
                delegate.router(self, didFailMessage: message, reason: reason)
            }
        }
    }

    /// Notify the delegate that an attempt was deferred and will be retried.
    ///
    /// Every caller sits on a path that previously left no trace outside
    /// os_log. See `LXMRouterDelegate.router(_:didDeferDelivery:...)`.
    internal func notifyDeferred(_ message: LXMessage,
                                 attempt: Int,
                                 retryIn: TimeInterval,
                                 reason: String) {
        if let wrapper = delegateWrapper, let delegate = wrapper.delegate {
            let limit = attemptLimit(message)
            Task { @MainActor in
                delegate.router(self, didDeferDelivery: message,
                                attempt: attempt, of: limit,
                                retryIn: retryIn, reason: reason)
            }
        }
    }

    /// Notify delegate of message state update.
    ///
    /// - Parameter message: Message with updated state
    public func notifyUpdate(_ message: LXMessage) {
        if let wrapper = delegateWrapper, let delegate = wrapper.delegate {
            Task { @MainActor in
                delegate.router(self, didUpdateMessage: message)
            }
        }
    }

    // MARK: - Delivery Proof Handling

    /// Handle delivery proof received for a sent message.
    ///
    /// Updates the message state to `.delivered` in the database and notifies
    /// the delegate to trigger UI refresh (single checkmark → double checkmark).
    ///
    /// - Parameter messageHash: The LXMF message hash (32 bytes)
    public func handleDeliveryProofReceived(messageHash: Data) async {
        let hashHex = messageHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        routerLogger.notice("Delivery proof received for message \(hashHex, privacy: .public)")

        // Update database state to delivered.
        //
        // ORDERING NOTE — awaited (not detached) on purpose. The
        // matching `.outbound` write in processOutbound's DIRECT
        // resource branch (LXMRouter.swift:DIRECT case) is also
        // awaited inside the actor. Because both writes run on the
        // actor's serial mailbox, the `.outbound` write always
        // completes before this function can run — so a fast
        // RESOURCE_PRF can never observe its `.delivered` write being
        // clobbered by a late-landing `.outbound` write. Mirrors the
        // same fix applied to `handlePropagationAccepted` (PR #7
        // greptile round 4).
        if !isCancelled(messageHash) { try? await database.updateMessageState(id: messageHash, state: .delivered) }

        // Its timer has nothing left to do, and a copy queued to go again,
        // because this proof was slow, need not go.
        awaitingLinkProof.removeValue(forKey: messageHash)
        directRests.removeValue(forKey: messageHash)
        for i in pendingOutbound.indices where pendingOutbound[i].hash == messageHash && !isCancelled(messageHash) {
            pendingOutbound[i].state = .delivered
        }

        // They answered, so whatever is still queued to them should go now
        // rather than sit out a backoff learned when they could not be reached.
        // Without this an older message stayed "Waiting for a Route…" above
        // newer ones marked Delivered (#132), until its doubled wait ran out.
        if let delivered = try? await database.getMessage(id: messageHash) {
            peerProvedReachable(delivered.destinationHash)
        }

        // A ticket that arrived need not be sent again for a day.
        // Python: LXMRouter.py:2764-2768.
        if let index = ticketCarriers.firstIndex(where: { $0.hash == messageHash }) {
            let destination = ticketCarriers.remove(at: index).destination
            tickets.noteDelivered(to: destination, now: Date().timeIntervalSince1970)
            saveTickets()
        }

        // Notify delegate for UI refresh
        if let wrapper = delegateWrapper, let delegate = wrapper.delegate {
            let hash = messageHash
            Task { @MainActor in
                delegate.router(self, didConfirmDelivery: hash)
            }
        }
    }

    /// Handle outbound resource transfer completion (RESOURCE_PRF received).
    ///
    /// Called by `LXMFOutboundResourceHandler` when a resource proof is
    /// received. Looks up the corresponding message hash and routes to
    /// the right terminal-state handler based on whether the resource
    /// was a DIRECT delivery (state advances to `.delivered`) or a
    /// PROPAGATED upload (state advances to `.sent` only — propagation
    /// nodes ack the upload, not the recipient's receipt).
    ///
    /// Mirrors python `LXMessage.__as_resource` (LXMF/LXMessage.py:635-
    /// 651) which wires DIFFERENT resource callbacks per method:
    ///   - DIRECT path: `RNS.Resource(packed, destination,
    ///     callback=self.__resource_concluded, ...)` → on COMPLETE
    ///     `__mark_delivered` (LXMessage.py:556-566) → state=DELIVERED.
    ///   - PROPAGATED path: `RNS.Resource(propagation_packed, link,
    ///     callback=self.__propagation_resource_concluded, ...)` → on
    ///     COMPLETE `__mark_propagated` (LXMessage.py:568-578) →
    ///     state=SENT.
    ///
    /// Without this distinction, large PROPAGATED messages (which use
    /// Resource transfer because they exceed `LINK_PACKET_MDU` = 431
    /// bytes) incorrectly advance to DELIVERED in the iOS UI, claiming
    /// the recipient acked delivery — but the sender NEVER learns when
    /// the recipient syncs the message down from the propagation node.
    /// Tyler observed this as "PROPAGATED messages show double
    /// checkmark" on the iOS UI 2026-05-10.
    ///
    /// - Parameter resourceHash: The 32-byte resource hash
    public func handleResourceTransferComplete(resourceHash: Data) async {
        let resHex = resourceHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        guard let messageHash = pendingResourceDeliveries.removeValue(forKey: resourceHash) else {
            routerLogger.info("Resource \(resHex, privacy: .public) completed but no pending message mapping")
            return
        }
        let msgHex = messageHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        offerWaits.removeValue(forKey: messageHash)
        directRests.removeValue(forKey: messageHash)

        if pendingPropagationResources.remove(resourceHash) != nil {
            // PROPAGATED resource transfer — python `__mark_propagated`.
            routerLogger.info("Resource \(resHex, privacy: .public) → message \(msgHex, privacy: .public), marking sent (propagation node ack)")
            await handlePropagationAccepted(messageHash: messageHash)
        } else {
            // DIRECT resource transfer — python `__mark_delivered`.
            routerLogger.info("Resource \(resHex, privacy: .public) → message \(msgHex, privacy: .public), marking delivered (recipient ack)")
            await handleDeliveryProofReceived(messageHash: messageHash)
        }
    }

    /// Handle outbound resource transfer FAILURE (resource concluded
    /// in any non-`.complete` state — `.failed`, `.rejected`,
    /// `.cancelled`, etc.).
    ///
    /// Mirrors python `LXMessage.__resource_concluded`
    /// (LXMF/LXMessage.py:592-601) for the DIRECT path and
    /// `__propagation_resource_concluded` (LXMessage.py:603-609) for
    /// the PROPAGATED path. Critical responsibilities:
    ///
    ///   1. Reclaim the swift-port-introduced map state
    ///      (`pendingResourceDeliveries`, `pendingPropagationResources`).
    ///      Python uses LXMessage object lifetime instead and has
    ///      nothing to clean up; we externalized the tracking so we
    ///      now have lifetime obligations python doesn't.
    ///   2. Advance message state per python's per-method semantics:
    ///      - DIRECT, resource state == .rejected → state = `.rejected`
    ///        (python `LXMessage.py:597` sets `state = REJECTED`).
    ///      - DIRECT, other non-complete (and not cancelled) →
    ///        state = `.outbound` for retry, and the link is torn
    ///        down first (python `LXMessage.py:598-601`). This used
    ///        to skip the teardown on the theory that the link layer
    ///        would notice by itself, with a note to re-add it "if a
    ///        follow-up bug shows the link sticks around in a bad
    ///        state across retries". Build 24 was that bug: see the
    ///        teardown below.
    ///      - PROPAGATED, any non-complete (and not cancelled) →
    ///        state = `.outbound` (python `LXMessage.py:607-609`
    ///        does not distinguish REJECTED from other failures on
    ///        the propagation path; everything retries via the
    ///        outbound queue).
    ///
    /// Without this method, `resourceConcluded` returned early on
    /// non-complete states and the maps grew without bound across the
    /// router's lifetime; if the same resource hash were ever to
    /// re-complete (highly unlikely but not impossible), the wrong
    /// per-method state handler would fire.
    ///
    /// - Parameters:
    ///   - resourceHash: 32-byte resource hash from the failed transfer.
    ///   - resourceState: Terminal `ResourceState` reported by reticulum-swift.
    ///   - unanswered: The recipient never asked for a part and never refused.
    public func handleOutboundResourceFailed(
        resourceHash: Data, resourceState: ResourceState, link: Link? = nil, unanswered: Bool = false,
        neverOffered: Bool = false
    ) async {
        let resHex = resourceHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        let wasPropagation = pendingPropagationResources.remove(resourceHash) != nil
        guard let messageHash = pendingResourceDeliveries.removeValue(forKey: resourceHash) else {
            routerLogger.info("Outbound resource \(resHex, privacy: .public) failed (\(String(describing: resourceState))) but no pending message mapping; entries reclaimed (none found)")
            return
        }
        // Cancelled while it was in flight: not retried, and its row not rewritten.
        if isCancelled(messageHash) {
            pendingPropagationSends.removeAll { $0 == messageHash }
            offerWaits.removeValue(forKey: messageHash)
            directRests.removeValue(forKey: messageHash)
            return
        }
        let msgHex = messageHash.prefix(8).map { String(format: "%02x", $0) }.joined()

        // Drain `pendingPropagationSends` here too — the resource path
        // pushed this hash in `sendPropagated` before sendResource and
        // we kept it through the in-flight window so an
        // `ERROR_INVALID_STAMP` signal could correlate. Now that the
        // resource has terminally concluded (failure path), the FIFO
        // entry must come out so a subsequent send's hash isn't
        // mis-popped by a stray signal. Mirrors python's implicit
        // cleanup via the link's `for_lxmessage` going out of scope on
        // link teardown. Only meaningful for `wasPropagation`; DIRECT
        // resources never push into this FIFO.
        if wasPropagation {
            pendingPropagationSends.removeAll { $0 == messageHash }
        }

        // Compute the new LXMessage state per python's per-method
        // semantics. Python `LXMessage.py:592-609` guards the retry
        // path with `if self.state != CANCELLED` on BOTH the DIRECT
        // (`__resource_concluded`, line 598) and PROPAGATED
        // (`__propagation_resource_concluded`, line 607) paths —
        // meaning `.cancelled` is terminal and the message is NOT
        // re-queued for retry. The DIRECT path additionally treats
        // `RNS.Resource.REJECTED` as a distinct terminal state
        // (LXMessage.py:597). Greptile review (4/5 confidence)
        // flagged the earlier swift port for retrying on `.cancelled`,
        // which would silently burn the retry budget on a
        // peer-cancelled transfer.
        let newState: LXMessageState
        let isTerminal: Bool
        // Tracks whether the signal handler has already fired
        // `didFailMessage` for this hash (via the
        // `pendingPropagationRejections` short-circuit branch below).
        // The terminal block uses this to suppress a duplicate notify.
        var alreadyNotifiedBySignalHandler = false
        if resourceState == .cancelled {
            // Python: state stays whatever the sender already set it
            // to (typically CANCELLED if the sender cancelled, or some
            // other state if peer cancelled mid-transfer). Persist
            // `.cancelled` so the DB reflects the terminal outcome.
            newState = .cancelled
            isTerminal = true
            routerLogger.info("Outbound resource \(resHex, privacy: .public) → message \(msgHex, privacy: .public) cancelled; terminal (no retry per python LXMessage.py:598/607)")
        } else if wasPropagation && pendingPropagationRejections.contains(messageHash) {
            // Stamp-rejected PROPAGATED resource: the propagation node
            // already sent `ERROR_INVALID_STAMP` over the link's packet
            // callback, `handlePropagationSignalingPacket` has set
            // `.rejected` in the DB AND fired `didFailMessage`. The
            // resource transfer is now concluding (typically `.failed`
            // because the PN dropped the connection or the link is
            // tearing down) — without this guard we'd overwrite the
            // DB row with `.outbound` and re-enqueue for retry, which:
            //   (a) burns retry attempts on a stamp config that won't
            //       change (the PN's `outbound_propagation_node` cost
            //       is config-driven; the same stamp will be rejected
            //       again next attempt), and
            //   (b) fires repeated `didFailMessage` notifications,
            //       spamming any UI consumer that listens for delivery
            //       failures.
            //
            // Python ref: `LXMessage.py:603-609` only guards against
            // `state != CANCELLED`, so python's resource-conclusion
            // would actually clobber `REJECTED` with `OUTBOUND` —
            // but python's `pending_outbound.remove` (LXMRouter.py:
            // 2552-2556 REJECTED check) detaches the LXMessage from the
            // outbound queue before the resource callback fires, so
            // the late `state = OUTBOUND` write is a no-op on a
            // dangling object reference. Swift's port has no such
            // detachment: `handleOutboundResourceFailed` reloads the
            // message from the DB and re-appends to `pendingOutbound`
            // (see "PROPAGATED resource path re-enqueue mechanism" in
            // port-deviations.md), so the `.outbound` write actually
            // takes effect. This rejection-set check restores the
            // equivalent terminal-state semantics.
            //
            // `isTerminal = true` routes to the terminal block below,
            // but we suppress the duplicate `didFailMessage` notify
            // there (the signal handler already fired it with
            // `.stampValidationFailed`, which is the more accurate
            // reason than the resource-failure path's
            // "resource transfer rejected by peer").
            newState = .rejected
            isTerminal = true
            alreadyNotifiedBySignalHandler = true
            pendingPropagationRejections.remove(messageHash)
            routerLogger.info("Outbound PROPAGATED resource \(resHex, privacy: .public) → message \(msgHex, privacy: .public) concluded \(String(describing: resourceState)) AFTER stamp rejection; terminal (.rejected), skipping re-enqueue")
        } else if wasPropagation {
            // Python LXMessage.py:607-609: any non-complete (and not
            // cancelled, handled above) → state=OUTBOUND for retry.
            newState = .outbound
            isTerminal = false
            routerLogger.info("Outbound PROPAGATED resource \(resHex, privacy: .public) → message \(msgHex, privacy: .public) failed (\(String(describing: resourceState))); marking outbound for retry")
        } else {
            // Python LXMessage.py:596-601 (DIRECT): REJECTED is its
            // own terminal state; everything else (and not cancelled,
            // handled above) gets OUTBOUND for retry.
            if resourceState == .rejected {
                newState = .rejected
                isTerminal = true
            } else {
                newState = .outbound
                isTerminal = false
            }
            routerLogger.info("Outbound DIRECT resource \(resHex, privacy: .public) → message \(msgHex, privacy: .public) failed (\(String(describing: resourceState))); → \(String(describing: newState))")
        }

        // Tear the link down before anything can retry over it (python
        // `LXMessage.py:600` and `:608`, `resource.link.teardown()`).
        //
        // A transfer that failed on a link is the strongest evidence
        // there is that the link is dead — most often because the TCP
        // socket under it was replaced and the hub now drops everything
        // on it — and yet the link still reads `.active` until it goes
        // stale, up to twelve minutes later. `getOrEstablishLink` reuses
        // any `.active` link, so without this every retry went back into
        // the same dead link and failed the same way until the attempt
        // budget ran out: the build 24 report of a medium photo that
        // would not send over the Internet. Closed, the next attempt
        // finds it terminal, drops it, and builds a fresh one.
        //
        // Before the re-enqueue below, which kicks the outbound pump:
        // closing after it would leave a window where that pass reuses
        // the link this is about to close. Only on a retry — a rejected
        // or cancelled transfer is the peer answering, which a live link
        // does.
        if newState == .outbound, let link {
            await link.close()
        }

        // Persist the new state synchronously here so the in-memory
        // re-enqueue below (if applicable) can read back a consistent
        // record. Errors are non-fatal — the in-memory state on the
        // re-enqueued LXMessage is the authoritative driver for the
        // next `processOutbound` tick; DB persistence is for
        // cross-launch durability and any retry on app re-launch.
        do {
            try await database.updateMessageState(id: messageHash, state: newState)
        } catch {
            routerLogger.error("Failed to persist failed-resource state for \(msgHex, privacy: .public): \(error)")
        }

        // Re-enqueue retryable failures into `pendingOutbound`.
        //
        // Without this step, `processOutbound` had already removed the
        // message from the in-memory queue via `indicesToRemove`
        // (LXMRouter.swift:~660) BEFORE the resource conclusion
        // callback fires — there's no periodic DB→queue reload, so a
        // failed resource transfer would silently disappear from the
        // retry queue until the next app launch.
        //
        // For `.outbound`-bound retries we reload the LXMessage from
        // the DB (it has the freshly-written `.outbound` state and
        // the original packed payload), bump `deliveryAttempts` +
        // `nextDeliveryAttempt` so the next `processOutbound` tick
        // doesn't immediately re-fire and burn the retry budget, then
        // append + kick processing.
        //
        // Terminal states (`.rejected` for DIRECT, `.cancelled` for
        // either path) skip the re-enqueue — python treats both as
        // end-of-line. The DB row stays with the terminal state for
        // the UI to render (and for any background-fetch / app-
        // re-launch consumer to see).
        if isTerminal {
            offerWaits.removeValue(forKey: messageHash)
            directRests.removeValue(forKey: messageHash)
            // Terminal resource conclusion (`.cancelled` either path,
            // `.rejected` DIRECT-only). The message was already
            // removed from `pendingOutbound` by `processOutbound`'s
            // `indicesToRemove` after `sendDirect`/`sendPropagated`
            // returned, so `processOutbound`'s `.cancelled` /
            // `.rejected` guards never see it. The delegate's
            // `didFailMessage` would therefore never fire for these
            // cases without an explicit notify here.
            //
            // Python ref: `LXMessage.py:596-598` (DIRECT REJECTED) and
            // `LXMessage.py:598/607` (CANCELLED for either path) set
            // the terminal state AND then fire the user's failed/
            // delivery callback inline. Swift's split (callback fires
            // here, removed-from-queue elsewhere) requires the
            // explicit notify to match observable behavior.
            //
            // We reconstruct a lightweight LXMessage snapshot from
            // the DB so the delegate gets a recognizable message
            // object. If the DB lookup fails we still notify with a
            // placeholder so the delegate isn't silently starved.
            let reason: LXMFError
            switch newState {
            case .rejected:
                reason = .propagationFailed("resource transfer rejected by peer")
            case .cancelled:
                reason = .invalidStateTransition(from: .sending, to: .cancelled)
            default:
                // Defensive — only .rejected and .cancelled set
                // isTerminal=true above.
                reason = .invalidStateTransition(from: .sending, to: newState)
            }
            if alreadyNotifiedBySignalHandler {
                // `handlePropagationSignalingPacket` already fired
                // `didFailMessage` with the more accurate
                // `.stampValidationFailed` reason when the
                // ERROR_INVALID_STAMP signal arrived. The resource is
                // only concluding now (likely `.failed` from the link
                // teardown that follows a stamp rejection); firing a
                // second `didFailMessage` here would double-notify any
                // UI consumer. Skip the notify but keep the
                // terminal-state DB write above and the early return
                // below so the message stays out of the re-enqueue
                // path.
                routerLogger.debug("\(msgHex, privacy: .public) terminal (.rejected) via stamp rejection; signal handler already notified delegate")
            } else if let terminalMsg = try? await database.getMessage(id: messageHash) {
                notifyFailure(terminalMsg, reason: reason)
            } else {
                routerLogger.warning("\(msgHex, privacy: .public) terminal (\(String(describing: newState))) but DB lookup failed; delegate notify skipped")
            }
            routerLogger.debug("\(msgHex, privacy: .public) is terminal (\(String(describing: newState))); skipping re-enqueue")
            return
        }

        do {
            guard var msg = try await database.getMessage(id: messageHash) else {
                routerLogger.warning("Cannot re-enqueue \(msgHex, privacy: .public): DB lookup returned nil")
                return
            }
            // State is .outbound (already persisted above). Don't bump
            // `deliveryAttempts` here — `processOutbound` increments it
            // at line ~584 when it actually attempts delivery. Bumping
            // here too would double-count and hit MAX_DELIVERY_ATTEMPTS
            // (=8) in half the expected cycles.
            //
            // MAX_DELIVERY_ATTEMPTS budget integrity: the persisted
            // `deliveryAttempts` we just reloaded reflects the in-flight
            // attempt that just failed, because `processOutbound`'s
            // PROPAGATED+RESOURCE branch now `saveMessage`s the full
            // record (with the post-increment count) before scheduling
            // the resource transfer. Without that full-record write the
            // reload would see `deliveryAttempts = 0` and effectively
            // grant unlimited retries per resource failure. See
            // `port-deviations.md` (sub-deviation under "processOutbound
            // optimistic queue removal").
            //
            // Backoff via `nextDeliveryAttempt` ensures the re-enqueued
            // message doesn't immediately retry on the next
            // `processOutbound` tick. Mirrors python
            // `LXMRouter.py:2638/2645/2700` which schedules the next
            // attempt at `time.time() + PATH_REQUEST_WAIT` (flat — no
            // per-attempt scaling). `processOutbound`'s catch-block
            // backoff at line ~699 (which DOES scale per attempt) does
            // not fire for callback-arrived resource failures because
            // `sendPropagated` already returned successfully and the
            // failure is reported asynchronously via the resource
            // callback path — that scaling is therefore not load-
            // bearing for this code path. If persistent resource
            // failures need wider spacing in future, both this site
            // and the catch-block scaling should be re-aligned
            // together (and a unified deviation note added).
            msg.state = .outbound
            // Stretched to a round trip on a slow first hop (LXMF 1.2.0
            // `schedule_attempt`), with this port's flat wait as the floor.
            let target = msg.method == .propagated ? (outboundPropagationNode ?? msg.destinationHash) : msg.destinationHash
            let plan = await attemptSchedule(towards: target, pathRequest: false, floor: Self.PATH_REQUEST_WAIT)
            msg.nextDeliveryAttempt = Date().addingTimeInterval(plan.wait)
            msg.maxDeliveryAttempts = plan.limit
            if movedTransfers[messageHash] == true {
                // Nothing went wrong, so there is nothing to wait out or count.
                movedTransfers[messageHash] = false
                msg.nextDeliveryAttempt = Date()
                msg.deliveryAttempts = max(0, msg.deliveryAttempts - 1)
                pendingOutbound.append(msg)
                routerLogger.info("\(msgHex, privacy: .public) moves to a faster connection")
            } else if unanswered, !wasPropagation {
                // The link came up and the offer met silence: a phone short of
                // room for it, or with the app in the background, stays quiet
                // because a refusal would end the message. So it is not an
                // attempt, and the wait doubles instead. Only the age limit
                // ends it. A refusal still ends it at once, above.
                let last = offerWaits[messageHash]
                let wait = max(plan.wait, min(last.map { $0 * 2 } ?? Self.PATH_REQUEST_WAIT, Self.MAX_OFFER_WAIT))
                offerWaits[messageHash] = wait
                msg.deliveryAttempts = max(0, msg.deliveryAttempts - 1)
                msg.nextDeliveryAttempt = Date().addingTimeInterval(wait)
                try? await database.updateDeliveryAttempts(id: messageHash, attempts: msg.deliveryAttempts)
                pendingOutbound.append(msg)
                // Silence twice: a mailbox that has room for it will do.
                if last != nil, pendingOutbound.filter({ $0.hash == messageHash }).count == 1,
                   handToPropagation(of: messageHash, afterFailure: true) {
                    offerWaits.removeValue(forKey: messageHash)
                } else {
                    notifyDeferred(msg, attempt: msg.deliveryAttempts, retryIn: wait, reason: Self.WAITING_FOR_ANSWER)
                }
                routerLogger.info("\(msgHex, privacy: .public) offered, no answer; next offer in \(Int(wait))s")
            } else if neverOffered {
                // The link closed on the transfer ahead of it. Nobody was
                // asked to take this one, so it is not an attempt.
                msg.deliveryAttempts = max(0, msg.deliveryAttempts - 1)
                try? await database.updateDeliveryAttempts(id: messageHash, attempts: msg.deliveryAttempts)
                pendingOutbound.append(msg)
                routerLogger.info("\(msgHex, privacy: .public) was still waiting for the link; queued again")
            } else {
                pendingOutbound.append(msg)
                routerLogger.info("\(msgHex, privacy: .public) re-enqueued for retry (attempts so far: \(msg.deliveryAttempts), next attempt in \(Int(Self.PATH_REQUEST_WAIT))s)")
            }
        } catch {
            routerLogger.error("Failed to re-enqueue \(msgHex, privacy: .public): \(error)")
            return
        }

        // Kick the processing loop so the re-enqueued message is
        // considered without waiting for a periodic tick. `kickOutbound`
        // spawns the pass itself, so this delegate-callback path's
        // lifetime is not extended — and, unlike the detached
        // `processOutbound()` this replaced, it goes through the single
        // re-arm handle and so cannot leave a second 1 Hz chain behind
        // it.
        kickOutbound()
    }

    /// Handle propagation-upload acceptance (RESOURCE_PRF from
    /// propagation node received, OR small-packet PROOF from
    /// propagation node received).
    ///
    /// Mirrors python `LXMessage.__mark_propagated` (LXMF/LXMessage.py
    /// :568-578) which sets `state = SENT, progress = 1.0` and fires
    /// the user's delivery callback. The user's callback is shared
    /// between direct and propagated paths in python — the SENT vs
    /// DELIVERED state distinction is what consumers (UI, etc.) read.
    ///
    /// - Parameter messageHash: The LXMF message hash (32 bytes)
    public func handlePropagationAccepted(messageHash: Data) async {
        let hashHex = messageHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        routerLogger.info("Propagation upload accepted for message \(hashHex, privacy: .public)")

        // No longer in flight, but not safe yet: a mailbox acknowledges a
        // large message when its bytes are in and checks the stamp after, so
        // a refusal can still follow. `acceptedUploads` keeps it findable.
        pendingPropagationSends.removeAll { $0 == messageHash }
        let link = uploadLinks.removeValue(forKey: messageHash)
        mailboxCopies.removeAll { $0.hash == messageHash }
        // Refused for good, and stored and reported so, before this was handled.
        if pendingPropagationRejections.remove(messageHash) != nil { return }
        if refusedInFlight.remove(messageHash) != nil {
            await sendToMailboxAgain(messageHash)
            return
        }
        let oldest = Date().addingTimeInterval(-Self.STAMP_CHECK_WINDOW)
        acceptedUploads.removeAll { $0.at < oldest || $0.hash == messageHash }
        acceptedUploads.append(AcceptedUpload(
            hash: messageHash, link: link, at: Date(),
            refusedBefore: refusedStamps.remove(messageHash) != nil,
            sharedRefusals: sharedRefusals.removeValue(forKey: messageHash) ?? 0))
        // Its answer to this one, handled before the acknowledgement was.
        if let link, closedUploadLinks.contains(link) {
            _ = await takeBackAccepted(over: link)
            return
        }

        // Update database state to sent (NOT delivered — see comment on
        // handleResourceTransferComplete + python LXMessage.py:568-578).
        //
        // ORDERING NOTE — awaited (not detached) on purpose. The
        // matching `.outbound` write in `processOutbound`'s
        // PROPAGATED+RESOURCE branch is also awaited inside the actor.
        // Because both writes run on the actor's serial mailbox, the
        // `.outbound` write always completes before this function can
        // run — so a fast RESOURCE_PRF can never observe its `.sent`
        // write being clobbered by a late-landing `.outbound` write.
        // See the matching comment at processOutbound's
        // PROPAGATED+RESOURCE site for the full race-and-fix narrative.
        if !isCancelled(messageHash) { try? await database.markInMailbox(id: messageHash) }

        // Notify delegate. We reuse `didConfirmDelivery` for the UI
        // refresh signal — the delegate's job is "this message's state
        // changed, reload it"; reading the new state is the consumer's
        // responsibility. Adding a separate `didConfirmPropagation`
        // delegate method would be a larger API change for no
        // additional information (consumers already read `.state` on
        // the reloaded message).
        if let wrapper = delegateWrapper, let delegate = wrapper.delegate {
            let hash = messageHash
            Task { @MainActor in
                delegate.router(self, didConfirmDelivery: hash)
            }
        }
    }

    // MARK: - Path Management

    /// Check if path exists for destination.
    ///
    /// - Parameter destinationHash: 16-byte destination hash
    /// - Returns: True if valid path exists
    public func hasPath(_ destinationHash: Data) async -> Bool {
        guard let pathTable = pathTable else { return false }
        return await pathTable.hasPath(for: destinationHash)
    }

    /// Request path for destination.
    ///
    /// - Parameters:
    ///   - destinationHash: 16-byte destination hash
    ///   - automated: whether this is the router's own retry machinery asking
    ///     rather than something the user did. Automated requests are subject
    ///     to `PATH_REQUEST_MI`; explicit ones are not — see
    ///     `ReticulumTransport.requestPath(for:automated:)`.
    public func requestPath(_ destinationHash: Data, automated: Bool = false) {
        guard let transport = transport else { return }
        Task {
            guard await self.claimPathRequest(destinationHash, automated: automated) else { return }
            await transport.requestPath(for: destinationHash, automated: automated)
        }
    }

    // MARK: - Medium-aware scheduling (LXMF 1.2.0)

    /// `max(PATH_REQUEST_WAIT, medium_path_timeout())` — LXMRouter.py:1766.
    func pathRequestWait() async -> TimeInterval {
        max(Self.PATH_REQUEST_WAIT, await transport?.mediumPathTimeout() ?? 0)
    }

    /// Whether a path request for this destination may go out now, recording
    /// it if so. LXMF 1.2.0 `request_path` (LXMRouter.py:1774-1787): with a slow
    /// interface online the same destination is not asked for again inside
    /// `PATH_REQUEST_DEBOUNCE`; otherwise inside `pathRequestWait()`.
    ///
    /// Only the router's own retries are held back. A request the user caused
    /// always goes out, for the reason `ReticulumTransport.requestPath` gives,
    /// and is recorded so the automated ones that follow do not repeat it.
    func claimPathRequest(_ destinationHash: Data, automated: Bool) async -> Bool {
        let lowest = await transport?.lowestInterfaceBitrate()
        let slow = lowest.map { $0 < Self.SLOW_INTERFACE_BITRATE } ?? false
        let window = slow ? Self.PATH_REQUEST_DEBOUNCE : await pathRequestWait()
        let now = Date()
        if automated, let last = pathRequestTimes[destinationHash], now.timeIntervalSince(last) < window {
            return false
        }
        pathRequestTimes = pathRequestTimes.filter { now.timeIntervalSince($0.value) < window }
        pathRequestTimes[destinationHash] = now
        return true
    }

    /// Whether the route held at `start` is still the one in the table. False
    /// once it is dropped, also when a better one has taken its place already.
    private func routeStands(_ destination: Data, since start: Date) async -> Bool {
        guard let route = await pathTable?.lookup(destinationHash: destination) else { return false }
        return route.timestamp < start
    }

    /// Whether there is a route worth dialling after `unansweredRoutes`: over
    /// another interface, from a newer announce, or from the peer itself. A
    /// hub's answer over the interface that just failed is most likely the same
    /// dead route, and repeats the announce that made it. With nothing else
    /// connected the dead route itself can still be in the table, so there only
    /// the first two count.
    private func hasNewRoute(_ destination: Data) async -> Bool {
        guard let route = await pathTable?.lookup(destinationHash: destination) else { return false }
        guard let failed = unansweredRoutes[destination] else { return true }
        return !failed.tried.contains(route.interfaceId) || route.latestEmissionTimestamp > failed.emitted
            || (route.hopCount <= 1 && !failed.nothingElseUp)
    }

    /// What is left of a message's time to find a direct way, starting the
    /// clock at the first call. Nil for one that has no such limit: it may not
    /// use the mailbox, or the mailbox is out of reach and would only be a
    /// second thing to wait for.
    ///
    /// A text to someone who had just closed Hail spent 116 s on routes that
    /// were dead: 12 s on the nearby one, then 102 s on one of 16 hops.
    func directTimeLeft(for message: LXMessage) async -> TimeInterval? {
        guard mayUseMailbox(message), fitsMailbox(message), await mailboxInReach(),
              await recipientIdentity(for: message.destinationHash) != nil else { return nil }
        if let until = directUntil[message.hash] { return max(0, until.timeIntervalSinceNow) }
        let time = Self.DIRECT_TIME + (await slowAnswerTime())
        directUntil[message.hash] = Date().addingTimeInterval(time)
        return time
    }

    /// How long to wait for another route, out of the time that is left.
    func routeWait(within left: TimeInterval?) async -> TimeInterval? {
        guard let left else { return nil }
        return min(left, Self.NEWER_ROUTE_WAIT + (await slowAnswerTime()))
    }

    /// The extra time an answer needs over the slowest radio connected, at most
    /// what makes `PATH_REQUEST_WAIT` of a wait. Zero without a radio.
    ///
    /// The time of one full packet, 500 bytes. A route request and the announce
    /// that answers it are about 300 together. It was two, which took a text for
    /// somebody who had closed Hail 17 s to reach the mailbox instead of 10.
    private func slowAnswerTime() async -> TimeInterval {
        guard let lowest = await transport?.lowestInterfaceBitrate(), lowest <= Self.RADIO_BITRATE else { return 0 }
        return min(Self.PATH_REQUEST_WAIT - Self.NEWER_ROUTE_WAIT, 500 * 8 / lowest)
    }

    /// First hops at or below this many bits per second are radios.
    public static let RADIO_BITRATE: Double = 50_000

    /// How long a dial for this message may go unanswered: `budget`, or less
    /// when the mailbox can take the message and the first hop is no radio.
    func dialTime(for message: LXMessage, hops: Int, budget: TimeInterval) async -> TimeInterval {
        guard let left = await directTimeLeft(for: message) else { return budget }
        if let bitrate = await transport?.firstHopBitrate(for: message.destinationHash),
           bitrate > 0, bitrate <= Self.RADIO_BITRATE { return budget }
        // A first dial to someone far away may use all of it.
        let far = hops > 2 && staleRouteWaits[message.destinationHash] == nil
        return min(budget, max(far ? left : min(left, Self.QUICK_DIAL), 3))
    }

    /// Whether the mailbox has a route over a connection that is up.
    private func mailboxInReach() async -> Bool {
        guard let node = outboundPropagationNode,
              let route = await pathTable?.lookup(destinationHash: node) else { return false }
        return await transport?.getInterface(id: route.interfaceId)?.state == .connected
    }

    /// Whether the mailbox takes a message of this size.
    private func fitsMailbox(_ message: LXMessage) -> Bool {
        guard let limit = propagationPerMessageLimit, let size = message.packed?.count else { return true }
        return size <= limit
    }

    /// Whether a direct message that finds no way may go to the mailbox. Not
    /// the next position of a location share: see `isPositionUpdate`.
    private func mayUseMailbox(_ message: LXMessage) -> Bool {
        (message.tryPropagationOnFail || propagationFallback) && message.method == .direct
            && outboundPropagationNode != nil && !message.isPositionUpdate
    }

    /// Whether a send failed on this device, before anything went out.
    static func neverLeft(_ error: Error) -> Bool {
        switch error {
        case TransportError.notConnected, TransportError.interfaceNotFound,
             TransportError.noInterfacesAvailable, TransportError.sendFailed,
             InterfaceError.notConnected, InterfaceError.sendFailed:
            return true
        default:
            return false
        }
    }

    /// Switch a direct message that asked for it to the propagation node, to
    /// be tried at once. False, and nothing changed, when it did not ask, is
    /// not direct, or no node is set. `afterFailure`: a direct try failed, as
    /// opposed to there being no route to try.
    func handToPropagation(of hash: Data, afterFailure: Bool = false) -> Bool {
        guard mayUseMailbox(pendingOutbound[hash: hash]) else { return false }
        // Too big for the node: it stays direct ("live only") and keeps
        // waiting for a route instead of being refused by the mailbox.
        guard fitsMailbox(pendingOutbound[hash: hash]) else { return false }
        pendingOutbound[hash: hash].method = .propagated
        if afterFailure {
            let wait = min(directRests[hash].map { $0.wait * 2 } ?? Self.PATH_REQUEST_WAIT, Self.MAX_PATH_REQUEST_WAIT)
            directRests[hash] = (wait, Date().addingTimeInterval(wait))
        }
        // Persist the switch too (Hail patch, Hail #183): the later writes
        // are state-only, so without this the row kept `direct` and a relaunch
        // read a mailbox send as a direct one still waiting.
        Task.detached { [database] in
            try? await database.updateMessageMethod(id: hash, method: .propagated)
        }
        pendingOutbound[hash: hash].deliveryAttempts = 0
        pendingOutbound[hash: hash].maxDeliveryAttempts = nil
        pendingOutbound[hash: hash].awaitingPath = false
        pendingOutbound[hash: hash].nextDeliveryAttempt = Date()
        notifyDeferred(pendingOutbound[hash: hash], attempt: 0, retryIn: 0, reason: Self.HANDED_TO_PROPAGATION)
        return true
    }

    /// Whether a message for a mailbox with no path may go direct instead. A
    /// recipient who announces and can't be linked to always has a path, so
    /// without a rest the message went back and forth every 15 s, its attempts
    /// starting over each time, until it was a day old (#387).
    private func mayGoDirect(_ message: LXMessage) -> Bool {
        let now = Date()
        return (directRests[message.hash]?.until ?? now) <= now
            && (linkBackoff[message.destinationHash] ?? now) <= now
    }

    /// `max_delivery_attempts` when the medium set one — LXMRouter.py:1789-1791.
    func attemptLimit(_ message: LXMessage) -> Int {
        message.maxDeliveryAttempts ?? Self.MAX_DELIVERY_ATTEMPTS
    }

    /// Set when a message is next tried, and how many tries it gets, from how
    /// long the medium takes to answer. LXMF 1.2.0 `schedule_attempt`
    /// (LXMRouter.py:1798-1809).
    ///
    /// After a path request the wait is `pathRequestWait()` and the message is
    /// marked as awaiting a path, which ends the wait early when one arrives.
    /// Otherwise the wait is the caller's own backoff (`floor`), stretched to
    /// one round trip over the first hop if that is longer.
    ///
    /// When a round trip is longer than `DELIVERY_RETRY_WAIT` the budget
    /// shrinks in proportion, to no fewer than three: on a slow radio eight
    /// attempts is eight transmissions the first answer has not had time to
    /// beat.
    ///
    /// - Returns: the wait and the budget, for the caller to apply. Returned
    ///   rather than written through `inout` because the transport is another
    ///   actor, and the queue may not be borrowed across that hop.
    func attemptSchedule(towards destinationHash: Data, pathRequest: Bool,
                         floor: TimeInterval = 0) async -> (wait: TimeInterval, limit: Int?) {
        let roundTrip: TimeInterval
        let wait: TimeInterval
        if pathRequest {
            roundTrip = await transport?.mediumPathTimeout() ?? 0
            wait = max(Self.PATH_REQUEST_WAIT, roundTrip)
        } else {
            roundTrip = await transport?.destinationRoundTrip(for: destinationHash) ?? 0
            wait = max(floor, roundTrip)
        }
        let limit = roundTrip > Self.DELIVERY_RETRY_WAIT
            ? max(3, Int((Double(Self.MAX_DELIVERY_ATTEMPTS) * Self.DELIVERY_RETRY_WAIT / roundTrip).rounded()))
            : nil
        return (wait, limit)
    }

    /// `attemptSchedule`, applied to the queued message.
    func scheduleAttempt(of hash: Data, towards destinationHash: Data,
                         pathRequest: Bool, floor: TimeInterval = 0) async -> TimeInterval {
        let plan = await attemptSchedule(towards: destinationHash, pathRequest: pathRequest, floor: floor)
        pendingOutbound[hash: hash].nextDeliveryAttempt = Date().addingTimeInterval(plan.wait)
        pendingOutbound[hash: hash].maxDeliveryAttempts = plan.limit
        if pathRequest { pendingOutbound[hash: hash].awaitingPath = true }
        return plan.wait
    }

    /// Persist pending message state to database.
    ///
    /// Batches all saves into a single detached Task to avoid memory accumulation
    /// from N captured message copies (important for large image messages).
    ///
    /// - Parameter onlyHashes: when non-nil, only the pending messages whose
    ///   hash is in this set are written. `processOutbound` passes the set of
    ///   messages whose `state` or `deliveryAttempts` actually changed during the
    ///   pass. Nil means "write everything", which is what an explicit external
    ///   save wants.
    ///
    /// The filter is the point. `saveMessage` writes the whole record —
    /// including the msgpack blob that carries attachments — inside a write
    /// transaction on the same database writer the transcript and the
    /// conversation list read through. Doing that for every pending message on
    /// every pass, which had no change detection at all, is why a queue that
    /// could not drain was felt as a stalling UI.
    ///
    /// A narrower statement in `LXMFDatabase` that updated only the retry
    /// bookkeeping columns would remove the remaining full-record writes for
    /// messages that were merely re-attempted; that file is outside this change.
    public func persistPendingState(onlyHashes: Set<Data>? = nil) async {
        guard !pendingOutbound.isEmpty else { return }
        let messages: [LXMessage]
        if let onlyHashes {
            guard !onlyHashes.isEmpty else { return }
            messages = pendingOutbound.filter { onlyHashes.contains($0.hash) }
        } else {
            messages = pendingOutbound  // Single copy of the array
        }
        // A cancelled message's row is the app's to delete; never write it back.
        // Awaited here, each one checked just before its write, so a cancel and
        // the app's delete that land meanwhile cannot be undone by a late upsert.
        for var message in messages where !isCancelled(message.hash) {
            // Stored as `.sending` it would be lost to a relaunch, which loads
            // only what is `.outbound`.
            if message.state == .sending { message.state = .outbound }
            try? await database.saveMessage(message)
        }
    }

    /// Check if delivery should be attempted for message.
    ///
    /// - Parameter message: Message to check
    /// - Returns: True if should attempt delivery now
    ///
    /// A message waiting on a path request is due as soon as the path exists,
    /// not when its wait runs out — LXMF 1.2.0 `attempt_due`
    /// (LXMRouter.py:1793-1796). Python has always had an announce handler
    /// that did this; this port never did, so a path that arrived a second
    /// after the request still cost the full `PATH_REQUEST_WAIT`.
    func shouldAttemptDelivery(_ message: LXMessage) async -> Bool {
        guard let nextAttempt = message.nextDeliveryAttempt else { return true }
        if Date() >= nextAttempt { return true }
        if recipientLooks.contains(message.hash) { return await hasPath(message.destinationHash) }
        guard message.awaitingPath else { return false }
        // Mailbox-bound and still without the recipient's keys: what it waits
        // for is the recipient's announce, not a path to the node it already has.
        if message.method == .propagated,
           await recipientIdentity(for: message.destinationHash) == nil {
            return await hasPath(message.destinationHash)
        }
        // Mailbox-bound with no way to the mailbox: a path to the recipient
        // makes it due, since the pass will then send it direct.
        if message.method == .propagated, mayGoDirect(message), let node = outboundPropagationNode,
           await !hasPath(node), await hasPath(message.destinationHash) {
            return true
        }
        // The cost ends this wait, not the path (`setPropagationStampCost`).
        if message.method == .propagated, !propagationCostIsKnown { return false }
        let target = message.method == .propagated
            ? (outboundPropagationNode ?? message.destinationHash)
            : message.destinationHash
        if message.method == .direct, unansweredRoutes[target] != nil { return await hasNewRoute(target) }
        return await hasPath(target)
    }
}

// MARK: - Physical Stats

/// Physical layer statistics for received messages.
///
/// Provides signal quality metrics from the physical transport layer.
public struct PhysicalStats: Sendable {
    /// Received Signal Strength Indicator (dBm)
    public var rssi: Double?

    /// Signal-to-Noise Ratio (dB)
    public var snr: Double?

    /// Link quality indicator (0.0 to 1.0)
    public var q: Double?

    /// Human-readable name of the interface that received this message
    public var receivingInterface: String?

    /// Hops the delivering packet took, Reticulum's way: 1 is a neighbour.
    /// Hail patch.
    public var hops: Int?

    public init(rssi: Double? = nil, snr: Double? = nil, q: Double? = nil,
                receivingInterface: String? = nil, hops: Int? = nil) {
        self.rssi = rssi
        self.snr = snr
        self.q = q
        self.receivingInterface = receivingInterface
        self.hops = hops
    }
}

private extension Array where Element == LXMessage {
    /// A message known to be queued. Only the pass that has claimed its
    /// recipient takes it out (`LXMRouter.busyPeers`), so for that pass it is
    /// here however long a send was suspended; its position may not be.
    subscript(hash hash: Data) -> LXMessage {
        get { self[firstIndex { $0.hash == hash }!] }
        set { self[firstIndex { $0.hash == hash }!] = newValue }
    }
}
