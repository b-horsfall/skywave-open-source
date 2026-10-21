// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  ResourceWatchdogTests.swift
//  ReticulumSwift
//
//  The recovery path this port never had.
//
//  reticulum-swift ported Resource's data path and left its watchdog out.
//  `PROOF_TIMEOUT`, `PART_TIMEOUT` and `RETRY_LIMIT` were declared from the
//  first version and read by nothing; `handleTimeout()` is called from one
//  place in the package and that place is a Request receipt, not a Resource.
//  So a transfer that lost a part, or a proof, or a peer, had no way back:
//  no error, no timeout, no callback, and a perfectly healthy link underneath.
//  On the phone that is an attachment stuck on "TX · QUEUED" until the app is
//  force-quit — which is what field testers reported, twice.
//
//  These tests pin the two halves that have to agree:
//
//   1. The receiver asks for more parts once per completed round, not once per
//      arriving part (Resource.py:907-937). The permissive gate that used to be
//      here spent a LoRa link's whole airtime budget re-requesting parts that
//      were still in flight.
//   2. A round that never completes because a part was lost is recovered by the
//      watchdog, and a peer that has genuinely gone away ends the transfer
//      instead of leaving it open forever.
//
//  Neither is safe alone. The strict gate without the watchdog stalls on the
//  first lost part; the watchdog without the strict gate is recovering from a
//  problem the storm was already papering over.
//

import XCTest
import CryptoKit
@testable import ReticulumSwift

final class ResourceWatchdogTests: XCTestCase {

    // MARK: - Harness

    /// A Link sufficient to own a Resource. No handshake, so no encryption
    /// token — enough for construction, inbound assembly and the watchdog.
    private func makeLink() throws -> Link {
        let identity = Identity()
        let dest = Destination(
            identity: identity, appName: "test", aspects: ["resource-watchdog"]
        )
        let encKey = Curve25519.KeyAgreement.PrivateKey().publicKey.rawRepresentation
        let sigKey = Curve25519.Signing.PrivateKey().publicKey.rawRepresentation
        let signaling = IncomingLinkRequest.encodeSignaling(
            mtu: 500, mode: LinkConstants.MODE_DEFAULT
        )
        var requestData = Data()
        requestData.append(encKey)
        requestData.append(sigKey)
        requestData.append(signaling)
        let header = PacketHeader(
            headerType: .header1,
            hasContext: false,
            transportType: .broadcast,
            destinationType: .single,
            packetType: .linkRequest,
            hopCount: 0
        )
        let lrPacket = Packet(
            header: header, destination: dest.hash, context: 0x00, data: requestData
        )
        let incoming = try IncomingLinkRequest(data: requestData, packet: lrPacket)
        return Link(incomingRequest: incoming, destination: dest, identity: identity)
    }

    /// Counts the RESOURCE_REQ packets a receiver puts on the wire.
    ///
    /// This is the instrument the storm regression needs: the defect is not
    /// visible in any state the resource exposes, only in how often it asks.
    private actor RequestCounter {
        private(set) var requests = 0
        private(set) var packets = 0
        private(set) var advertisements = 0
        func note(_ data: Data) {
            packets += 1
            if data.first == ResourcePacketContext.resourceRequest { requests += 1 }
            if data.first == ResourcePacketContext.resourceAdvertisement { advertisements += 1 }
        }
    }

    /// An inbound transfer, ready to receive parts, plus the pieces a test
    /// needs to feed it valid ones.
    private struct Inbound {
        let resource: Resource
        let stream: Data
        let partSize: Int
        let numParts: Int
        let counter: RequestCounter
    }

    private func makeInbound(
        payloadBytes: Int = 4_000, partSize: Int = 256
    ) async throws -> Inbound {
        let link = try makeLink()
        let plaintext = Data((0..<payloadBytes).map { UInt8($0 % 251) })
        let randomHash = Data([0x11, 0x22, 0x33, 0x44])

        var stream = Data()
        stream.append(randomHash)
        stream.append(plaintext)

        let numParts = (stream.count + partSize - 1) / partSize
        let hashmap = ResourceHashmap.generateHashmap(
            data: stream, partSize: partSize, randomHash: randomHash
        )

        var hashInput = plaintext
        hashInput.append(randomHash)

        let adv = ResourceAdvertisement(
            transferSize: stream.count,
            dataSize: stream.count,
            numParts: numParts,
            hash: Hashing.fullHash(hashInput),
            randomHash: randomHash,
            originalHash: Data(repeating: 0x00, count: 32),
            segmentIndex: 1,
            totalSegments: 1,
            requestId: nil,
            flags: ResourceFlags(encrypted: true, compressed: false, split: false),
            hashmapChunk: hashmap
        )

        let resource = Resource(advertisement: adv, link: link)
        let counter = RequestCounter()
        await resource.setSendCallback { data in await counter.note(data) }
        try await resource.accept()

        return Inbound(
            resource: resource, stream: stream,
            partSize: partSize, numParts: numParts, counter: counter
        )
    }

    private func part(_ index: Int, of inbound: Inbound) -> Data {
        let start = index * inbound.partSize
        let end = min(start + inbound.partSize, inbound.stream.count)
        return inbound.stream[start..<end]
    }

    // MARK: - The request gate

    /// A receiver asks for more parts once per completed round.
    ///
    /// The gate here used to be `outstanding < currentWindow`, which is true on
    /// almost every arrival. Combined with `beginRequestRound` replacing the
    /// outstanding count rather than adding to it, that produced one
    /// RESOURCE_REQ per received part — and because a request asks for every
    /// part still missing inside the window, each one re-asked for parts that
    /// were already on their way. On a bearer where a request costs airtime,
    /// that is the difference between a transfer that completes and one that
    /// congests the channel it is running over.
    func testReceiverAsksOncePerRoundNotOncePerPart() async throws {
        let inbound = try await makeInbound()
        let window = await inbound.resource.windowSize
        XCTAssertGreaterThan(window, 1, "A one-part window cannot show this defect")

        // `accept()` sends the opening request.
        let opening = await inbound.counter.requests
        XCTAssertEqual(opening, 1, "Accepting advertises exactly one request")

        // Deliver a full window. Only the last part completes the round.
        for index in 0..<window {
            _ = try await inbound.resource.handlePartPacket(part(index, of: inbound))
        }

        let after = await inbound.counter.requests
        XCTAssertEqual(
            after, opening + 1,
            """
            One request per completed round. \(after - opening) requests for \
            \(window) parts means the receiver is re-asking on every arrival, \
            and every one of those asks again for parts still in flight.
            """
        )
    }

    /// The same claim over several rounds, so a fix that merely delays the
    /// storm by one part does not pass.
    func testRequestCountTracksRoundsNotParts() async throws {
        let inbound = try await makeInbound()

        var delivered = 0
        while delivered < 16 && delivered < inbound.numParts {
            _ = try await inbound.resource.handlePartPacket(part(delivered, of: inbound))
            delivered += 1
        }

        let requests = await inbound.counter.requests

        // The defect's signature is exact: one request per part. Anything at or
        // near `delivered` is the storm, whatever the window happened to do.
        XCTAssertLessThan(
            requests, delivered,
            """
            \(requests) requests for \(delivered) parts. A receiver that asks \
            as often as it receives is re-asking for parts already in flight.
            """
        )

        // And the bound the round structure implies: a window that starts at
        // WINDOW_INITIAL and only grows cannot need more rounds than that,
        // plus the opening request.
        let ceiling = delivered / ResourceConstants.WINDOW_INITIAL + 1
        XCTAssertLessThanOrEqual(
            requests, ceiling,
            "\(requests) requests for \(delivered) parts exceeds the \(ceiling) a growing window allows"
        )
    }

    // MARK: - Receiver recovery

    /// The strict gate's other half: a round that loses a part must be
    /// recovered by the watchdog, or the transfer stops for good.
    ///
    /// This is the test that would fail if the watchdog were removed and the
    /// gate left strict — which is exactly the trap the two changes together
    /// avoid, and the reason neither may be landed alone.
    func testALostPartIsReRequestedByTheWatchdog() async throws {
        let inbound = try await makeInbound()
        let window = await inbound.resource.windowSize

        // Every part of the round but one. The round never completes, so the
        // gate correctly stays shut and nothing more is asked for.
        for index in 0..<(window - 1) {
            _ = try await inbound.resource.handlePartPacket(part(index, of: inbound))
        }
        let beforeWatchdog = await inbound.counter.requests
        XCTAssertEqual(beforeWatchdog, 1, "An incomplete round must not ask again on its own")

        let outstanding = await inbound.resource.outstandingCount
        XCTAssertGreaterThan(outstanding, 0, "The lost part is still outstanding")

        // Well past the part deadline.
        let outcome = await inbound.resource.watchdogTick(
            now: Date().addingTimeInterval(600), rtt: 1.0
        )
        XCTAssertEqual(outcome, .retried)

        let afterWatchdog = await inbound.counter.requests
        XCTAssertEqual(
            afterWatchdog, beforeWatchdog + 1,
            "The watchdog is what asks again when a round cannot complete itself"
        )
    }

    /// A healthy receiver is left alone. A watchdog that fires early is worse
    /// than none: it re-requests parts that are simply in flight.
    func testWatchdogIsSilentWhileRequestsAreStillYoung() async throws {
        let inbound = try await makeInbound()
        let outcome = await inbound.resource.watchdogTick(now: Date(), rtt: 1.0)
        XCTAssertEqual(outcome, .idle)
        let asked = await inbound.counter.requests
        XCTAssertEqual(asked, 1, "Nothing extra was asked for")
    }

    /// A receiver whose peer has gone away gives up rather than retrying
    /// forever. Sixteen retries is Python's `MAX_RETRIES`.
    func testReceiverGivesUpAfterItsRetryBudget() async throws {
        let inbound = try await makeInbound()
        var now = Date()
        var outcomes: [Resource.WatchdogOutcome] = []

        // Stop at the conclusion. Ticking past it returns `.idle`, which is
        // correct behaviour on a terminal resource and would hide the result.
        while outcomes.last != .failed && outcomes.count <= ResourceConstants.RETRY_LIMIT + 2 {
            now = now.addingTimeInterval(600)
            outcomes.append(await inbound.resource.watchdogTick(now: now, rtt: 1.0))
        }

        XCTAssertEqual(
            outcomes.last, .failed,
            "A transfer whose peer stopped answering must end, not hang"
        )
        let endedTerminal = await inbound.resource.state.isTerminal
        XCTAssertTrue(
            endedTerminal,
            "and it must end in a terminal state, which is what fires resourceConcluded"
        )
        XCTAssertEqual(
            outcomes.filter { $0 == .retried }.count, ResourceConstants.RETRY_LIMIT,
            "Every retry in the budget is spent before giving up"
        )
    }

    /// A terminal resource is inert. The link sweeps every resource it owns on
    /// a timer, so this runs on already-concluded transfers routinely.
    func testWatchdogDoesNothingOnceTerminal() async throws {
        let inbound = try await makeInbound()
        var now = Date()
        for _ in 0...(ResourceConstants.RETRY_LIMIT + 2) {
            now = now.addingTimeInterval(600)
            _ = await inbound.resource.watchdogTick(now: now, rtt: 1.0)
        }
        let terminal = await inbound.resource.state.isTerminal
        XCTAssertTrue(terminal)

        let after = await inbound.resource.watchdogTick(
            now: now.addingTimeInterval(6_000), rtt: 1.0
        )
        XCTAssertEqual(after, .idle)
    }

    // MARK: - Sender recovery

    /// An advertisement nobody answers must conclude.
    ///
    /// This is the sender-side half of the stuck attachment. LXMF listens for
    /// `resourceConcluded` in order to re-queue the message
    /// (`handleOutboundResourceFailed`), and until a resource could reach a
    /// terminal state that callback never fired — so the message sat at
    /// `.sending` with nothing behind it.
    func testUnansweredAdvertisementConcludesInsteadOfHanging() async throws {
        let link = try makeLink()
        let resource = Resource(data: Data(repeating: 0x5A, count: 8_000), link: link)
        let inboundFlag = await resource.isInbound
        XCTAssertFalse(inboundFlag)

        // Reach `.advertised` without a wire: `sendAdvertisement` needs a
        // prepared, encryptable resource and this link has no token.
        try await resource.transitionState(to: .queued)
        try await resource.transitionState(to: .advertised)

        var now = Date()
        var last: Resource.WatchdogOutcome = .idle
        var ticks = 0
        while last != .failed && ticks <= ResourceConstants.RETRY_LIMIT + 2 {
            now = now.addingTimeInterval(600)
            last = await resource.watchdogTick(now: now, rtt: 1.0)
            ticks += 1
        }

        XCTAssertEqual(last, .failed)
        let senderTerminal = await resource.state.isTerminal
        XCTAssertTrue(
            senderTerminal,
            "A sender that nobody ever answered has to conclude, or the message never retries"
        )
    }

    /// A sender that has sent everything and received no proof concludes too.
    func testMissingProofConcludes() async throws {
        let link = try makeLink()
        let resource = Resource(data: Data(repeating: 0x33, count: 8_000), link: link)

        try await resource.transitionState(to: .queued)
        try await resource.transitionState(to: .advertised)
        try await resource.transitionState(to: .transferring)
        try await resource.transitionState(to: .awaitingProof)

        var now = Date()
        var last: Resource.WatchdogOutcome = .idle
        var ticks = 0
        while last != .failed && ticks <= ResourceConstants.RETRY_LIMIT + 2 {
            now = now.addingTimeInterval(600)
            last = await resource.watchdogTick(now: now, rtt: 1.0)
            ticks += 1
        }

        XCTAssertEqual(last, .failed)
        let finalState = await resource.state
        XCTAssertEqual(finalState, .failed)
    }

    /// Deadlines scale with the link. A LoRa link's RTT is two orders of
    /// magnitude above Wi-Fi's, and a fixed timeout would either give up on
    /// every radio transfer or never give up on anything else.
    func testDeadlinesScaleWithLinkRTT() async throws {
        let inbound = try await makeInbound()

        // Twelve seconds after the request: long past a fast link's patience,
        // well within a slow one's.
        let soon = Date().addingTimeInterval(12)

        let slowLink = await inbound.resource.watchdogTick(now: soon, rtt: 12.0)
        XCTAssertEqual(slowLink, .idle, "A LoRa link must not be judged on Wi-Fi timings")

        let fastLink = await inbound.resource.watchdogTick(now: soon, rtt: 0.05)
        XCTAssertEqual(fastLink, .retried, "A fast link that has gone quiet has gone quiet")
    }
}

// MARK: - Duplicate parts

extension ResourceWatchdogTests {

    /// A part that arrives twice is counted once.
    ///
    /// Python guards on `self.parts[i] == None` before storing, counting or
    /// decrementing (Resource.py:881-887). Without it a duplicate takes a
    /// second decrement off the outstanding count, which can empty a round that
    /// has not completed — and an empty round is what opens the request gate.
    /// Duplicates are ordinary on a half-duplex radio: they are what a
    /// re-request produces when the original part was late rather than lost.
    func testADuplicatePartIsNotCountedTwice() async throws {
        let inbound = try await makeInbound()

        _ = try await inbound.resource.handlePartPacket(part(0, of: inbound))
        let afterFirst = await inbound.resource.outstandingCount

        for _ in 0..<3 {
            _ = try await inbound.resource.handlePartPacket(part(0, of: inbound))
        }
        let afterDuplicates = await inbound.resource.outstandingCount

        XCTAssertEqual(
            afterDuplicates, afterFirst,
            "Three re-deliveries of part 0 moved the outstanding count, so the round can empty early"
        )
    }

    /// And the consequence that matters: duplicates must not make the receiver
    /// ask for the next round before the current one has actually arrived.
    func testDuplicatesDoNotOpenTheRequestGateEarly() async throws {
        let inbound = try await makeInbound()
        let opening = await inbound.counter.requests

        // One real part, then the same part over and over. The round is still
        // three parts short of complete throughout.
        _ = try await inbound.resource.handlePartPacket(part(0, of: inbound))
        for _ in 0..<6 {
            _ = try await inbound.resource.handlePartPacket(part(0, of: inbound))
        }

        let requests = await inbound.counter.requests
        XCTAssertEqual(
            requests, opening,
            "An incomplete round must not ask again, however many duplicates arrive"
        )
    }
}

// MARK: - The defects that shipped in build 7

extension ResourceWatchdogTests {

    /// A transfer that is making progress must not die of accumulated bad luck.
    ///
    /// The first watchdog initialised `retriesLeft` once and only ever
    /// decremented it, so the allowance was spent across the WHOLE transfer
    /// rather than per stall: sixteen lost parts anywhere in a 277-part photo
    /// killed it. Sixteen lost parts over LoRa is an ordinary afternoon, so this
    /// turned a stall into a failure on transfers that were otherwise fine.
    ///
    /// Python refills the budget on every accepted part (Resource.py:491-492).
    func testRetryBudgetIsReplenishedByProgress() async throws {
        let inbound = try await makeInbound()
        var now = Date()
        var timeoutsSurvived = 0

        // Four cycles of "lose most of a round, then make progress".
        for cycle in 0..<4 {
            for _ in 0..<5 {
                now = now.addingTimeInterval(600)
                await inbound.resource.setActivityForTesting(now.addingTimeInterval(-600))
                let outcome = await inbound.resource.watchdogTick(now: now, rtt: 1.0)
                XCTAssertEqual(
                    outcome, .retried,
                    "Died in cycle \(cycle) after \(timeoutsSurvived) timeouts — the budget is not replenishing"
                )
                timeoutsSurvived += 1
            }
            // Progress: one real part arrives.
            _ = try await inbound.resource.handlePartPacket(part(cycle, of: inbound))
        }

        XCTAssertGreaterThan(
            timeoutsSurvived, ResourceConstants.RETRY_LIMIT,
            "A progressing transfer survived only \(timeoutsSurvived) timeouts — that is a lifetime budget, not a per-stall one"
        )
        let terminal = await inbound.resource.state.isTerminal
        XCTAssertFalse(terminal, "A transfer still making progress must not be terminal")
    }

    /// An arriving part refreshes the deadline.
    ///
    /// The first watchdog measured from `partsRequestedAt` — stamped only when a
    /// request went OUT — so a round that was arriving perfectly normally still
    /// aged toward its deadline. On a slow bearer a healthy round of ten parts
    /// outlived a flat `rtt * 4`, and the watchdog would fire mid-round,
    /// re-request parts still in flight, and burn a retry doing it.
    func testArrivingPartsHoldTheDeadlineOff() async throws {
        let inbound = try await makeInbound()
        let requestedAt = Date()

        // Ten minutes after the request — past every deadline this code can
        // compute — but only one second since the last part landed. The gap has
        // to be this large to isolate the refresh: a smaller one sits inside
        // the work-scaled deadline and the test would pass either way.
        let now = requestedAt.addingTimeInterval(600)
        await inbound.resource.setActivityForTesting(now.addingTimeInterval(-1))

        let outcome = await inbound.resource.watchdogTick(now: now, rtt: 1.0)
        XCTAssertEqual(
            outcome, .idle,
            "A transfer that received a part one second ago is not stalled, however long ago it asked"
        )
    }

    /// And it still gives up when nothing is actually arriving.
    func testSilenceStillTripsTheDeadline() async throws {
        let inbound = try await makeInbound()
        let now = Date().addingTimeInterval(600)
        await inbound.resource.setActivityForTesting(now.addingTimeInterval(-600))

        let outcome = await inbound.resource.watchdogTick(now: now, rtt: 1.0)
        XCTAssertEqual(outcome, .retried)
    }

    /// An unanswered advertisement must conclude as `.failed`, not `.cancelled`.
    ///
    /// LXMF treats `.cancelled` as terminal-no-retry and `.failed` as retryable
    /// (`handleOutboundResourceFailed`). The state table had no
    /// `.advertised → .failed` edge, so the watchdog fell back to `.cancelled` —
    /// making the commonest way a transfer dies the one case that never got
    /// another attempt. Python's `cancel()` sets FAILED from every status below
    /// COMPLETE (Resource.py:1101-1102).
    func testUnansweredAdvertisementFailsRetryablyNotCancelled() async throws {
        let link = try makeLink()
        let resource = Resource(data: Data(repeating: 0x5A, count: 8_000), link: link)
        try await resource.transitionState(to: .queued)
        try await resource.transitionState(to: .advertised)

        var now = Date()
        var last: Resource.WatchdogOutcome = .idle
        var ticks = 0
        while last != .failed && ticks <= ResourceConstants.MAX_ADV_RETRIES + 3 {
            now = now.addingTimeInterval(600)
            last = await resource.watchdogTick(now: now, rtt: 1.0)
            ticks += 1
        }

        XCTAssertEqual(last, .failed)
        let state = await resource.state
        XCTAssertEqual(
            state, .failed,
            ".cancelled here means LXMF never re-queues the message — the stall becomes permanent"
        )
    }

    /// The advertisement has its own, smaller allowance.
    ///
    /// An unanswered advertisement means nobody is listening, which is cheaper
    /// to give up on than a transfer that started and stumbled. Spending the
    /// full sixteen-retry transfer budget on it kept a doomed advertisement
    /// alive far longer than upstream would. Python: `max_adv_retries` = 4.
    func testAdvertisementSpendsItsOwnBudgetNotTheTransferBudget() async throws {
        let link = try makeLink()
        let resource = Resource(data: Data(repeating: 0x21, count: 8_000), link: link)
        // A resource only reaches `.advertised` by way of `sendAdvertisement`,
        // which requires a send callback — so one that has none is not a state
        // production can be in. It matters now because a retry actually
        // re-sends: without a callback the first tick fails the resource
        // instead of retrying, which is what this test caught.
        let counter = RequestCounter()
        await resource.setSendCallback { data in await counter.note(data) }
        try await resource.prepare(partSize: 400, linkEncrypt: { $0 })
        try await resource.sendAdvertisement(linkMDU: LinkConstants.LINK_MDU)

        var now = Date()
        var retries = 0
        var last: Resource.WatchdogOutcome = .idle
        while last != .failed && retries <= ResourceConstants.RETRY_LIMIT + 2 {
            now = now.addingTimeInterval(600)
            last = await resource.watchdogTick(now: now, rtt: 1.0)
            if last == .retried { retries += 1 }
        }

        XCTAssertEqual(
            retries, ResourceConstants.MAX_ADV_RETRIES,
            "\(retries) advertisement retries — should be MAX_ADV_RETRIES (\(ResourceConstants.MAX_ADV_RETRIES)), not the transfer budget"
        )
        let untouched = await resource.remainingRetries
        XCTAssertEqual(untouched, ResourceConstants.RETRY_LIMIT,
                       "The transfer budget must be untouched by advertisement retries")

        // And every one of those retries put an advertisement on the wire.
        //
        // This is the assertion the retry path could not previously satisfy:
        // it refreshed its timestamp, spent a retry, and sent nothing, so a
        // peer that missed the first advertisement was given three more windows
        // in which to answer a question it had never been asked. Python
        // re-sends the packet (Resource.py:597-600).
        let sent = await counter.advertisements
        XCTAssertEqual(
            sent, ResourceConstants.MAX_ADV_RETRIES + 1,
            "\(sent) advertisements on the wire — expected the original plus one per retry"
        )
    }
}

// MARK: - Conclusion routes the watchdog cannot reach on its own

extension ResourceWatchdogTests {

    /// A link that closes mid-transfer must conclude what it was carrying.
    ///
    /// This is the commonest way a transfer dies and the watchdog did not cover
    /// it: `close()` dropped both resource dictionaries on the floor and then
    /// called `stopWatchdog()`, killing the only mechanism that could have
    /// noticed. The message hung in `.sending` with no error and no retry —
    /// exactly the symptom the watchdog was written to remove. Python's
    /// `link_closed()` cancels every resource (Link.py:685-687).
    func testClosingALinkConcludesTheTransfersItWasCarrying() async throws {
        let link = try makeLink()

        final class Collector: ResourceCallbacks, @unchecked Sendable {
            let lock = NSLock()
            var concluded: [ResourceState] = []
            func resourceConcluded(_ resource: Resource) async {
                let state = await resource.state
                lock.lock(); concluded.append(state); lock.unlock()
            }
        }
        let collector = Collector()
        await link.setResourceCallbacks(collector)

        let resource = Resource(data: Data(repeating: 0x7E, count: 4_000), link: link)
        try await resource.transitionState(to: .queued)
        try await resource.transitionState(to: .advertised)
        await link.registerOutboundResourceForTesting(resource)

        await link.close(reason: .timeout)

        // The conclusion is dispatched, so give it a turn to land.
        for _ in 0..<50 where collector.concluded.isEmpty {
            try await Task.sleep(nanoseconds: 20_000_000)
        }

        XCTAssertEqual(
            collector.concluded.count, 1,
            "A link that closed on an in-flight transfer told nobody"
        )
        XCTAssertEqual(
            collector.concluded.first, .failed,
            "Must be .failed — LXMF treats .cancelled as terminal and never re-queues"
        )
        let state = await resource.state
        XCTAssertTrue(state.isTerminal)
    }

    /// A sender that has sent every part is waiting for a proof, and must be in
    /// the state whose deadline says so.
    ///
    /// The port entered `.awaitingProof` only when the proof ARRIVED, making it
    /// a momentary stop on the way to `.complete`. A sender whose proof was lost
    /// therefore sat in `.transferring`, where the watchdog applies the deadline
    /// built for a peer that vanished mid-transfer — roughly 96×RTT plus 78
    /// seconds, with no retries — instead of the short proof deadline with
    /// three. Python enters it on the last part (Resource.py:1081-1083).
    func testSenderEntersAwaitingProofWhenTheLastPartGoesOut() async throws {
        let link = try makeLink()
        let plaintext = Data((0..<600).map { UInt8($0 % 251) })
        let resource = Resource(data: plaintext, link: link)

        await resource.setSendCallback { _ in }
        try await resource.prepare(partSize: 256, linkEncrypt: { $0 }, autoCompress: false)
        try await resource.transitionState(to: .queued)
        try await resource.transitionState(to: .advertised)
        try await resource.transitionState(to: .transferring)

        let parts = await resource.numParts
        XCTAssertGreaterThan(parts, 1, "Need several parts for 'the last one' to mean anything")

        for index in 0..<(parts - 1) {
            try await resource.sendPart(at: index)
            let mid = await resource.state
            XCTAssertEqual(mid, .transferring, "Still parts to send after \(index + 1) of \(parts)")
        }

        try await resource.sendPart(at: parts - 1)
        let after = await resource.state
        XCTAssertEqual(
            after, .awaitingProof,
            "Every part is out; the sender is waiting for a proof and its deadline should say so"
        )

        // And a re-request after that point must still be served, or entering
        // the state silently breaks retransmission of a lost part.
        try await resource.sendPart(at: 0)
    }
}

// MARK: - The regression the cancel packet created

extension ResourceWatchdogTests {

    /// A peer's reject must conclude the transfer, whatever state it is in.
    ///
    /// Adding the cancel packet to `fail()` made this reachable and turned a
    /// dormant bug into the worst kind: `.rejected` was legal only from
    /// `.advertised`, so a sender in `.transferring` threw, `catch {}` swallowed
    /// the conclusion, and `removeValue` ran anyway — dropping the resource out
    /// of the very dictionary the watchdog sweeps. Nothing could conclude it
    /// afterwards, so a receiver giving up left the sender's message at
    /// `.sending` for the rest of the session.
    func testAPeerRejectMidTransferStillConcludes() async throws {
        for state: ResourceState in [.transferring, .awaitingProof] {
            XCTAssertTrue(
                ResourceState.canTransition(from: state, to: .rejected),
                "A peer can refuse a transfer from \(state); refusing the transition orphans the resource"
            )
        }
        XCTAssertTrue(ResourceState.canTransition(from: .transferring, to: .cancelled))
        XCTAssertFalse(
            ResourceState.canTransition(from: .complete, to: .rejected),
            "Terminal is still terminal"
        )
    }

    /// The ordering rule behind it, stated on its own: a resource is removed
    /// from the link's table only alongside a conclusion, never instead of one.
    func testConcludingIsNotConditionalOnTheTransitionSucceeding() async throws {
        let link = try makeLink()

        final class Collector: ResourceCallbacks, @unchecked Sendable {
            let lock = NSLock()
            var count = 0
            func resourceConcluded(_ resource: Resource) async {
                lock.lock(); count += 1; lock.unlock()
            }
        }
        let collector = Collector()
        await link.setResourceCallbacks(collector)

        // Already terminal, so every transition the reject path tries is refused.
        let resource = Resource(data: Data(repeating: 0x11, count: 2_000), link: link)
        try await resource.transitionState(to: .queued)
        try await resource.transitionState(to: .advertised)
        try await resource.transitionState(to: .transferring)
        try await resource.transitionState(to: .failed)
        await link.registerOutboundResourceForTesting(resource)

        await link.close(reason: .timeout)
        for _ in 0..<50 where collector.count == 0 {
            try await Task.sleep(nanoseconds: 20_000_000)
        }

        XCTAssertEqual(
            collector.count, 1,
            "Even a resource whose transition is refused must still be handed to the callback"
        )
    }
}
