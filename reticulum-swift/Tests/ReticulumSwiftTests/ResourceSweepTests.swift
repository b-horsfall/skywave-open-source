// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  ResourceSweepTests.swift
//  ReticulumSwift
//
//  `Link.sweepResourceDeadlines` — the pass that turns an individual
//  resource's expired deadline into a conclusion the layer above can act on.
//
//  It was executed by no test at all. It runs off the link watchdog's timer,
//  which a unit test cannot wait out, so there was no way in — including to the
//  segment-chain head substitution, which is the part that decides whether LXMF
//  can map a failure back to a message or logs "no pending message mapping" and
//  leaves the message sending forever.
//

import XCTest
import CryptoKit
@testable import ReticulumSwift

final class ResourceSweepTests: XCTestCase {

    // MARK: - Harness

    private func makeLink() async throws -> Link {
        let identity = Identity()
        let dest = Destination(identity: identity, appName: "test", aspects: ["resource-sweep"])
        let encKey = Curve25519.KeyAgreement.PrivateKey().publicKey.rawRepresentation
        let sigKey = Curve25519.Signing.PrivateKey().publicKey.rawRepresentation
        let signaling = IncomingLinkRequest.encodeSignaling(mtu: 500, mode: LinkConstants.MODE_DEFAULT)
        var requestData = Data()
        requestData.append(encKey)
        requestData.append(sigKey)
        requestData.append(signaling)
        let header = PacketHeader(
            headerType: .header1, hasContext: false, transportType: .broadcast,
            destinationType: .single, packetType: .linkRequest, hopCount: 0
        )
        let lrPacket = Packet(header: header, destination: dest.hash, context: 0x00, data: requestData)
        let incoming = try IncomingLinkRequest(data: requestData, packet: lrPacket)
        let link = Link(incomingRequest: incoming, destination: dest, identity: identity)
        // The sweep is gated on the link being established, so a pending link
        // sweeps nothing and every assertion below would pass for the wrong
        // reason.
        await link.forceActiveForTesting()
        return link
    }

    private final class Collector: ResourceCallbacks, @unchecked Sendable {
        let lock = NSLock()
        var concluded: [Data] = []
        func resourceConcluded(_ resource: Resource) async {
            let hash = await resource.hash ?? Data()
            lock.lock(); concluded.append(hash); lock.unlock()
        }
    }

    /// The moment every test in this file judges deadlines at.
    ///
    /// Well past the advertisement deadline of anything `makeExhaustedOutbound`
    /// produces, and shared between the exhaustion loop and the sweep so the
    /// two agree about what time it is. `watchdogTick` stamps `advertisedAt`
    /// with whatever `now` it was handed, so a fixture that ticks into the
    /// future and then sweeps at the real now measures a negative interval and
    /// finds nothing expired.
    private var sweepTime: Date { Date().addingTimeInterval(4_000) }

    /// A resource whose advertisement retry budget is spent and whose deadline
    /// has passed, so one sweep at `sweepTime` concludes it.
    private func makeExhaustedOutbound(on link: Link, byte: UInt8) async throws -> Resource {
        let resource = Resource(data: Data(repeating: byte, count: 4_000), link: link)
        await resource.setSendCallback { _ in }
        try await resource.prepare(partSize: 400, linkEncrypt: { $0 })
        try await resource.sendAdvertisement(linkMDU: LinkConstants.LINK_MDU)

        var now = Date()
        for _ in 0..<ResourceConstants.MAX_ADV_RETRIES {
            now = now.addingTimeInterval(600)
            let outcome = await resource.watchdogTick(now: now, rtt: 1.0)
            XCTAssertEqual(outcome, .retried, "Setting up: each tick should spend one advertisement retry")
        }
        let left = await resource.remainingAdvertisementRetries
        XCTAssertEqual(left, 0, "Setting up: the advertisement budget should now be spent")
        return resource
    }

    private func settle(_ collector: Collector, expecting count: Int) async throws {
        for _ in 0..<50 {
            collector.lock.lock()
            let got = collector.concluded.count
            collector.lock.unlock()
            if got >= count { return }
            try await Task.sleep(nanoseconds: 20_000_000)
        }
    }

    // MARK: - The sweep runs at all

    /// The base case, and the one nothing covered: an outbound resource whose
    /// deadline has passed is concluded and stops being tracked.
    func testAnExpiredOutboundResourceIsConcludedAndDropped() async throws {
        let link = try await makeLink()
        let collector = Collector()
        await link.setResourceCallbacks(collector)

        let resource = try await makeExhaustedOutbound(on: link, byte: 0x11)
        let hash = await resource.hash!
        await link.registerOutboundResourceForTesting(resource)

        await link.sweepResourceDeadlinesForTesting(now: sweepTime)
        try await settle(collector, expecting: 1)

        XCTAssertEqual(collector.concluded, [hash])
        let state = await resource.state
        XCTAssertEqual(state, .failed,
                       ".failed is what LXMF re-queues on; .cancelled is terminal to it")
        let unanswered = await resource.offerWentUnanswered
        XCTAssertTrue(unanswered, "Nobody asked for a part, which LXMF waits out rather than counts")
        let stillTracked = await link.tracksOutboundResourceForTesting(hash)
        XCTAssertFalse(stillTracked, "A concluded resource must not stay in the table")
    }

    /// A healthy resource must survive the sweep. Concluding one that is simply
    /// mid-transfer would be worse than the stall the sweep exists to end.
    func testAHealthyResourceSurvivesTheSweep() async throws {
        let link = try await makeLink()
        let collector = Collector()
        await link.setResourceCallbacks(collector)

        let resource = Resource(data: Data(repeating: 0x22, count: 4_000), link: link)
        await resource.setSendCallback { _ in }
        try await resource.prepare(partSize: 400, linkEncrypt: { $0 })
        try await resource.sendAdvertisement(linkMDU: LinkConstants.LINK_MDU)
        let hash = await resource.hash!
        await link.registerOutboundResourceForTesting(resource)

        await link.sweepResourceDeadlinesForTesting(now: sweepTime)
        try await Task.sleep(nanoseconds: 100_000_000)

        XCTAssertTrue(collector.concluded.isEmpty, "Nothing has timed out yet")
        let stillTracked = await link.tracksOutboundResourceForTesting(hash)
        XCTAssertTrue(stillTracked)
    }

    // MARK: - The segment-chain head substitution

    /// A split transfer that fails on an inner segment must be concluded
    /// against its HEAD.
    ///
    /// LXMF registers the first segment's hash and tracks the message by it.
    /// Segments two and up are this layer's business and LXMF has never heard
    /// of them, so concluding one of those hands `handleOutboundResourceFailed`
    /// a hash it cannot map: it logs "no pending message mapping", returns, and
    /// the message stays `.sending` forever — the exact hang this machinery
    /// exists to end, reintroduced for every attachment over a megabyte.
    func testAFailedInnerSegmentConcludesAgainstTheTransferHead() async throws {
        let link = try await makeLink()
        let collector = Collector()
        await link.setResourceCallbacks(collector)

        let head = Resource(data: Data(repeating: 0x33, count: 4_000), link: link)
        await head.setSendCallback { _ in }
        try await head.prepare(partSize: 400, linkEncrypt: { $0 })
        let headHash = await head.hash!

        let segment = try await makeExhaustedOutbound(on: link, byte: 0x44)
        let segmentHash = await segment.hash!
        XCTAssertNotEqual(headHash, segmentHash)

        await link.registerSegmentChainForTesting(
            segment: segment, head: head,
            segmentIndex: 3, totalSegments: 5,
            originalHash: headHash, payload: Data(repeating: 0x33, count: 4_000)
        )

        await link.sweepResourceDeadlinesForTesting(now: sweepTime)
        try await settle(collector, expecting: 1)

        XCTAssertEqual(
            collector.concluded, [headHash],
            "Concluded \(collector.concluded.count) resource(s) — must be the head, which is the only hash LXMF can map back to a message"
        )
        let headState = await head.state
        XCTAssertTrue(headState.isTerminal, "The head is what the caller is holding; it has to end")
    }

    // MARK: - Assembled segments are not leaked

    /// An inbound split transfer that times out must release the segments it
    /// had already assembled.
    ///
    /// `inboundSegmentAssemblies` accumulates each completed segment's
    /// plaintext under the chain's `original_hash`. Removing only the failed
    /// resource left every megabyte before it resident, keyed on a transfer
    /// that can never complete, with nothing that would ever remove the entry.
    func testATimedOutInboundSplitTransferReleasesItsAssembledSegments() async throws {
        let link = try await makeLink()
        let collector = Collector()
        await link.setResourceCallbacks(collector)

        let inbound = try await makeExhaustedOutbound(on: link, byte: 0x55)
        let hash = await inbound.hash!
        await link.registerInboundResourceForTesting(inbound)
        await link.registerInboundAssemblyForTesting(
            chainKey: hash, bytes: 2_000_000, received: 2, totalSegments: 3
        )

        let held = await link.heldInboundAssemblyCountForTesting
        XCTAssertEqual(held, 1)

        await link.sweepResourceDeadlinesForTesting(now: sweepTime)
        try await settle(collector, expecting: 1)

        let after = await link.heldInboundAssemblyCountForTesting
        XCTAssertEqual(after, 0,
                       "Two megabytes of a transfer that can never finish were still being held")
    }

    /// The same buffer must not survive a link close either — the chain it
    /// belongs to cannot continue once the link is gone.
    func testClosingALinkReleasesPartlyAssembledSegments() async throws {
        let link = try await makeLink()
        await link.registerInboundAssemblyForTesting(
            chainKey: Data(repeating: 0x66, count: 32),
            bytes: 1_000_000, received: 1, totalSegments: 4
        )

        let before = await link.heldInboundAssemblyCountForTesting
        XCTAssertEqual(before, 1)

        await link.close(reason: .timeout)

        let after = await link.heldInboundAssemblyCountForTesting
        XCTAssertEqual(after, 0)
    }
}
