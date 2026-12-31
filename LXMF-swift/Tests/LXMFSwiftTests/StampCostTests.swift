// Copyright (c) 2026 Torlando Tech LLC.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  StampCostTests.swift
//  LXMFSwiftTests
//
//  What a peer charges to accept a message, and whether this port ever pays it.
//
//  It did not. `parseStampCostFromAppData` returned nil under a TODO, so a peer
//  demanding a stamp was indistinguishable from one that does not;
//  `handleOutbound` read the cached cost into `if let (_, _) = …` and discarded
//  it; and `handleAnnounce` — the only thing that fills the cache — was public
//  and called by nothing. A peer or propagation node with a cost set drops
//  unstamped messages on arrival, and nothing on this side would ever say why.
//

import XCTest
@testable import LXMFSwift
import ReticulumSwift

final class StampCostTests: XCTestCase {

    private func makeRouter() async throws -> LXMRouter {
        let dbPath = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-stamp-tests-\(UUID().uuidString).db")
            .path
        addTeardownBlock { try? FileManager.default.removeItem(atPath: dbPath) }
        return try await LXMRouter(identity: Identity(), databasePath: dbPath)
    }

    // MARK: - Parsing

    /// The 0.5.0+ announce format: app_data is a msgpack array whose element
    /// [1] is the cost. Python: `LXMF.stamp_cost_from_app_data` (LXMF.py:174).
    func testACostIsReadFromTheNewAnnounceFormat() async throws {
        let router = try await makeRouter()
        let appData = packLXMF(.array([.binary(Data("Blake".utf8)), .uint(12)]))
        let cost = await router.parseStampCostFromAppData(appData)
        XCTAssertEqual(cost, 12)
    }

    /// The original format is the display name as bare bytes. Reading a cost
    /// out of it would be reading a name as a number.
    func testTheOriginalAnnounceFormatCarriesNoCost() async throws {
        let router = try await makeRouter()
        let cost = await router.parseStampCostFromAppData(Data("Blake".utf8))
        XCTAssertNil(cost)
    }

    func testEmptyAppDataCarriesNoCost() async throws {
        let router = try await makeRouter()
        let cost = await router.parseStampCostFromAppData(Data())
        XCTAssertNil(cost)
    }

    /// An array with only a name and no cost element is the common shape for a
    /// peer that does not charge.
    func testAnArrayWithNoCostElementIsNoCost() async throws {
        let router = try await makeRouter()
        let appData = packLXMF(.array([.binary(Data("Blake".utf8))]))
        let cost = await router.parseStampCostFromAppData(appData)
        XCTAssertNil(cost)
    }

    /// An explicit null cost means no cost, not a cost of zero-something.
    func testAnExplicitNullCostIsNoCost() async throws {
        let router = try await makeRouter()
        let appData = packLXMF(.array([.binary(Data("Blake".utf8)), .null]))
        let cost = await router.parseStampCostFromAppData(appData)
        XCTAssertNil(cost)
    }

    /// This is announce data from anyone on the mesh, so a nonsense value must
    /// be refused rather than turned into work.
    func testANegativeCostIsRefused() async throws {
        let router = try await makeRouter()
        let appData = packLXMF(.array([.binary(Data("Blake".utf8)), .int(-4)]))
        let cost = await router.parseStampCostFromAppData(appData)
        XCTAssertNil(cost)
    }

    // MARK: - Caching

    /// The seam that was missing. `handleAnnounce` was public and called by
    /// nothing, so the cache stayed empty for the life of the process.
    func testAnAnnouncedCostIsCached() async throws {
        let router = try await makeRouter()
        let peer = Data(repeating: 0xA1, count: 16)
        let appData = packLXMF(.array([.binary(Data("Blake".utf8)), .uint(9)]))

        await router.cacheStampCost(fromAppData: appData, for: peer)

        let cached = await router.outboundStampCosts[peer]
        XCTAssertEqual(cached?.1, 9)
    }

    func testAnAnnounceWithNoCostLeavesTheCacheAlone() async throws {
        let router = try await makeRouter()
        let peer = Data(repeating: 0xA1, count: 16)
        await router.cacheStampCost(fromAppData: Data("Blake".utf8), for: peer)
        let cached = await router.outboundStampCosts[peer]
        XCTAssertNil(cached)
    }

    // MARK: - The stamp itself

    /// A stamp is proof of work over the message hash at the peer's cost, and
    /// it has to actually validate — an unvalidatable one is the same as none
    /// as far as the receiver is concerned.
    func testAGeneratedStampValidatesAtItsCost() async throws {
        let messageID = Data(repeating: 0x3C, count: 32)
        let cost = 8
        let (maybeStamp, _) = await LXStamper.generateStamp(messageID: messageID, cost: cost)
        let stamp = try XCTUnwrap(maybeStamp, "cost 8 is satisfiable and must produce a stamp")
        let workblock = LXStamper.stampWorkblock(material: messageID)
        XCTAssertTrue(LXStamper.stampValid(stamp: stamp, cost: cost, workblock: workblock))
    }

    /// The wire format puts the stamp last in the payload, *after* the hash and
    /// the signature are computed — so adding one cannot change either.
    ///
    /// That property is what makes the two-pass stamping in `handleOutbound`
    /// safe: pack once to learn the hash, generate the stamp over it, pack
    /// again. If the hash or signature moved, the second pass would produce a
    /// message the recipient could not verify.
    func testAddingAStampChangesNeitherHashNorSignature() throws {
        let source = Identity()
        let recipient = Identity()
        var message = LXMessage(
            destinationHash: Destination.hash(identity: recipient, appName: "lxmf", aspects: ["delivery"]),
            sourceIdentity: source,
            content: Data("stamped".utf8),
            title: Data(),
            fields: nil,
            desiredMethod: .direct
        )

        // The same message packed twice, which is what `handleOutbound` does —
        // not two messages, whose timestamps differ by construction and whose
        // hashes therefore always would.
        let first = try message.pack()
        let hashBefore = message.hash
        let signatureBefore = message.signature

        message.stamp = Data(repeating: 0x7E, count: LXStamper.STAMP_SIZE)
        message.packed = nil
        let second = try message.pack()

        XCTAssertEqual(message.hash, hashBefore,
                       "The hash is taken over the payload without the stamp, so stamping must not move it — everything keys on it: the database, the dedup cache, the resource-to-message mapping")
        XCTAssertEqual(second.count, first.count + LXStamper.STAMP_SIZE + 2,
                       "The stamp is appended to the payload: 32 bytes plus its msgpack bin8 header")

        // The signature *does* change, and that is CryptoKit rather than this
        // code: `Curve25519.Signing` is randomised, so signing the same bytes
        // twice gives two different, equally valid signatures. What has to hold
        // is that the second one still verifies over the same signed part —
        // otherwise the re-pack would produce a message the recipient rejects.
        XCTAssertNotEqual(message.signature, signatureBefore,
                          "If this ever becomes deterministic the note below is stale, not wrong")

        let unpacked = try LXMessage.unpackFromBytes(second, sourceIdentity: source)
        XCTAssertTrue(unpacked.signatureValidated,
                      "The re-signed message must still verify, or stamping breaks delivery outright")
        XCTAssertEqual(unpacked.hash, hashBefore)
    }

    /// And it survives the round trip, so the receiver can check it.
    func testAStampSurvivesUnpacking() throws {
        let source = Identity()
        let recipient = Identity()
        var message = LXMessage(
            destinationHash: Destination.hash(identity: recipient, appName: "lxmf", aspects: ["delivery"]),
            sourceIdentity: source,
            content: Data("stamped".utf8),
            title: Data(),
            fields: nil,
            desiredMethod: .direct
        )
        _ = try message.pack()
        let stamp = Data(repeating: 0x7E, count: LXStamper.STAMP_SIZE)
        message.stamp = stamp
        message.packed = nil
        let packed = try message.pack()

        let unpacked = try LXMessage.unpackFromBytes(packed, sourceIdentity: source)
        XCTAssertEqual(unpacked.stamp, stamp)
        XCTAssertEqual(unpacked.hash, message.hash)
        XCTAssertTrue(unpacked.signatureValidated,
                      "A stamped message must still verify — otherwise stamping breaks delivery")
    }
}

// MARK: - Costs that cannot be paid

/// Two blockers found reviewing build 15, and why they were really one bug.
///
/// A stamp is a SHA-256 digest, so at most 256 of its bits can be leading
/// zeroes. A cost of 256 or more is unsatisfiable by any input, and
/// `generateStampParallel`'s `while !found.isSet()` loop then never exits — on
/// every core, at `.userInitiated`, on the cooperative pool. Nothing else in
/// the process is scheduled again.
///
/// Reaching it needed no hostile peer. `cacheStampCost` runs on *every*
/// announce, and `parseStampCostFromAppData` read element [1] of any msgpack
/// array as the cost — but element [1] of a propagation-node announce is the
/// timebase, `.uint(UInt64(now.timeIntervalSince1970))`, about 1.79 billion.
/// Hear the propagation node you sync with, address one message to it, hang.
extension StampCostTests {

    /// Python bounds this in `set_inbound_stamp_cost`: `1 <= cost < 255`.
    func testACostAtOrAboveThePythonBoundIsRefused() async throws {
        let router = try await makeRouter()
        for cost in [255, 256, 1_000, 1_790_000_000] {
            let appData = packLXMF(.array([.null, .uint(UInt64(cost)), .array([])]))
            let parsed = await router.parseStampCostFromAppData(appData)
            XCTAssertNil(parsed, "cost \(cost) is at or past the bound Python refuses at")
        }
    }

    func testAnOrdinaryCostStillParses() async throws {
        let router = try await makeRouter()
        for cost in [1, 8, 16, 26, 254] {
            let appData = packLXMF(.array([.null, .uint(UInt64(cost)), .array([])]))
            let parsed = await router.parseStampCostFromAppData(appData)
            XCTAssertEqual(parsed, Double(cost), "a legitimate cost must survive the new bound")
        }
    }

    /// The blocker that needed no hostile peer.
    func testAPropagationAnnounceIsNotReadAsADeliveryCost() async throws {
        let router = try await makeRouter()
        // The exact shape `PropagationNodeService.announceAppData` packs:
        // [enabled, timebase, isPropagationNode, perTransfer, perSync,
        //  [stampCost, flexibility, peering], metadata]
        let announce = packLXMF(.array([
            .bool(false),
            .uint(1_790_000_000),
            .bool(true),
            .uint(1_000_000),
            .uint(1_000_000),
            .array([.uint(8), .uint(2), .uint(18)]),
            .array([]),
        ]))
        let parsed = await router.parseStampCostFromAppData(announce)
        XCTAssertNil(parsed, "the timebase was being spent as a proof-of-work cost")
    }

    /// The stamper's own refusal, independent of the parse. Before the fix this
    /// never returned — the test timing out *was* the bug reporting itself.
    func testTheStamperRefusesAnImpossibleCostInsteadOfSpinning() async {
        let (stamp, rounds) = await LXStamper.generateStampParallel(
            workblock: Data(repeating: 0xAB, count: 32),
            cost: LXStamper.STAMP_MAX_COST)
        XCTAssertEqual(rounds, 0, "no work should be attempted against an impossible target")

        // This used to assert `stamp.count == STAMP_SIZE`, which enshrined the
        // wrong half of the fix: the stamper stopped spinning, but it handed
        // back 32 zero bytes that the caller then shipped as proof of work. The
        // peer rejects those with ERROR_INVALID_STAMP and the sender is told
        // nothing — a message failing for a reason nobody can see, which is the
        // same shape as the bug the refusal was added to prevent.
        XCTAssertNil(stamp, "a stamp that could not be computed is absent, not zero")
    }

    /// And the refusal must reach the caller as a failure rather than a send.
    func testAnImpossibleCostIsNotShippedAsAnUnstampedMessage() async {
        let (stamp, _) = await LXStamper.generateStampParallel(
            workblock: Data(repeating: 0xAB, count: 32),
            cost: LXStamper.STAMP_MAX_COST + 40)
        XCTAssertNil(stamp)

        // The all-zero stamp the old code returned would have validated as
        // cost 256 — every bit "leading zero" — against nothing at all.
        XCTAssertFalse(
            LXStamper.stampValid(stamp: Data(count: LXStamper.STAMP_SIZE),
                                 cost: 8,
                                 workblock: Data(repeating: 0xAB, count: 32)),
            "the zero stamp is not accidentally valid — it is simply wrong, and was sent anyway")
    }
}
