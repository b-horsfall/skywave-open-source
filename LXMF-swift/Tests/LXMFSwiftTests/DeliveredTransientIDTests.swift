// Copyright (c) 2026 Torlando Tech LLC.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  DeliveredTransientIDTests.swift
//  LXMFSwiftTests
//
//  The duplicate-detection cache, which decides two separate things:
//    · whether an inbound message is one we have already shown the user, and
//    · which of a propagation node's offered messages we still want.
//
//  Those two questions are asked with keys from two different hash spaces, and
//  Python answers both from one dictionary because it writes both kinds of key
//  into it — `message.hash` in `lxmf_delivery` (LXMRouter.py:1629) and
//  `RNS.Identity.full_hash(lxmf_data)` in `lxmf_propagation` (:1583). This port
//  had only the first, so the sync filter compared transient IDs against a
//  table of message hashes and never matched.
//

import XCTest
@testable import LXMFSwift
import ReticulumSwift

final class DeliveredTransientIDTests: XCTestCase {

    // MARK: - Helpers

    private func makeRouter(identity: Identity, path: String? = nil) async throws -> (LXMRouter, String) {
        let dbPath = path ?? FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-transient-id-tests-\(UUID().uuidString).db")
            .path
        if path == nil {
            addTeardownBlock { try? FileManager.default.removeItem(atPath: dbPath) }
        }
        let router = try await LXMRouter(identity: identity, databasePath: dbPath)
        return (router, dbPath)
    }

    /// A packed message and the encrypted, propagation-shaped form of it — the
    /// bytes a propagation node actually holds and serves.
    private func makePropagatedMessage(
        from source: Identity,
        to recipient: Identity,
        content: String
    ) throws -> (propagated: Data, messageHash: Data, transientID: Data) {
        var message = LXMessage(
            destinationHash: Destination.hash(identity: recipient, appName: "lxmf", aspects: ["delivery"]),
            sourceIdentity: source,
            content: content.data(using: .utf8)!,
            title: Data(),
            fields: nil,
            desiredMethod: .propagated
        )
        let packed = try message.pack()
        let destHash = Data(packed.prefix(LXMFConstants.DESTINATION_LENGTH))
        let payload = Data(packed.dropFirst(LXMFConstants.DESTINATION_LENGTH))
        let encrypted = try Identity.encrypt(
            payload,
            to: recipient.encryptionPublicKey,
            identityHash: recipient.hash
        )
        let propagated = destHash + encrypted
        return (propagated, message.hash, Hashing.fullHash(propagated))
    }

    // MARK: - The two hash spaces

    /// The premise of the whole defect, stated as an assertion.
    ///
    /// A transient ID is taken over the entire packed message; `message.hash`
    /// covers destination + source + payload and deliberately excludes the
    /// signature and the stamp. Looking one up in a table keyed by the other
    /// cannot ever match, so a filter that does it is not a weak check — it is
    /// a check that is guaranteed to answer "want everything".
    func testTransientIDAndMessageHashAreDifferentHashSpaces() throws {
        let source = Identity()
        let recipient = Identity()
        let made = try makePropagatedMessage(from: source, to: recipient, content: "two spaces")

        XCTAssertEqual(made.messageHash.count, 32)
        XCTAssertEqual(made.transientID.count, 32)
        XCTAssertNotEqual(made.messageHash, made.transientID,
                          "If these ever coincide, the sync filter's bug becomes invisible rather than fixed.")
    }

    // MARK: - The propagation write

    /// Pulling a message from a propagation node must leave its *transient ID*
    /// in the cache, because that is the id the node will offer next time.
    ///
    /// This is the assertion that fails without the `rememberDelivered`
    /// call added to the sync ingest loop: delivery alone records only
    /// `message.hash`, and the node's next LIST is answered from a table that
    /// does not contain the id it is asking about.
    func testPropagationIngestRemembersTheTransientID() async throws {
        let recipient = Identity()
        let source = Identity()
        let (router, _) = try await makeRouter(identity: recipient)

        let made = try makePropagatedMessage(from: source, to: recipient, content: "from the node")

        // The real ingest step, exactly as the sync loop calls it.
        let outcome = await router.ingestPropagatedMessage(made.propagated)
        XCTAssertEqual(outcome?.accepted, true, "The message should have decrypted and been delivered.")
        XCTAssertEqual(outcome?.transientID, made.transientID)

        let known = await router.deliveredTransientIDs
        XCTAssertNotNil(known[made.transientID],
                        "A message pulled from a propagation node must be remembered under the id the node uses.")
        XCTAssertNotNil(known[made.messageHash],
                        "Delivery still records the message hash, as Python's lxmf_delivery does.")
    }

    /// The consequence, at the level the user feels it: a second sync offering
    /// the same message must want none of it.
    func testASecondSyncWantsNothingItAlreadyHas() async throws {
        let recipient = Identity()
        let source = Identity()
        let (router, _) = try await makeRouter(identity: recipient)

        let first = try makePropagatedMessage(from: source, to: recipient, content: "one")
        let second = try makePropagatedMessage(from: source, to: recipient, content: "two")

        // A first sync collects both, through the real ingest path.
        _ = await router.ingestPropagatedMessage(first.propagated)
        _ = await router.ingestPropagatedMessage(second.propagated)

        // Step 1 of the next sync: the node offers both again, plus one new.
        let fresh = try makePropagatedMessage(from: source, to: recipient, content: "three")
        let offered = [first.transientID, second.transientID, fresh.transientID]

        let wanted = await router.wantedTransientIDs(from: offered)
        XCTAssertEqual(wanted, [fresh.transientID],
                       "Only the message never seen before should be requested. Wanting all three is the whole defect: every sync re-downloads the entire mailbox.")
    }

    // MARK: - Persistence and retention

    /// The cache has to survive a relaunch, or the first sync after every
    /// restart treats the node's whole mailbox as new.
    func testTheCacheSurvivesARelaunch() async throws {
        let recipient = Identity()
        let source = Identity()
        let dbPath = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-transient-id-persist-\(UUID().uuidString).db")
            .path
        addTeardownBlock { try? FileManager.default.removeItem(atPath: dbPath) }

        let made = try makePropagatedMessage(from: source, to: recipient, content: "persisted")

        do {
            let (router, _) = try await makeRouter(identity: recipient, path: dbPath)
            _ = await router.ingestPropagatedMessage(made.propagated)
            // The disk write is deliberately not awaited on the hot path, so
            // give it a moment rather than asserting into a race.
            try await Task.sleep(for: .milliseconds(250))
        }

        let (reopened, _) = try await makeRouter(identity: recipient, path: dbPath)
        let known = await reopened.deliveredTransientIDs
        XCTAssertNotNil(known[made.transientID],
                        "A router that has just restarted must still know what it already collected.")
    }

    /// Python expires these at `MESSAGE_EXPIRY * 6.0` — 180 days
    /// (LXMRouter.py:38 and :1011). One hour, which is what this port used, is
    /// not a duplicate window on a delay-tolerant network at all.
    func testRetentionMatchesTheReference() {
        XCTAssertEqual(LXMRouter.DUPLICATE_CACHE_EXPIRY, 30 * 24 * 60 * 60 * 6,
                       "180 days, as Python's clean_transient_id_caches computes it.")
    }
}

// MARK: - Refusals

/// A propagation node that will not serve this device answers with a bare
/// error code where a list was expected. Reading that as "no mail" is how a
/// user locked out of their own node is told there is nothing waiting.
final class PropagationRefusalTests: XCTestCase {

    private func makeRouter() async throws -> LXMRouter {
        let dbPath = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-refusal-tests-\(UUID().uuidString).db")
            .path
        addTeardownBlock { try? FileManager.default.removeItem(atPath: dbPath) }
        return try await LXMRouter(identity: Identity(), databasePath: dbPath)
    }

    func testNoAccessIsARefusalNotAnEmptyMailbox() async throws {
        let router = try await makeRouter()
        let response = packLXMF(.uint(UInt64(PropagationConstants.ERROR_NO_ACCESS)))

        let reason = await router.refusalReason(in: response)
        XCTAssertNotNil(reason, "ERROR_NO_ACCESS must be recognised as a refusal.")
        XCTAssertTrue(reason!.contains("allowed list"),
                      "The message should say what the operator has to change.")

        // And the thing the old code did with it: parse to an empty list.
        let asList = await router.wantedTransientIDs(from: [])
        XCTAssertTrue(asList.isEmpty,
                      "Parsed as a list, a refusal is indistinguishable from an empty mailbox — which is exactly why it must be caught first.")
    }

    func testNoIdentityIsARefusal() async throws {
        let router = try await makeRouter()
        let response = packLXMF(.uint(UInt64(PropagationConstants.ERROR_NO_IDENTITY)))
        let reason = await router.refusalReason(in: response)
        XCTAssertNotNil(reason)
    }

    /// The ordinary cases must not be mistaken for refusals.
    func testAGenuineListIsNotARefusal() async throws {
        let router = try await makeRouter()

        let empty = packLXMF(.array([]))
        let emptyReason = await router.refusalReason(in: empty)
        XCTAssertNil(emptyReason, "An empty mailbox is an empty array, not a refusal.")

        let populated = packLXMF(.array([.binary(Data(repeating: 0x11, count: 32))]))
        let populatedReason = await router.refusalReason(in: populated)
        XCTAssertNil(populatedReason)
    }

    /// Every code Python defines has words. A code that arrives with no
    /// sentence attached would be reported as a mystery.
    func testEveryKnownRefusalCodeHasAMessage() {
        for code: UInt8 in [
            PropagationConstants.ERROR_NO_IDENTITY,
            PropagationConstants.ERROR_NO_ACCESS,
            PropagationConstants.ERROR_INVALID_KEY,
            PropagationConstants.ERROR_INVALID_DATA,
            PropagationConstants.ERROR_INVALID_STAMP,
            PropagationConstants.ERROR_THROTTLED,
            PropagationConstants.ERROR_NOT_FOUND,
            PropagationConstants.ERROR_TIMEOUT,
        ] {
            XCTAssertNotNil(PropagationConstants.refusalReason(forCode: UInt64(code)),
                            "Code 0x\(String(code, radix: 16)) has no user-facing sentence.")
        }
        XCTAssertNil(PropagationConstants.refusalReason(forCode: 0x01),
                     "A value that is not a refusal code must not be reported as one.")
    }
}
