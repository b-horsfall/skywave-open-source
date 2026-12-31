// Copyright (c) 2026 Torlando Tech LLC.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  TicketTests.swift
//  LXMFSwiftTests
//
//  Charging for the inbox, and the pass that waives the charge.
//
//  Two routers and real packed messages: what one produces, the other has to
//  accept or refuse. Reference: LXMF/LXMRouter.py `lxmf_delivery` :1917-1950,
//  `generate_ticket` :1081, LXMF/LXMessage.py `validate_stamp` :278.
//

import XCTest
@testable import LXMFSwift
import ReticulumSwift

final class TicketTests: XCTestCase {

    private struct Party {
        let identity: Identity
        let router: LXMRouter
        var hash: Data { Destination.hash(identity: identity, appName: "lxmf", aspects: ["delivery"]) }
    }

    private func makeParty(cost: Int? = nil) async throws -> Party {
        let path = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-ticket-tests-\(UUID().uuidString).db").path
        addTeardownBlock {
            try? FileManager.default.removeItem(atPath: path)
            try? FileManager.default.removeItem(atPath: path + ".tickets.json")
        }
        let identity = Identity()
        let router = try await LXMRouter(identity: identity, databasePath: path)
        let destination = Destination(identity: identity, appName: "lxmf", aspects: ["delivery"])
        await router.adoptForTests(destination, cost: cost)
        return Party(identity: identity, router: router)
    }

    private func message(from sender: Party, to recipient: Party, _ text: String) -> LXMessage {
        LXMessage(destinationHash: recipient.hash, sourceIdentity: sender.identity,
                  content: Data(text.utf8), title: Data(), fields: nil, desiredMethod: .direct)
    }

    // MARK: - The book's own rules

    func testATicketIsReusedUntilItNeedsRenewingAndNotResentWithinADay() {
        var book = TicketBook()
        let peer = Data(repeating: 1, count: 16)
        let day = 86_400.0

        let first = book.generate(for: peer, now: 0)
        XCTAssertEqual(first?.expires, 21 * day)
        XCTAssertEqual(book.generate(for: peer, now: day)?.ticket, first?.ticket,
                       "20 days left is more than the 14-day renewal mark: same ticket")
        XCTAssertNotEqual(book.generate(for: peer, now: 8 * day)?.ticket, first?.ticket,
                          "13 days left is under it: a new one")

        book.noteDelivered(to: peer, now: 8 * day)
        XCTAssertNil(book.generate(for: peer, now: 8.5 * day), "one was delivered within the day")
        XCTAssertNotNil(book.generate(for: peer, now: 9.5 * day))
    }

    func testIssuedTicketsOutliveTheirExpiryByTheGraceAndNoLonger() {
        var book = TicketBook()
        let peer = Data(repeating: 2, count: 16)
        let day = 86_400.0
        _ = book.generate(for: peer, now: 0)

        XCTAssertEqual(book.inboundTickets(for: peer, now: 20 * day).count, 1)
        XCTAssertTrue(book.inboundTickets(for: peer, now: 22 * day).isEmpty, "expired: no longer validates")
        book.clean(now: 25 * day)
        XCTAssertFalse(book.inbound.isEmpty, "inside the 5-day grace it is kept on file")
        book.clean(now: 27 * day)
        XCTAssertTrue(book.inbound.isEmpty)
    }

    // MARK: - Charging

    func testAnUnstampedMessageIsMarkedButKeptUnlessStampsAreEnforced() async throws {
        let sender = try await makeParty()
        let recipient = try await makeParty(cost: 4)
        await recipient.router.registerIdentity(sender.identity)

        var first = message(from: sender, to: recipient, "no stamp, not enforced")
        let accepted = await recipient.router.lxmfDelivery(try first.pack(), method: .direct)
        XCTAssertTrue(accepted, "Python's default: accept, and only note that the stamp was missing")

        await recipient.router.setEnforceStamps(true)
        var second = message(from: sender, to: recipient, "no stamp, enforced")
        let refused = await recipient.router.lxmfDelivery(try second.pack(), method: .direct)
        XCTAssertFalse(refused)

        // The exemption Python gives a paper message: the user scanned it.
        var third = message(from: sender, to: recipient, "on paper")
        let paper = await recipient.router.lxmfDelivery(try third.pack(), method: .paper)
        XCTAssertTrue(paper)
    }

    func testProofOfWorkAtTheCostIsAcceptedUnderEnforcement() async throws {
        let sender = try await makeParty()
        let recipient = try await makeParty(cost: 4)
        await recipient.router.registerIdentity(sender.identity)
        await recipient.router.setEnforceStamps(true)

        var stamped = message(from: sender, to: recipient, "paid")
        _ = try stamped.pack()
        let (stamp, _) = await LXStamper.generateStamp(messageID: stamped.hash, cost: 4)
        stamped.stamp = try XCTUnwrap(stamp)
        stamped.packed = nil
        let accepted = await recipient.router.lxmfDelivery(try stamped.pack(), method: .direct)
        XCTAssertTrue(accepted)

        var forged = message(from: sender, to: recipient, "not paid")
        _ = try forged.pack()
        // A fixed stamp is not forged for every message: at cost 4 any stamp
        // meets the cost about 1 time in 16 per workblock, and the router
        // checks two (#185). So take the first candidate the router's own
        // check refuses for this message's hash, and only then send it.
        let forgedHash = forged.hash
        let candidates = (0...UInt8.max).lazy.map { last -> Data in
            var stamp = Data(repeating: 0xFF, count: LXStamper.STAMP_SIZE)
            stamp[stamp.count - 1] = last
            return stamp
        }
        forged.stamp = try XCTUnwrap(candidates.first { candidate in
            !LXStamper.receivedStampValid(stamp: candidate, cost: 4, material: forgedHash)
        }, "256 candidates all meeting cost 4 would be a 1 in 2^768 event")
        forged.packed = nil
        let refused = await recipient.router.lxmfDelivery(try forged.pack(), method: .direct)
        XCTAssertFalse(refused)
    }

    // MARK: - The whole exchange

    /// The recipient writes first and includes a ticket. The sender's reply is
    /// then accepted under enforcement with no work done, and a third party's
    /// identical-looking message is not.
    func testATicketLetsItsHolderReplyWithoutWorkAndNobodyElse() async throws {
        let friend = try await makeParty()
        let me = try await makeParty(cost: 12)
        await me.router.registerIdentity(friend.identity)
        await friend.router.registerIdentity(me.identity)
        await me.router.setEnforceStamps(true)

        var opening = message(from: me, to: friend, "here is a ticket")
        opening.includeTicket = true
        try? await me.router.handleOutbound(&opening)
        let wire = try XCTUnwrap(opening.packed)
        XCTAssertNotNil(opening.fields?[LXMFConstants.FIELD_TICKET], "the ticket rides as a field")

        let delivered = await friend.router.lxmfDelivery(wire, method: .direct)
        XCTAssertTrue(delivered)
        let held = await friend.router.tickets.outboundTicket(for: me.hash, now: Date().timeIntervalSince1970)
        XCTAssertEqual(held?.count, LXMFConstants.TICKET_LENGTH, "the friend kept it")

        var reply = message(from: friend, to: me, "thanks")
        try? await friend.router.handleOutbound(&reply)
        XCTAssertEqual(reply.stamp?.count, LXMFConstants.TICKET_LENGTH,
                       "stamped with the ticket: sixteen bytes and no proof of work")
        let accepted = await me.router.lxmfDelivery(try XCTUnwrap(reply.packed), method: .direct)
        XCTAssertTrue(accepted, "cost 12, enforced, and it is through")

        // Somebody else replays the same stamp bytes on their own message.
        let stranger = try await makeParty()
        await me.router.registerIdentity(stranger.identity)
        var replay = message(from: stranger, to: me, "let me in")
        _ = try replay.pack()
        replay.stamp = reply.stamp
        replay.packed = nil
        let refused = await me.router.lxmfDelivery(try replay.pack(), method: .direct)
        XCTAssertFalse(refused, "a ticket stamp is bound to the message id and to who it was issued to")
    }

    // MARK: - Sync limits

    /// A capped sync must leave what it did not fetch out of BOTH lists. The
    /// node deletes whatever is named in `haves`.
    func testACappedSyncNeverNamesAnUnfetchedMessageAsHeld() async throws {
        let me = try await makeParty()
        let offered = (1 ... 5).map { Data(repeating: UInt8($0), count: 32) }
        await me.router.rememberDelivered(offered[1])

        var lists = await me.router.syncLists(offered: offered)
        XCTAssertEqual(lists.wants.count, 4)
        XCTAssertEqual(lists.haves, [offered[1]])

        await me.router.setSyncLimits(maxMessages: 3, transferLimitKB: 128)
        lists = await me.router.syncLists(offered: offered)
        XCTAssertEqual(lists.wants, [offered[0], offered[2], offered[3]])
        XCTAssertEqual(lists.haves, [offered[1]],
                       "offered[4] was not fetched and is not held: it must not be here")
        let limit = await me.router.deliveryPerTransferLimitKB
        XCTAssertEqual(limit, 128)
    }

    /// The book is on disk, so a relaunch does not forget who may write.
    func testTicketsSurviveARelaunch() async throws {
        let path = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-ticket-persist-\(UUID().uuidString).db").path
        addTeardownBlock {
            try? FileManager.default.removeItem(atPath: path)
            try? FileManager.default.removeItem(atPath: path + ".tickets.json")
        }
        let identity = Identity()
        let peer = Data(repeating: 9, count: 16)

        let first = try await LXMRouter(identity: identity, databasePath: path)
        await first.rememberTicketForTests(Data(repeating: 7, count: 16), from: peer)

        let second = try await LXMRouter(identity: identity, databasePath: path)
        let held = await second.tickets.outboundTicket(for: peer, now: Date().timeIntervalSince1970)
        XCTAssertEqual(held, Data(repeating: 7, count: 16))
    }
}

private extension LXMRouter {
    /// Registering for real needs a transport; the cost check only needs the
    /// destination to be on file.
    func adoptForTests(_ destination: Destination, cost: Int?) {
        deliveryDestinations[destination.hash] = (destination, cost)
    }

    func rememberTicketForTests(_ ticket: Data, from source: Data) {
        tickets.remember(ticket, expires: Date().timeIntervalSince1970 + 3600, from: source)
        saveTickets()
    }
}
