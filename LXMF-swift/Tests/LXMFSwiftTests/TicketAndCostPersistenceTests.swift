//
//  TicketAndCostPersistenceTests.swift
//  LXMFSwiftTests
//
//  What the router has to remember about tickets and stamp costs: that a
//  ticket arrived, that an absurd ticket is not worth keeping, and what each
//  peer charges, across a relaunch.
//

import XCTest
@testable import LXMFSwift
import ReticulumSwift

final class TicketAndCostPersistenceTests: XCTestCase {

    private struct Party {
        let identity: Identity
        let router: LXMRouter
        let path: String
        var hash: Data { Destination.hash(identity: identity, appName: "lxmf", aspects: ["delivery"]) }
    }

    private func makePath() -> String {
        let path = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-persist-tests-\(UUID().uuidString).db").path
        addTeardownBlock {
            for suffix in ["", ".tickets.json", ".stampcosts.json"] {
                try? FileManager.default.removeItem(atPath: path + suffix)
            }
        }
        return path
    }

    private func makeParty(cost: Int? = nil) async throws -> Party {
        let path = makePath()
        let identity = Identity()
        let router = try await LXMRouter(identity: identity, databasePath: path)
        let destination = Destination(identity: identity, appName: "lxmf", aspects: ["delivery"])
        await router.adoptForPersistenceTests(destination, cost: cost)
        return Party(identity: identity, router: router, path: path)
    }

    private func message(from sender: Party, to recipient: Party, _ text: String,
                         fields: [UInt8: Any]? = nil) -> LXMessage {
        LXMessage(destinationHash: recipient.hash, sourceIdentity: sender.identity,
                  content: Data(text.utf8), title: Data(), fields: fields, desiredMethod: .direct)
    }

    // MARK: - M3: a delivered ticket is recorded

    /// Through the router, as it happens: the message is sent and leaves the
    /// queue, and then its proof comes back.
    func testATicketThatWasDeliveredIsNotSentAgainTheSameDay() async throws {
        let me = try await makeParty(cost: 12)
        let friend = try await makeParty()

        var first = message(from: me, to: friend, "here is a ticket")
        first.includeTicket = true
        try await me.router.handleOutbound(&first)
        XCTAssertNotNil(first.fields?[LXMFConstants.FIELD_TICKET])

        await me.router.dropFromQueueForPersistenceTests(first.hash)   // what `processOutbound` does once sent
        await me.router.handleDeliveryProofReceived(messageHash: first.hash)

        var second = message(from: me, to: friend, "no ticket needed")
        second.includeTicket = true
        try await me.router.handleOutbound(&second)
        XCTAssertNil(second.fields?[LXMFConstants.FIELD_TICKET], "one arrived today: not another")
        let carriers = await me.router.ticketCarriers.count
        XCTAssertEqual(carriers, 0, "noted, and forgotten")
    }

    func testAnUndeliveredTicketIsSentAgainAndTheListStaysBounded() async throws {
        let me = try await makeParty(cost: 12)
        let friend = try await makeParty()

        for index in 0 ..< LXMRouter.MAX_TICKET_CARRIERS + 5 {
            var next = message(from: me, to: friend, "message \(index)")
            next.includeTicket = true
            try await me.router.handleOutbound(&next)
            XCTAssertNotNil(next.fields?[LXMFConstants.FIELD_TICKET], "no proof yet: it rides again")
        }
        let carriers = await me.router.ticketCarriers.count
        XCTAssertEqual(carriers, LXMRouter.MAX_TICKET_CARRIERS)
    }

    // MARK: - M4: an absurd expiry

    func testATicketWithAnInfiniteOrAbsurdExpiryIsNotKeptAndTheBookStillSaves() async throws {
        let me = try await makeParty()
        let peer = try await makeParty()
        await me.router.registerIdentity(peer.identity)
        let now = Date().timeIntervalSince1970
        let ticket = Data(repeating: 7, count: LXMFConstants.TICKET_LENGTH)

        for (index, expires) in [Double.infinity, now + 100 * 86_400, Double.nan].enumerated() {
            var bad = message(from: peer, to: me, "bad ticket \(index)",
                              fields: [LXMFConstants.FIELD_TICKET: [expires, ticket] as [Any]])
            let accepted = await me.router.lxmfDelivery(try bad.pack(), method: .direct)
            XCTAssertTrue(accepted, "the message itself is fine")
            let held = await me.router.tickets.outboundTicket(for: peer.hash, now: now)
            XCTAssertNil(held, "expiry \(expires) is not one a ticket can have")
        }

        var good = message(from: peer, to: me, "good ticket",
                           fields: [LXMFConstants.FIELD_TICKET: [now + 21 * 86_400, ticket] as [Any]])
        let accepted = await me.router.lxmfDelivery(try good.pack(), method: .direct)
        XCTAssertTrue(accepted)

        // And it reached the disk: a relaunch still holds it.
        let relaunched = try await LXMRouter(identity: me.identity, databasePath: me.path)
        let held = await relaunched.tickets.outboundTicket(for: peer.hash, now: now)
        XCTAssertEqual(held, ticket)
    }

    // MARK: - M6: learned stamp costs survive a relaunch

    func testALearnedStampCostSurvivesARelaunch() async throws {
        let path = makePath()
        let identity = Identity()
        let peer = Data(repeating: 0x61, count: 16)
        let announce = packLXMF(.array([.binary(Data("Peer".utf8)), .uint(12)]))

        let first = try await LXMRouter(identity: identity, databasePath: path)
        await first.cacheStampCost(fromAppData: announce, for: peer)
        await first.shutdown()

        let second = try await LXMRouter(identity: identity, databasePath: path)
        let cached = await second.outboundStampCosts[peer]
        let cost = cached?.1
        XCTAssertEqual(cost, 12, "without this the first message after a relaunch goes unstamped")
    }

    /// A peer that stops charging is believed, as Python believes it, and the
    /// old cost does not come back after a relaunch.
    func testAPeerThatDropsItsCostIsForgotten() async throws {
        let path = makePath()
        let identity = Identity()
        let peer = Data(repeating: 0x62, count: 16)
        let charging = packLXMF(.array([.binary(Data("Peer".utf8)), .uint(30)]))
        let free = packLXMF(.array([.binary(Data("Peer".utf8)), .null]))

        let first = try await LXMRouter(identity: identity, databasePath: path)
        await first.cacheStampCost(fromAppData: charging, for: peer)
        let learned = await first.outboundStampCosts[peer]
        XCTAssertEqual(learned?.1, 30)

        await first.cacheStampCost(fromAppData: free, for: peer)
        let afterFree = await first.outboundStampCosts[peer]
        XCTAssertNil(afterFree?.1, "they announced with no cost, so there is nothing to pay")
        await first.shutdown()

        let second = try await LXMRouter(identity: identity, databasePath: path)
        let reloaded = await second.outboundStampCosts[peer]
        XCTAssertNil(reloaded?.1, "and the old cost must not be read back from disk")
    }

    func testStoredCostsThatAreOldOrOutOfRangeAreNotLoaded() throws {
        let url = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-costs-\(UUID().uuidString).json")
        addTeardownBlock { try? FileManager.default.removeItem(at: url) }
        let now = Date()
        let fresh = String(repeating: "aa", count: 16)
        let stored: [String: [Double]] = [
            fresh: [now.timeIntervalSince1970 - 86_400, 14],
            String(repeating: "bb", count: 16): [now.timeIntervalSince1970 - 46 * 86_400, 14],  // expired
            String(repeating: "cc", count: 16): [now.timeIntervalSince1970, 255],               // impossible
            String(repeating: "dd", count: 16): [now.timeIntervalSince1970, 0],
            "not hex": [now.timeIntervalSince1970, 14],
        ]
        try JSONEncoder().encode(stored).write(to: url)

        let loaded = LXMRouter.loadStampCosts(from: url, now: now)
        XCTAssertEqual(loaded.count, 1)
        XCTAssertEqual(loaded[Data(repeating: 0xaa, count: 16)]?.1, 14)
    }

    // MARK: - An announce flood

    private func destination(_ n: Int) -> Data {
        var bytes = Data(repeating: 0, count: 16)
        bytes[0] = UInt8(n >> 16 & 0xff); bytes[1] = UInt8(n >> 8 & 0xff); bytes[2] = UInt8(n & 0xff)
        return bytes
    }

    private func storedCosts(_ path: String) -> [String: [Double]]? {
        guard let data = try? Data(contentsOf: URL(fileURLWithPath: path + ".stampcosts.json")) else { return nil }
        return try? JSONDecoder().decode([String: [Double]].self, from: data)
    }

    /// Anyone can announce a cost. However many do, the table and its file
    /// stop at the limit, keep the ones heard last, and lose the expired.
    func testAFloodOfAnnouncedCostsCannotGrowTheTableOrItsFile() async throws {
        let path = makePath()
        let router = try await LXMRouter(identity: Identity(), databasePath: path)
        let announce = packLXMF(.array([.binary(Data("Peer".utf8)), .uint(12)]))
        let limit = LXMRouter.STAMP_COST_LIMIT

        // One heard 46 days ago, which only loading used to drop.
        let stale = Data(repeating: 0xEE, count: 16)
        await router.seedCostForPersistenceTests(stale, heard: Date().addingTimeInterval(-46 * 86_400))

        for n in 0..<(limit + 300) {
            await router.cacheStampCost(fromAppData: announce, for: destination(n))
        }
        let count = await router.outboundStampCosts.count
        XCTAssertEqual(count, limit)
        let expired = await router.outboundStampCosts[stale]
        XCTAssertNil(expired, "an expired cost is dropped in memory too")
        let oldest = await router.outboundStampCosts[destination(0)]
        let newest = await router.outboundStampCosts[destination(limit + 299)]
        XCTAssertNil(oldest)
        XCTAssertNotNil(newest, "the most recently heard are the ones kept")

        await router.shutdown()
        XCTAssertEqual(storedCosts(path)?.count, limit)

        // A file left oversized by an earlier build is cut down as it loads.
        var bloated: [String: [Double]] = [:]
        let now = Date().timeIntervalSince1970
        for n in 0..<(limit + 300) { bloated[TicketBook.key(destination(n))] = [now - Double(n), 12] }
        let url = URL(fileURLWithPath: path + ".stampcosts.json")
        try JSONEncoder().encode(bloated).write(to: url)
        XCTAssertEqual(LXMRouter.loadStampCosts(from: url).count, limit)
    }

    /// A burst of announces is one write, a little later, and never lost to
    /// a shutdown in between.
    func testABurstOfAnnouncedCostsIsWrittenOnceAndFlushedOnShutdown() async throws {
        let path = makePath()
        let router = try await LXMRouter(identity: Identity(), databasePath: path)
        await router.setCostSaveDelayForPersistenceTests(.milliseconds(300))
        let announce = packLXMF(.array([.binary(Data("Peer".utf8)), .uint(12)]))

        for n in 0..<50 { await router.cacheStampCost(fromAppData: announce, for: destination(n)) }
        XCTAssertNil(storedCosts(path), "the file was rewritten inside the burst")

        try await Task.sleep(for: .milliseconds(700))
        XCTAssertEqual(storedCosts(path)?.count, 50, "the burst was never written")

        await router.cacheStampCost(fromAppData: announce, for: destination(50))
        XCTAssertEqual(storedCosts(path)?.count, 50)
        await router.shutdown()
        XCTAssertEqual(storedCosts(path)?.count, 51, "a shutdown must not lose the write that was waiting")
    }
}

private extension LXMRouter {
    func adoptForPersistenceTests(_ destination: Destination, cost: Int?) {
        deliveryDestinations[destination.hash] = (destination, cost)
    }
    func seedCostForPersistenceTests(_ destination: Data, heard: Date) {
        outboundStampCosts[destination] = (heard, 12)
    }
    func setCostSaveDelayForPersistenceTests(_ delay: Duration) {
        stampCostSaveDelay = delay
    }

    func dropFromQueueForPersistenceTests(_ hash: Data) {
        pendingOutbound.removeAll { $0.hash == hash }
    }
}
