//
//  StampCeilingTests.swift
//  LXMFSwiftTests
//
//  How much proof of work a stranger's announce can make this device do.
//
//  A cost comes from the peer and each step doubles the work, so there is a
//  ceiling; the work can be stopped; and it runs where it cannot starve the
//  rest of the process.
//

import XCTest
@testable import LXMFSwift
import ReticulumSwift

final class StampCeilingTests: XCTestCase {

    private let identity = Identity()

    private func makeRouter() async throws -> LXMRouter {
        let path = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-ceiling-tests-\(UUID().uuidString).db").path
        addTeardownBlock {
            try? FileManager.default.removeItem(atPath: path)
            try? FileManager.default.removeItem(atPath: path + ".tickets.json")
            try? FileManager.default.removeItem(atPath: path + ".stampcosts.json")
        }
        return try await LXMRouter(identity: identity, databasePath: path)
    }

    private func message(to peer: Data) -> LXMessage {
        LXMessage(destinationHash: peer, sourceIdentity: identity,
                  content: Data("hello".utf8), title: Data(), fields: nil, desiredMethod: .direct)
    }

    private func announce(cost: UInt64) -> Data {
        packLXMF(.array([.binary(Data("Peer".utf8)), .uint(cost)]))
    }

    /// Runs `body` off the test thread and fails if it has not finished in
    /// time, instead of hanging the suite the way the bug did.
    private func finishes(within seconds: TimeInterval, _ what: String,
                          _ body: @escaping @Sendable () async -> Void) {
        let done = expectation(description: what)
        Task.detached(priority: .userInitiated) { await body(); done.fulfill() }
        wait(for: [done], timeout: seconds)
    }

    private func waitFor(_ expectation: XCTestExpectation, _ seconds: TimeInterval) {
        wait(for: [expectation], timeout: seconds)
    }

    // MARK: - The ceiling

    func testACostAboveTheCeilingFailsTheMessageWithItsNumber() async throws {
        let router = try await makeRouter()
        let peer = Data(repeating: 0x21, count: 16)
        let cost = LXStamper.MAX_UNATTENDED_COST + 1
        await router.cacheStampCost(fromAppData: announce(cost: UInt64(cost)), for: peer)

        let outcome = OutcomeBox()
        let message = self.message(to: peer)
        finishes(within: 20, "the send is refused, not worked on") {
            var copy = message
            do { try await router.handleOutbound(&copy); outcome.set("sent") }
            catch LXMFError.stampCostTooHigh(let refused, let mailbox) {
                outcome.set("refused \(refused) \(mailbox)")
            } catch { outcome.set("\(error)") }
        }
        await router.shutdown()
        XCTAssertEqual(outcome.value, "refused \(Double(cost)) false")
        XCTAssertEqual(LXMFError.stampCostTooHigh(cost: 30, mailbox: false).errorDescription,
                       "This person's inbox asks for more work than Hail will do for one message (cost 30).")
    }

    func testAnOrdinaryCostIsStillPaid() async throws {
        let router = try await makeRouter()
        let peer = Data(repeating: 0x22, count: 16)
        await router.cacheStampCost(fromAppData: announce(cost: 8), for: peer)

        var message = self.message(to: peer)
        try await router.handleOutbound(&message)
        let stamp = try XCTUnwrap(message.stamp)
        XCTAssertTrue(LXStamper.stampValid(stamp: stamp, cost: 8,
                                           workblock: LXStamper.stampWorkblock(material: message.hash)))
    }

    // MARK: - Starvation and cancellation

    /// Three stamps that can never finish are in flight. A message to somebody
    /// who charges nothing must still go straight through, and stopping the
    /// router must end the three.
    func testAStampInFlightBlocksNothingElseAndStopsWithTheRouter() async throws {
        let router = try await makeRouter()
        await router.setStampCostCeilingForTests(250)
        let costly = (0 ..< 3).map { Data(repeating: 0x30 + UInt8($0), count: 16) }
        for peer in costly {
            // 100 is `Stamps.costCap`: the most the stamper will try (RNS 1.6 refuses above it), never finishing.
            await router.cacheStampCost(fromAppData: announce(cost: 100), for: peer)
        }

        let ended = OutcomeBox()
        let allEnded = expectation(description: "the stamps in flight end when the router stops")
        allEnded.expectedFulfillmentCount = costly.count
        for peer in costly {
            let message = self.message(to: peer)
            Task.detached(priority: .userInitiated) {
                var copy = message
                do { try await router.handleOutbound(&copy); ended.set("sent") }
                catch is CancellationError { ended.set("cancelled") }
                catch { ended.set("\(error)") }
                allEnded.fulfill()
            }
        }
        // Long enough for all three to be at work.
        Thread.sleep(forTimeInterval: 2)

        let free = self.message(to: Data(repeating: 0x40, count: 16))
        let sent = OutcomeBox()
        finishes(within: 30, "a message with no cost is not held up") {
            var copy = free
            do { try await router.handleOutbound(&copy); sent.set("sent") } catch { sent.set("\(error)") }
        }
        XCTAssertEqual(sent.value, "sent")

        finishes(within: 30, "shutdown returns") { await router.shutdown() }
        waitFor(allEnded, 30)
        XCTAssertEqual(ended.value, "cancelled")
    }

    func testCancellingTheCallerStopsTheStamper() {
        let workblock = Data(repeating: 0xAB, count: 64)
        let result = OutcomeBox()
        let task = Task.detached {
            let (stamp, _) = await LXStamper.generateStampParallel(workblock: workblock, cost: 250)
            result.set(stamp == nil ? "nothing" : "a stamp")
        }
        Thread.sleep(forTimeInterval: 0.5)
        task.cancel()
        finishes(within: 30, "the workers stop") { await task.value }
        XCTAssertEqual(result.value, "nothing")
    }

    // MARK: - Answers nobody asked the owner about

    func testOnlyACostWithNoTicketCountsAsUnpaid() async throws {
        let router = try await makeRouter()
        let free = Data(repeating: 0x51, count: 16)
        let charges = Data(repeating: 0x52, count: 16)
        let gaveATicket = Data(repeating: 0x53, count: 16)
        await router.cacheStampCost(fromAppData: announce(cost: 12), for: charges)
        await router.cacheStampCost(fromAppData: announce(cost: 12), for: gaveATicket)
        await router.rememberTicketForCeilingTests(Data(repeating: 7, count: 16), from: gaveATicket)

        let a = await router.unpaidStampCost(for: free)
        let b = await router.unpaidStampCost(for: charges)
        let c = await router.unpaidStampCost(for: gaveATicket)
        XCTAssertNil(a)
        XCTAssertEqual(b, 12)
        XCTAssertNil(c, "their ticket stands in for the stamp, so nothing is computed")
    }
}

private final class OutcomeBox: @unchecked Sendable {
    private let lock = NSLock()
    private var stored: String?
    var value: String? { lock.lock(); defer { lock.unlock() }; return stored }
    func set(_ value: String) { lock.lock(); stored = value; lock.unlock() }
}

private extension LXMRouter {
    func setStampCostCeilingForTests(_ cost: Int) { stampCostCeiling = cost }

    func rememberTicketForCeilingTests(_ ticket: Data, from source: Data) {
        tickets.remember(ticket, expires: Date().timeIntervalSince1970 + 3600, from: source)
    }
}
