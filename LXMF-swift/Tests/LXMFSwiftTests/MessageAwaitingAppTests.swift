//
//  MessageAwaitingAppTests.swift
//  LXMFSwiftTests
//
//  A message is saved and confirmed before the app is handed it. If the app is
//  killed in between, the router has to be able to say so on the next launch.
//

import XCTest
import GRDB
@testable import LXMFSwift
import ReticulumSwift

final class MessageAwaitingAppTests: XCTestCase {

    private var path = ""
    private let me = Identity()
    private let sender = Identity()

    override func setUp() {
        super.setUp()
        path = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-awaiting-\(UUID().uuidString).db").path
    }

    override func tearDown() {
        try? FileManager.default.removeItem(atPath: path)
        super.tearDown()
    }

    private func arrive(_ body: String, at router: LXMRouter) async throws -> LXMessage {
        await router.registerIdentity(sender)
        let mine = Destination.hash(identity: me, appName: "lxmf", aspects: ["delivery"])
        var message = LXMessage(destinationHash: mine, sourceIdentity: sender, content: Data(body.utf8),
                                title: Data(), fields: nil, desiredMethod: .direct)
        let outcome = await router.receiveDelivery(try message.pack(), method: .direct)
        XCTAssertEqual(outcome, .accepted)
        return message
    }

    func testAMessageNobodyTookIsStillWaitingAfterARestart() async throws {
        var ids: [Data] = []
        do {
            let router = try await LXMRouter(identity: me, databasePath: path)
            ids.append(try await arrive("one", at: router).hash)
            ids.append(try await arrive("two", at: router).hash)
            // The app took the first and was killed before the second.
            await router.markHandedToApp(ids[0])
        }

        let router = try await LXMRouter(identity: me, databasePath: path)
        let waiting = await router.messagesAwaitingApp()
        XCTAssertEqual(waiting, [ids[1]])
        let message = await router.receivedMessage(ids[1])
        XCTAssertEqual(message?.content, Data("two".utf8))
        XCTAssertEqual(message?.incoming, true)
        XCTAssertEqual(message?.signatureValidated, true, "it was checked when it arrived")

        await router.markHandedToApp(ids[1])
        let left = await router.messagesAwaitingApp()
        XCTAssertEqual(left, [])
    }

    /// On a restart the store before may still be closing.
    func testOpeningWaitsForALock() throws {
        let other = try DatabaseQueue(path: path)
        try other.write { try $0.execute(sql: "CREATE TABLE before (x)") }
        let locked = expectation(description: "locked"), done = expectation(description: "done")
        DispatchQueue.global().async {
            try? other.inDatabase { db in
                try db.execute(sql: "BEGIN EXCLUSIVE")
                locked.fulfill()
                Thread.sleep(forTimeInterval: 0.5)
                try db.execute(sql: "COMMIT")
            }
            done.fulfill()
        }
        wait(for: [locked], timeout: 5)
        XCTAssertNoThrow(try LXMFDatabase(path: path))
        wait(for: [done], timeout: 5)
    }

    func testSavingItAgainDoesNotAskForItAgain() async throws {
        let router = try await LXMRouter(identity: me, databasePath: path)
        let message = try await arrive("once", at: router)
        await router.markHandedToApp(message.hash)
        let stored = await router.receivedMessage(message.hash)
        try await router.database.saveMessage(XCTUnwrap(stored), awaitingApp: true)
        let waiting = await router.messagesAwaitingApp()
        XCTAssertEqual(waiting, [])
    }

    // MARK: - What a look in a mailbox came to

    private actor Checks {
        private(set) var all: [MailboxCheck] = []
        func add(_ check: MailboxCheck) { all.append(check) }
    }

    func testALookThatCouldNotStartIsReported() async throws {
        let router = try await LXMRouter(identity: me, databasePath: path)
        let checks = Checks()
        await router.setOnMailboxCheck { check in Task { await checks.add(check) } }
        do {
            try await router.syncFromPropagationNode()
            XCTFail("there is no mailbox to look in")
        } catch {}
        for _ in 0 ..< 100 where await checks.all.isEmpty { try await Task.sleep(for: .milliseconds(20)) }
        let all = await checks.all
        XCTAssertEqual(all.count, 1)
        XCTAssertNotNil(all.first?.failure)
    }

    func testEveryMessageIsCountedOnceByWhatBecameOfIt() {
        var check = MailboxCheck()
        check.listed = 6
        check.wanted = 5
        check.received = 5
        check.count(accepted: true, saved: true)
        check.count(accepted: true, saved: true)
        check.count(accepted: false, saved: true)
        check.count(accepted: false, saved: false)
        check.count(accepted: nil, saved: nil)
        check.left = 2
        XCTAssertEqual(check.summary, "listed 6, wanted 5, received 5, saved 2, unreadable 1, "
                       + "refused or already here 1, could not be saved 1, left there 2")
        XCTAssertEqual(MailboxCheck().summary, "listed 0, wanted 0, received 0, saved 0")
    }
}
