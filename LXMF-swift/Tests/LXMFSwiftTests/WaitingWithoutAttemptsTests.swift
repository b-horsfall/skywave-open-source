import XCTest
@testable import LXMFSwift
@testable import ReticulumSwift
import CryptoKit

/// A message with no path, or with nothing online to carry it, waits in the
/// router's own queue without spending delivery attempts. Every test drives
/// the real `processOutbound`.
///
/// This departs from Python, which counts those passes; see port-deviations.md.
final class WaitingWithoutAttemptsTests: XCTestCase {

    // MARK: Fixtures

    /// A connected interface that keeps what it is asked to send, or refuses.
    private actor Wire: NetworkInterface {
        let id = "wire"
        let config = InterfaceConfig(id: "wire", name: "wire", type: .tcp, enabled: true, mode: .full,
                                     host: "127.0.0.1", port: 0, bitrate: 0)
        nonisolated var state: InterfaceState { .connected }
        private(set) var sent: [Data] = []
        private var refuses = false
        func refuse() { refuses = true }
        func connect() async throws {}
        func disconnect() async {}
        func send(_ data: Data) async throws {
            if refuses { throw LXMFError.transportNotAvailable }
            sent.append(data)
        }
        func setDelegate(_ delegate: any InterfaceDelegate) async {}
    }

    @MainActor
    private final class Reports: LXMRouterDelegate, @unchecked Sendable {
        var deferrals: [(reason: String, retryIn: TimeInterval, attempt: Int)] = []
        var failed: [Data] = []
        func router(_ router: LXMRouter, didDeferDelivery message: LXMessage, attempt: Int,
                    of maxAttempts: Int, retryIn: TimeInterval, reason: String) {
            deferrals.append((reason, retryIn, attempt))
        }
        func router(_ router: LXMRouter, didFailMessage message: LXMessage, reason: LXMFError) {
            failed.append(message.hash)
        }
    }

    private var dbPath: String!
    private let me = Identity()
    private let peer = Identity()
    private var address: Data { Destination.hash(identity: peer, appName: "lxmf", aspects: ["delivery"]) }

    override func setUp() {
        super.setUp()
        dbPath = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-waiting-\(UUID().uuidString).db").path
    }

    override func tearDown() {
        try? FileManager.default.removeItem(atPath: dbPath)
        super.tearDown()
    }

    private func makeRouter(carrier: Bool = true) async throws -> (LXMRouter, ReticulumTransport, Wire, Reports) {
        let router = try await LXMRouter(identity: me, databasePath: dbPath, carrierAvailable: carrier)
        let transport = ReticulumTransport()
        let wire = Wire()
        try await transport.addInterface(wire)
        await router.setTransport(transport)
        let reports = await Reports()
        await router.setDelegate(reports)
        return (router, transport, wire, reports)
    }

    private func message(_ body: String, age: TimeInterval = 0,
                         method: LXDeliveryMethod = .opportunistic) -> LXMessage {
        var message = LXMessage(destinationHash: address, sourceIdentity: me, content: Data(body.utf8),
                                title: Data(), fields: nil, desiredMethod: method)
        if age > 0 { message.timestamp = Date().timeIntervalSince1970 - age }
        return message
    }

    private func pathAppears(on transport: ReticulumTransport) async {
        await transport.getPathTable().record(entry: PathEntry(
            destinationHash: address, publicKeys: peer.publicKeys, interfaceId: "wire", hopCount: 1,
            randomBlob: Data((0..<10).map { _ in UInt8.random(in: 0...255) })))
    }

    /// Run `count` passes as though each one's wait had run out.
    private func passes(_ count: Int, on router: LXMRouter) async {
        for _ in 0..<count {
            await router.makeEverythingDueForTesting()
            await router.processOutbound()
        }
    }

    private func settle() async { try? await Task.sleep(nanoseconds: 150_000_000) }

    // MARK: No path

    func testNoPathNeverSpendsAnAttemptAndAsksLessAndLessOften() async throws {
        let (router, _, wire, reports) = try await makeRouter()
        var waiting = message("hello", method: .direct)
        try await router.handleOutbound(&waiting)
        await passes(12, on: router)
        await settle()

        let pending = await router.pendingOutbound
        XCTAssertEqual(pending.map(\.hash), [waiting.hash], "More passes than the attempt limit, and still pending")
        XCTAssertEqual(pending.first?.deliveryAttempts, 0, "None of them reached the network, so none is counted")
        XCTAssertEqual(pending.first?.awaitingPath, true)
        let sent = await wire.sent
        XCTAssertGreaterThanOrEqual(sent.count, 1, "The path request itself goes out")
        XCTAssertEqual(Set(sent.map(\.count)).count, 1, "And nothing else does: every packet is a path request")
        let failed = await reports.failed
        XCTAssertEqual(failed, [])

        let waits = await reports.deferrals.filter { $0.reason == LXMRouter.WAITING_FOR_ROUTE }.map(\.retryIn)
        XCTAssertGreaterThanOrEqual(waits.count, 2, "The path was asked for more than once")
        XCTAssertEqual(Array(waits.prefix(4)), [15, 30, 60, 120], "Each wait is twice the one before")
        XCTAssertEqual(waits.max(), LXMRouter.MAX_PATH_REQUEST_WAIT, "Up to ten minutes and no further")
    }

    func testAPathAppearingSendsItOnTheNextPass() async throws {
        let (router, transport, wire, _) = try await makeRouter()
        var waiting = message("hello")
        try await router.handleOutbound(&waiting)
        // Past its pathless tries and into the wait for a path.
        await passes(LXMRouter.MAX_PATHLESS_TRIES + 1, on: router)
        await settle()   // a path request is sent from its own task
        let before = await wire.sent.count

        await pathAppears(on: transport)
        // Not made due: its wait has minutes to run, and the path ends it.
        await router.processOutbound()

        let sent = await wire.sent.count - before
        XCTAssertEqual(sent, 1, "Handed to the interface on the first pass after the path arrived")
        let pending = await router.pendingOutbound
        XCTAssertTrue(pending.isEmpty)
        let stored = try await router.database.getMessage(id: waiting.hash)
        try await Task.sleep(nanoseconds: 100_000_000)
        let state = try await router.database.getMessage(id: waiting.hash)?.state
        XCTAssertEqual(state, .sent, "stored: \(String(describing: stored?.state))")
    }

    func testThreeMessagesWrittenWhileWaitingGoInTheOrderWritten() async throws {
        let (router, transport, wire, _) = try await makeRouter()
        for body in ["1", String(repeating: "2", count: 40), String(repeating: "3", count: 90)] {
            var next = message(body)
            try await router.handleOutbound(&next)
        }
        await passes(LXMRouter.MAX_PATHLESS_TRIES + 1, on: router)
        await settle()   // a path request is sent from its own task
        let before = await wire.sent.count
        await pathAppears(on: transport)
        await router.processOutbound()
        // The pump's own pass may have had them in hand already.
        for _ in 0..<100 where await wire.sent.count - before < 3 {
            try await Task.sleep(nanoseconds: 20_000_000)
        }

        let sizes = await wire.sent.dropFirst(before).map(\.count)
        XCTAssertEqual(sizes.count, 3)
        XCTAssertEqual(Set(sizes).count, 3)
        XCTAssertEqual(sizes, sizes.sorted(), "Shortest first is the order they were written in")
    }

    func testAMessageWaitingForARouteIsRestoredAfterARelaunchAndStillWaits() async throws {
        var waiting = message("hello", method: .direct)
        do {
            let (router, _, _, _) = try await makeRouter()
            try await router.handleOutbound(&waiting)
            await passes(2, on: router)
            await router.shutdown()
        }
        // The first router's last write has to land before a second opens the file.
        try await Task.sleep(nanoseconds: 500_000_000)
        let (relaunched, _, _, reports) = try await makeRouter()
        await passes(2, on: relaunched)
        await settle()
        let pending = await relaunched.pendingOutbound
        XCTAssertEqual(pending.map(\.hash), [waiting.hash])
        XCTAssertEqual(pending.first?.deliveryAttempts, 0)
        let said = await reports.deferrals.map(\.reason)
        XCTAssertTrue(said.contains(LXMRouter.WAITING_FOR_ROUTE), "And says again what it is waiting for")
    }

    /// An opportunistic message keeps the tries it always made before asking
    /// for a path, counted as they always were, and only then waits.
    func testAnOpportunisticMessageMakesItsPathlessTriesThenWaitsWithoutCounting() async throws {
        let (router, _, wire, reports) = try await makeRouter()
        var waiting = message("hello")
        try await router.handleOutbound(&waiting)
        let tries = LXMRouter.MAX_PATHLESS_TRIES - 1

        await passes(tries, on: router)
        await settle()
        var attempts = await router.pendingOutbound.first?.deliveryAttempts
        XCTAssertEqual(attempts, tries, "Each pathless try is an attempt, as before")
        var said = await reports.deferrals.map(\.reason)
        XCTAssertFalse(said.contains(LXMRouter.WAITING_FOR_ROUTE), "Still trying, not yet waiting")
        XCTAssertEqual(said.count, tries)
        print("PATHLESS TRIES: reasons \(said), packets on the wire \(await wire.sent.count)")

        await passes(10, on: router)
        await settle()
        attempts = await router.pendingOutbound.first?.deliveryAttempts
        XCTAssertEqual(attempts, tries, "Waiting for the path spends nothing further")
        said = await reports.deferrals.map(\.reason)
        XCTAssertEqual(said.filter { $0 == LXMRouter.WAITING_FOR_ROUTE }.count, 10)
        let failed = await reports.failed
        XCTAssertEqual(failed, [])
    }

    // MARK: Nothing to carry it

    func testWithNoCarrierNothingIsAttemptedOrCountedAndThenItGoes() async throws {
        let (router, transport, wire, reports) = try await makeRouter(carrier: false)
        await pathAppears(on: transport)
        var waiting = message("hello")
        try await router.handleOutbound(&waiting)
        await passes(12, on: router)
        await settle()

        var pending = await router.pendingOutbound
        XCTAssertEqual(pending.first?.deliveryAttempts, 0)
        var sent = await wire.sent.count
        XCTAssertEqual(sent, 0, "A path is known, and it still does not go: nothing is online")
        let said = await reports.deferrals.map(\.reason)
        XCTAssertEqual(said, [LXMRouter.WAITING_FOR_CONNECTION], "Said once, not on every pass")

        await router.setCarrierAvailable(true)
        for _ in 0..<100 {
            sent = await wire.sent.count
            if sent == 1 { break }
            try await Task.sleep(nanoseconds: 20_000_000)
        }
        XCTAssertEqual(sent, 1, "The carrier coming up starts the attempt without anything else asking")
        await settle()   // it leaves the queue once its row says it was sent
        pending = await router.pendingOutbound
        XCTAssertTrue(pending.isEmpty)
    }

    // MARK: Sent again as itself (Try Again, Leave in Mailbox)

    func testResendQueuesTheSameMessageOnceAndKeepsItsHash() async throws {
        let (router, transport, _, _) = try await makeRouter(carrier: false)
        await pathAppears(on: transport)
        var original = message("trailhead at 9")
        try await router.handleOutbound(&original)

        let whileQueued = await router.resend(original.hash, method: .direct)
        XCTAssertFalse(whileQueued, "Still queued, so it is not queued twice")

        await router.cancelPending(original.hash)
        await passes(2, on: router)
        var pending = await router.pendingOutbound
        XCTAssertTrue(pending.isEmpty)

        let again = await router.resend(original.hash, method: .propagated)
        XCTAssertTrue(again)
        pending = await router.pendingOutbound
        XCTAssertEqual(pending.map(\.hash), [original.hash], "Same hash, so the recipient drops a copy it already has")
        XCTAssertEqual(pending.first?.method, .propagated)
        XCTAssertEqual(pending.first?.deliveryAttempts, 0)
        XCTAssertEqual(pending.first?.timestamp, original.timestamp, "Keeps its place in the thread")

        let unknown = await router.resend(Data(repeating: 0x42, count: 32), method: .direct)
        XCTAssertFalse(unknown)
    }

    func testAnOldMessageSentAgainIsTriedAndNotFailedForItsAge() async throws {
        let (router, _, _, reports) = try await makeRouter(carrier: false)
        var old = message("see you Saturday", age: LXMRouter.MAX_OUTBOUND_AGE * 3)
        try await router.handleOutbound(&old)
        await passes(1, on: router)
        await settle()
        var failed = await reports.failed
        XCTAssertEqual(failed, [old.hash])

        let again = await router.resend(old.hash, method: .direct)
        XCTAssertTrue(again)
        await passes(3, on: router)
        await settle()
        let pending = await router.pendingOutbound
        XCTAssertEqual(pending.map(\.hash), [old.hash], "Try Again gives it a new day to get out")
        XCTAssertEqual(pending.first?.timestamp, old.timestamp)
        failed = await reports.failed
        XCTAssertEqual(failed, [old.hash], "Not failed a second time")
    }

    // MARK: Review fixes

    func testACancelledMessageIsNeverSent() async throws {
        let (router, transport, wire, _) = try await makeRouter(carrier: false)
        await pathAppears(on: transport)
        var doomed = message("delete me")
        try await router.handleOutbound(&doomed)
        await passes(2, on: router)

        await router.cancelPending(doomed.hash)
        await router.setCarrierAvailable(true)
        await router.connectionCameUp()
        await passes(3, on: router)
        await settle()

        let sent = await wire.sent.count
        XCTAssertEqual(sent, 0, "Deleted while it waited, so it never goes")
        let pending = await router.pendingOutbound
        XCTAssertTrue(pending.isEmpty)
    }

    /// Deleted while the pass is suspended in another send: one message is in
    /// the middle of a link set-up that will time out and throw, another is
    /// waiting for a path. The app deletes both rows. When the pass resumes,
    /// neither may be tried again or written back.
    func testACancelThatLandsWhileAPassIsSuspendedHolds() async throws {
        let (router, transport, wire, _) = try await makeRouter()
        var waiting = LXMessage(destinationHash: Data(repeating: 0x77, count: 16), sourceIdentity: me,
                                content: Data("waiting".utf8), title: Data(), fields: nil, desiredMethod: .direct)
        try await router.handleOutbound(&waiting)
        await settle()   // its own pass: waiting for a route
        await pathAppears(on: transport)
        var sending = message("in flight", method: .direct)
        try await router.handleOutbound(&sending)   // the pass opens a link that nobody answers

        for _ in 0..<200 {
            if await wire.sent.count >= 2 { break }   // a path request, then the link request
            try await Task.sleep(nanoseconds: 20_000_000)
        }
        await router.cancelPending(sending.hash)
        await router.cancelPending(waiting.hash)
        try await router.database.deleteMessage(id: sending.hash)
        try await router.database.deleteMessage(id: waiting.hash)
        let packetsAtCancel = await wire.sent.count

        // The link wait runs out (about twelve seconds) and the send throws.
        for _ in 0..<300 {
            if await router.pendingOutbound.isEmpty { break }
            try await Task.sleep(nanoseconds: 100_000_000)
        }
        try await Task.sleep(nanoseconds: 1_500_000_000)
        let pending = await router.pendingOutbound
        XCTAssertTrue(pending.isEmpty, "Both leave the queue")
        // What may still go out is the path request a failed link makes (see
        // "A delivery link that fails asks for the path again"); what must not
        // is another link request, which is what a retry would open with.
        let sizes = await wire.sent.map(\.count)
        let linkRequest = sizes[packetsAtCancel - 1]
        print("PACKETS: \(sizes), cancelled after \(packetsAtCancel)")
        XCTAssertFalse(sizes.dropFirst(packetsAtCancel).contains(linkRequest), "No second link, no retry")
        let inFlightRow = try await router.database.getMessage(id: sending.hash)
        let waitingRow = try await router.database.getMessage(id: waiting.hash)
        XCTAssertNil(inFlightRow, "Not written back after the throw")
        XCTAssertNil(waitingRow, "Not written back by the end-of-pass save")
    }

    /// A transfer that finishes after its message was cancelled writes nothing.
    /// (The full-record save just after a resource send returns is guarded the
    /// same way; it needs a live link transfer to reach and is not driven here.)
    func testASendThatSucceedsAfterItsMessageWasCancelledWritesNoState() async throws {
        let (router, _, _, _) = try await makeRouter(carrier: false)
        var doomed = message("delete me", method: .direct)
        try await router.handleOutbound(&doomed)
        await router.cancelPending(doomed.hash)
        await router.handleDeliveryProofReceived(messageHash: doomed.hash)
        await router.handlePropagationAccepted(messageHash: doomed.hash)
        try await Task.sleep(nanoseconds: 200_000_000)
        let state = try await router.database.getMessage(id: doomed.hash)?.state
        XCTAssertEqual(state, .cancelled, "Cancelled, as the cancel wrote it; neither Delivered nor Sent over it")
    }

    /// A group's copies, cancelled while they wait, are not restored by a
    /// relaunch: the cancel reaches their rows, not only the queue in memory.
    func testACancelReachesTheDatabaseSoARelaunchRestoresNothing() async throws {
        let group = Data(repeating: 0x6A, count: 16)
        var keep = message("one to one", method: .direct)
        do {
            let (router, _, _, _) = try await makeRouter(carrier: false)
            for body in ["copy one", "copy two"] {
                var copy = LXMessage(destinationHash: address, sourceIdentity: me, content: Data(body.utf8),
                                     title: Data(), fields: [LXMessage.FIELD_GROUP: group], desiredMethod: .direct)
                try await router.handleOutbound(&copy)
            }
            try await router.handleOutbound(&keep)
            await router.cancelPending { ($0.fields?[LXMessage.FIELD_GROUP] as? Data) == group }
            await router.shutdown()
        }
        try await Task.sleep(nanoseconds: 500_000_000)
        let (relaunched, _, wire, _) = try await makeRouter(carrier: false)
        let restored = await relaunched.pendingOutbound.map(\.hash)
        XCTAssertEqual(restored, [keep.hash], "Only the message nobody cancelled comes back")
        await relaunched.setCarrierAvailable(true)
        await passes(2, on: relaunched)
        let sizes = await wire.sent.map(\.count)
        XCTAssertTrue(sizes.allSatisfy { $0 < 60 }, "Nothing but path requests goes out: \(sizes)")
    }

    // MARK: Cancels for messages already out of the queue

    private func inFlight() async throws -> (LXMRouter, LXMessage, UUID) {
        let (router, _, _, _) = try await makeRouter()
        var sent = message("awaiting its proof", method: .direct)
        _ = try sent.pack()
        sent.state = .sent
        sent.deliveryAttempts = 1
        try await router.database.saveMessage(sent)
        let peerIdentity = Identity()
        let dest = Destination(identity: peerIdentity, appName: "lxmf", aspects: ["delivery"])
        var request = Data()
        request.append(Curve25519.KeyAgreement.PrivateKey().publicKey.rawRepresentation)
        request.append(Curve25519.Signing.PrivateKey().publicKey.rawRepresentation)
        request.append(IncomingLinkRequest.encodeSignaling(mtu: 500, mode: LinkConstants.MODE_DEFAULT))
        let header = PacketHeader(headerType: .header1, hasContext: false, transportType: .broadcast,
                                  destinationType: .single, packetType: .linkRequest, hopCount: 0)
        let packet = Packet(header: header, destination: dest.hash, context: 0x00, data: request)
        let link = Link(incomingRequest: try IncomingLinkRequest(data: request, packet: packet),
                        destination: dest, identity: peerIdentity)
        let token = UUID()
        await router.setAwaitingLinkProofForTesting(
            LXMRouter.AwaitingLinkProof(message: sent, link: link, proofHash: Data(repeating: 0x5A, count: 16),
                                        sentAt: Date(), token: token))
        return (router, sent, token)
    }

    /// Sent, its proof not back, then deleted: a proof timeout must not put it
    /// back in the queue to be sent again.
    func testACancelReachesAMessageStillAwaitingItsProof() async throws {
        let (router, sent, token) = try await inFlight()
        await router.cancelPending(sent.hash)
        await router.linkPacketTimedOut(messageHash: sent.hash, token: token)
        let queued = await router.pendingOutbound.contains { $0.hash == sent.hash }
        XCTAssertFalse(queued, "Not re-queued")
        let state = try await router.database.getMessage(id: sent.hash)?.state
        XCTAssertEqual(state, .cancelled)
    }

    /// Five hundred later cancels do not push out the one for a message that
    /// is still in flight.
    func testTheOldestCancelIsKeptWhileItsMessageIsStillInFlight() async throws {
        let (router, sent, _) = try await inFlight()
        // Its resource transfer is still outstanding, too.
        let resource = Data(repeating: 0x2E, count: 32)
        await router.setPendingResourceDeliveryForTesting(resource, message: sent.hash)
        await router.cancelPending(sent.hash)
        await router.setCarrierAvailable(false)
        for index in 0..<(LXMRouter.CANCELLED_MEMORY + 10) {
            var other = message("other \(index)", method: .direct)
            try await router.handleOutbound(&other)
        }
        await router.cancelPending { $0.hash != sent.hash }
        await passes(1, on: router)   // they leave the queue, and so can be forgotten
        var last = message("last", method: .direct)
        try await router.handleOutbound(&last)
        await router.cancelPending(last.hash)   // past the bound: the trim runs

        // The transfer fails late. Had the cancel been forgotten it would be
        // re-queued to be sent again, and its row written back to outbound.
        await router.handleOutboundResourceFailed(resourceHash: resource, resourceState: .failed)
        let queued = await router.pendingOutbound.contains { $0.hash == sent.hash }
        XCTAssertFalse(queued, "Still remembered as cancelled, so not re-queued")
        let state = try await router.database.getMessage(id: sent.hash)?.state
        XCTAssertEqual(state, .cancelled)
    }

    /// The order `NodeService.start` uses: the router is made, its restored
    /// queue gets a pass of its own, and only then are a transport and a
    /// delegate set. The wait must still be reported.
    func testARestoredMessageSaysItWaitsForAConnectionThoughItsFirstPassHadNoOneToTell() async throws {
        var waiting = message("hello", method: .direct)
        do {
            let (router, _, _, _) = try await makeRouter()
            try await router.handleOutbound(&waiting)
            await router.shutdown()
        }
        try await Task.sleep(nanoseconds: 500_000_000)
        let router = try await LXMRouter(identity: me, databasePath: dbPath, carrierAvailable: false)
        try await Task.sleep(nanoseconds: 300_000_000)   // the init's own pass, with no delegate
        let transport = ReticulumTransport()
        try await transport.addInterface(Wire())
        await router.setTransport(transport)
        let reports = await Reports()
        await router.setDelegate(reports)
        await passes(1, on: router)
        await settle()
        let said = await reports.deferrals.map(\.reason)
        XCTAssertEqual(said, [LXMRouter.WAITING_FOR_CONNECTION])
    }

    func testAMailboxMessageWithNoPathToTheNodeWaitsWithoutCountingThroughCarrierFlaps() async throws {
        let (router, _, _, reports) = try await makeRouter()
        let node = Data(repeating: 0x4E, count: 16)
        await router.setOutboundPropagationNode(node)
        var mail = message("via the mailbox", method: .propagated)
        try await router.handleOutbound(&mail)
        await passes(20, on: router)
        await settle()
        var attempts = await router.pendingOutbound.first?.deliveryAttempts
        XCTAssertEqual(attempts, 0, "Twenty passes with no path to the mailbox spend nothing")
        let waits = await reports.deferrals.filter { $0.reason == LXMRouter.WAITING_FOR_ROUTE }.map(\.retryIn)
        XCTAssertEqual(Array(waits.prefix(4)), [15, 30, 60, 120], "Asked for the mailbox's path less and less often")

        for _ in 0..<5 {
            await router.setCarrierAvailable(false)
            await passes(1, on: router)
            await router.setCarrierAvailable(true)
            await router.connectionCameUp()
            await passes(2, on: router)
        }
        await settle()
        attempts = await router.pendingOutbound.first?.deliveryAttempts
        XCTAssertEqual(attempts, 0, "Five reconnects cost nothing either")
        let failed = await reports.failed
        XCTAssertEqual(failed, [])
    }

    /// #133: a direct message queued before a relaunch still falls back to the
    /// mailbox. `tryPropagationOnFail` is not stored with the message, so the
    /// restored copy comes back without it; the router's own setting covers it.
    func testADirectMessageRestoredAfterARelaunchStillFallsBackToTheMailbox() async throws {
        let (before, _, _, _) = try await makeRouter(carrier: false)
        var queued = message("queued before the relaunch", method: .direct)
        queued.tryPropagationOnFail = true
        try await before.handleOutbound(&queued)

        // The relaunch: a new router reads the same database.
        let (router, transport, _, _) = try await makeRouter()
        var restored = await router.pendingOutbound.first
        XCTAssertEqual(restored?.hash, queued.hash, "Restored from disk")
        XCTAssertEqual(restored?.tryPropagationOnFail, false, "The flag is not stored with the message")

        let mailbox = Identity()
        let node = Destination.hash(identity: mailbox, appName: "lxmf", aspects: ["propagation"])
        await transport.getPathTable().record(entry: PathEntry(
            destinationHash: node, publicKeys: mailbox.publicKeys, interfaceId: "wire", hopCount: 1,
            randomBlob: Data((0..<10).map { _ in UInt8.random(in: 0...255) })))
        await router.setOutboundPropagationNode(node)
        await router.registerIdentity(peer)          // keys known, no path to them
        await router.setPropagationFallback(true)

        await passes(2, on: router)                  // a path wait, then the hand-off
        restored = await router.pendingOutbound.first { $0.hash == queued.hash }
        XCTAssertEqual(restored?.method, .propagated, "Handed to the mailbox after the first path wait")
    }

    /// A message for the mailbox goes when the mailbox can be reached, whether
    /// or not there is a path to its recipient. A regression guard: it passes
    /// on the code before the review too, and fails if the mailbox branch is
    /// made to wait for the recipient's path.
    func testAMailboxMessageDoesNotWaitForAPathToItsRecipient() async throws {
        let (router, transport, _, reports) = try await makeRouter()
        let mailbox = Identity()
        let node = Destination.hash(identity: mailbox, appName: "lxmf", aspects: ["propagation"])
        await transport.getPathTable().record(entry: PathEntry(
            destinationHash: node, publicKeys: mailbox.publicKeys, interfaceId: "wire", hopCount: 1,
            randomBlob: Data((0..<10).map { _ in UInt8.random(in: 0...255) })))
        await router.setOutboundPropagationNode(node)
        // Their keys are known (remembered from an earlier announce); only the
        // path to them is missing. With no keys the message cannot be sealed
        // for them, and waiting for their path is right.
        await router.registerIdentity(peer)
        var mail = message("via the mailbox", method: .propagated)
        try await router.handleOutbound(&mail)
        await router.makeEverythingDueForTesting()
        // The attempt opens a link to the node and waits on it; look while it does.
        let pass = Task { await router.processOutbound() }
        defer { pass.cancel() }
        var attempts = 0
        for _ in 0..<100 {
            attempts = await router.pendingOutbound.first?.deliveryAttempts ?? 0
            if attempts > 0 { break }
            try await Task.sleep(nanoseconds: 20_000_000)
        }
        XCTAssertEqual(attempts, 1, "Tried towards the mailbox")
        let said = await reports.deferrals.map(\.reason)
        XCTAssertFalse(said.contains(LXMRouter.WAITING_FOR_ROUTE), "Not held for a path to the recipient")
    }

    /// #128 follow-up: two messages on the mini waited a day for a mailbox it
    /// had no path to, while a live route to their recipient carried newer ones.
    func testAMailboxMessageGoesDirectWhenOnlyTheRecipientIsReachable() async throws {
        let (router, transport, _, _) = try await makeRouter()
        let unreachable = Destination.hash(identity: Identity(), appName: "lxmf", aspects: ["propagation"])
        await router.setOutboundPropagationNode(unreachable)
        await pathAppears(on: transport)
        var mail = message("via the mailbox", method: .propagated)
        try await router.handleOutbound(&mail)
        await router.makeEverythingDueForTesting()
        let pass = Task { await router.processOutbound() }
        defer { pass.cancel() }
        var method: LXDeliveryMethod?
        for _ in 0..<100 {
            method = await router.pendingOutbound.first?.method
            if method == .direct { break }
            try await Task.sleep(nanoseconds: 20_000_000)
        }
        XCTAssertEqual(method, .direct, "Sent to the recipient, not held for the mailbox")
    }

    /// Written to somebody whose route is gone: saved at once, direct if they
    /// answer within the grace, and the mailbox's after it.
    func testAMailboxMessageLooksForItsRecipientFirst() async throws {
        let (router, transport, wire, _) = try await makeRouter()
        await router.setPropagationFallback(true)
        let mailbox = Identity()
        let node = Destination.hash(identity: mailbox, appName: "lxmf", aspects: ["propagation"])
        await transport.getPathTable().record(entry: PathEntry(
            destinationHash: node, publicKeys: mailbox.publicKeys, interfaceId: "wire", hopCount: 1,
            randomBlob: Data((0..<10).map { _ in UInt8.random(in: 0...255) })))
        await router.setPropagationStampCost(1)
        await router.setOutboundPropagationNode(node)
        await router.registerIdentity(peer)

        var late = message("nobody there", method: .propagated)
        try await router.handleOutbound(&late, lookingFor: 0.4)
        let saved = try await router.database.getMessage(id: late.hash)
        XCTAssertNotNil(saved, "Saved before the look, not after it")
        await router.processOutbound()
        var attempts = await router.pendingOutbound.first?.deliveryAttempts
        XCTAssertEqual(attempts, 0, "Still looking")
        await settle()
        let asked = await wire.sent.contains { $0.range(of: address) != nil }
        XCTAssertTrue(asked, "Asks for the recipient")
        for _ in 0..<150 {
            attempts = await router.pendingOutbound.first?.deliveryAttempts
            if attempts == 1 { break }
            try await Task.sleep(nanoseconds: 20_000_000)
        }
        XCTAssertEqual(attempts, 1, "Tried when the look is over")
        let method = await router.pendingOutbound.first?.method
        XCTAssertEqual(method, .propagated)
        await router.shutdown()
    }

    func testARecipientFoundInTimeGetsAMailboxMessageDirect() async throws {
        let (router, transport, _, _) = try await makeRouter()
        await router.setPropagationFallback(true)
        let mailbox = Identity()
        let node = Destination.hash(identity: mailbox, appName: "lxmf", aspects: ["propagation"])
        await transport.getPathTable().record(entry: PathEntry(
            destinationHash: node, publicKeys: mailbox.publicKeys, interfaceId: "wire", hopCount: 1,
            randomBlob: Data((0..<10).map { _ in UInt8.random(in: 0...255) })))
        await router.setPropagationStampCost(1)
        await router.setOutboundPropagationNode(node)
        await router.registerIdentity(peer)
        var found = message("there after all", method: .propagated)
        try await router.handleOutbound(&found, lookingFor: 60)
        await pathAppears(on: transport)
        let pass = Task { await router.processOutbound() }
        defer { pass.cancel() }
        var method: LXDeliveryMethod?
        for _ in 0..<100 {
            method = await router.pendingOutbound.first?.method
            if method == .direct { break }
            try await Task.sleep(nanoseconds: 20_000_000)
        }
        XCTAssertEqual(method, .direct, "Goes to them as soon as they are found")
        await router.shutdown()
    }

    /// With the mailbox's price unheard there is no stamp to make, so the
    /// message waits for it and leaves when it is known.
    func testAMailboxMessageWaitsUntilItsStampCostIsKnown() async throws {
        let (router, transport, wire, reports) = try await makeRouter()
        let mailbox = Identity()
        let node = Destination.hash(identity: mailbox, appName: "lxmf", aspects: ["propagation"])
        await transport.getPathTable().record(entry: PathEntry(
            destinationHash: node, publicKeys: mailbox.publicKeys, interfaceId: "wire", hopCount: 1,
            randomBlob: Data((0..<10).map { _ in UInt8.random(in: 0...255) })))
        await router.setPropagationStampCost(nil)
        await router.setOutboundPropagationNode(node)
        await router.registerIdentity(peer)
        var mail = message("via the mailbox", method: .propagated)
        try await router.handleOutbound(&mail)
        await passes(2, on: router)
        await router.processOutbound()
        await settle()
        var attempts = await router.pendingOutbound.first?.deliveryAttempts
        XCTAssertEqual(attempts, 0)
        let asked = await wire.sent.filter { $0.range(of: node) != nil }.count
        XCTAssertGreaterThan(asked, 0, "Asks for the announce that says the cost")
        let waits = await reports.deferrals.filter { $0.reason == LXMRouter.WAITING_FOR_ROUTE }.map(\.retryIn)
        XCTAssertEqual(waits, [15, 30], "The path it has does not end the wait")

        await router.setPropagationStampCost(1)
        for _ in 0..<100 {
            attempts = await router.pendingOutbound.first?.deliveryAttempts
            if attempts == 1 { break }
            try await Task.sleep(nanoseconds: 20_000_000)
        }
        XCTAssertEqual(attempts, 1, "Leaves at once")
        await router.shutdown()
    }

    /// And it asks for that route: with the mailbox gone, two people on the
    /// same server otherwise never find each other again.
    func testAMailboxMessageLooksForItsRecipientWhileTheMailboxCannotBeFound() async throws {
        let (router, transport, wire, _) = try await makeRouter()
        let node = Data(repeating: 0x4E, count: 16)
        await router.setOutboundPropagationNode(node)
        await router.registerIdentity(peer)          // keys known, no path to them
        var mail = message("via the mailbox", method: .propagated)
        try await router.handleOutbound(&mail)
        await passes(1, on: router)
        await settle()
        var sent = await wire.sent
        XCTAssertTrue(sent.contains { $0.range(of: node) != nil }, "Asks for the mailbox")
        XCTAssertTrue(sent.contains { $0.range(of: address) != nil }, "Asks for the recipient too")

        // Their answer makes the message due, long before its wait is over.
        await pathAppears(on: transport)
        let pass = Task { await router.processOutbound() }
        defer { pass.cancel() }
        var method: LXDeliveryMethod?
        for _ in 0..<100 {
            method = await router.pendingOutbound.first?.method
            if method == .direct { break }
            try await Task.sleep(nanoseconds: 20_000_000)
        }
        XCTAssertEqual(method, .direct)
        sent = await wire.sent
        XCTAssertLessThanOrEqual(sent.filter { $0.count < 60 && $0.range(of: address) != nil }.count, 1, "Asked for them once")
    }

    /// A first text to somebody new waits for their announce. It brings the
    /// keys the mailbox needs, and also a route to a phone that is open now.
    func testAFirstTextGoesDirectWhenTheRecipientTurnsUp() async throws {
        for automatic in [true, false] {
            let (router, transport, _, _) = try await makeRouter()
            let mailbox = Identity()
            let node = Destination.hash(identity: mailbox, appName: "lxmf", aspects: ["propagation"])
            await transport.getPathTable().record(entry: PathEntry(
                destinationHash: node, publicKeys: mailbox.publicKeys, interfaceId: "wire", hopCount: 1,
                randomBlob: Data((0..<10).map { _ in UInt8.random(in: 0...255) })))
            await router.setOutboundPropagationNode(node)
            await router.setPropagationFallback(automatic)
            var first = message("nice to meet you", method: .propagated)
            try await router.handleOutbound(&first)
            await passes(1, on: router)              // no keys: waits for their announce
            var waiting = await router.pendingOutbound.first
            XCTAssertEqual(waiting?.awaitingPath, true)

            await pathAppears(on: transport)
            let pass = Task { await router.processOutbound() }
            defer { pass.cancel() }
            for _ in 0..<100 {
                waiting = await router.pendingOutbound.first
                if (waiting?.deliveryAttempts ?? 0) > 0 { break }
                try await Task.sleep(nanoseconds: 20_000_000)
            }
            XCTAssertEqual(waiting?.method, automatic ? .direct : .propagated,
                           "Mailbox only, as set in Settings, still means the mailbox")
        }
    }

    /// And not when the mailbox is reachable: the person chose the mailbox.
    func testAMailboxMessageStaysWithAReachableMailbox() async throws {
        let (router, transport, _, _) = try await makeRouter()
        let mailbox = Identity()
        let node = Destination.hash(identity: mailbox, appName: "lxmf", aspects: ["propagation"])
        await transport.getPathTable().record(entry: PathEntry(
            destinationHash: node, publicKeys: mailbox.publicKeys, interfaceId: "wire", hopCount: 1,
            randomBlob: Data((0..<10).map { _ in UInt8.random(in: 0...255) })))
        await router.setOutboundPropagationNode(node)
        await pathAppears(on: transport)
        var mail = message("via the mailbox", method: .propagated)
        try await router.handleOutbound(&mail)
        await router.makeEverythingDueForTesting()
        let pass = Task { await router.processOutbound() }
        defer { pass.cancel() }
        try await Task.sleep(nanoseconds: 300_000_000)
        let method = await router.pendingOutbound.first?.method
        XCTAssertEqual(method, .propagated)
    }

    func testASecondConnectionComingUpAsksForThePathAgainAtOnce() async throws {
        let (router, _, _, reports) = try await makeRouter()
        var waiting = message("hello", method: .direct)
        try await router.handleOutbound(&waiting)
        await settle()                // its own first pass: a 15 s wait
        await passes(2, on: router)   // the next look is now a minute away
        await settle()
        var waits = await reports.deferrals.filter { $0.reason == LXMRouter.WAITING_FOR_ROUTE }.map(\.retryIn)
        XCTAssertEqual(waits, [15, 30, 60])

        await router.connectionCameUp()
        await router.processOutbound()   // not made due: the connection is what ends the wait
        await settle()
        waits = await reports.deferrals.filter { $0.reason == LXMRouter.WAITING_FOR_ROUTE }.map(\.retryIn)
        XCTAssertEqual(waits, [15, 30, 60, 15], "Asked again at once, and the wait starts over")
    }

    func testLeavingAWaitIsReportedBeforeTheAttempt() async throws {
        let (router, transport, _, reports) = try await makeRouter()
        var waiting = message("hello")
        try await router.handleOutbound(&waiting)
        await passes(LXMRouter.MAX_PATHLESS_TRIES + 1, on: router)
        await pathAppears(on: transport)
        await router.processOutbound()
        await settle()
        let said = await reports.deferrals.map(\.reason)
        XCTAssertEqual(said.last, LXMRouter.ATTEMPT_STARTED, "So the bubble reads Sending, not still waiting")
    }

    /// A regression guard for `shouldAttemptDelivery`'s awaiting-path rule,
    /// which this deviation relies on and does not change.
    func testADirectMessagesWaitEndsWhenItsPathArrives() async throws {
        let (router, transport, _, _) = try await makeRouter()
        var waiting = message("hello", method: .direct)
        try await router.handleOutbound(&waiting)
        await settle()                // its own first pass: the next look is 15 s away
        let first = await router.pendingOutbound.first
        let pending = try XCTUnwrap(first)
        var due = await router.shouldAttemptDelivery(pending)
        XCTAssertFalse(due)
        await pathAppears(on: transport)
        due = await router.shouldAttemptDelivery(pending)
        XCTAssertTrue(due, "The path arriving ends the wait without the clock")
    }

    // MARK: What still counts, and what still fails

    func testAnAttemptThatReachesTheNetworkAndFailsStillCountsAndStillFailsAtTheLimit() async throws {
        let (router, transport, wire, reports) = try await makeRouter()
        await pathAppears(on: transport)
        await wire.refuse()
        var doomed = message("hello")
        try await router.handleOutbound(&doomed)
        await passes(3, on: router)
        let counted = await router.pendingOutbound.first?.deliveryAttempts ?? 0
        XCTAssertGreaterThanOrEqual(counted, 3, "A path is known and the send was tried: that is an attempt")

        await passes(LXMRouter.MAX_DELIVERY_ATTEMPTS + 1, on: router)
        await settle()
        let pending = await router.pendingOutbound
        XCTAssertTrue(pending.isEmpty)
        let failed = await reports.failed
        XCTAssertEqual(failed, [doomed.hash])
    }

    func testADayOldMessageFailsEvenWhileWaiting() async throws {
        let (router, _, _, reports) = try await makeRouter(carrier: false)
        var stale = message("hello", age: LXMRouter.MAX_OUTBOUND_AGE + 60)
        try await router.handleOutbound(&stale)
        await passes(1, on: router)
        await settle()
        let pending = await router.pendingOutbound
        XCTAssertTrue(pending.isEmpty)
        let failed = await reports.failed
        XCTAssertEqual(failed, [stale.hash], "The day-long backstop is unchanged")
    }

    func testAShortenedAgeLimitFailsSooner() async throws {
        let (router, _, _, reports) = try await makeRouter(carrier: false)
        await router.setMaxOutboundAge(30)
        var msg = message("hello", age: 60)
        try await router.handleOutbound(&msg)
        await passes(1, on: router)
        await settle()
        let failed = await reports.failed
        XCTAssertEqual(failed, [msg.hash], "A debug-shortened limit reaches Not Delivered")
    }

    func testTheAgeLimitNeverGoesBelowThirtySeconds() async throws {
        let (router, _, _, reports) = try await makeRouter(carrier: false)
        await router.setMaxOutboundAge(1)
        var msg = message("hello", age: 10)
        try await router.handleOutbound(&msg)
        await passes(1, on: router)
        await settle()
        let failed = await reports.failed
        XCTAssertTrue(failed.isEmpty, "The limit floors at 30 s")
    }
}

extension LXMRouter {
    func setPendingResourceDeliveryForTesting(_ resource: Data, message: Data) {
        pendingResourceDeliveries[resource] = message
    }

    /// End every pending message's wait, as time passing would.
    /// A pass of our own, not one that finds the pump already at it.
    func processOutboundWhenIdle() async {
        while processingOutbound { try? await Task.sleep(nanoseconds: 10_000_000) }
        await processOutbound()
    }
    func makeEverythingDueForTesting() {
        for index in pendingOutbound.indices { pendingOutbound[index].nextDeliveryAttempt = nil }
    }
}
