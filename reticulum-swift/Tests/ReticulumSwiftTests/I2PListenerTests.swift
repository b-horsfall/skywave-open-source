//
//  I2PListenerTests.swift
//  ReticulumSwiftTests
//
//  Being reachable over I2P, against the same scripted SAM bridge as
//  I2PInterfaceTests. Nothing here touches a real router or the I2P network.
//

import XCTest
@testable import ReticulumSwift

/// The key a listener loads and saves, standing in for the Keychain, and a
/// record of the peers it handed over.
final class KeyBox: @unchecked Sendable {
    struct Unreadable: LocalizedError {
        var errorDescription: String? { "The key store could not be read." }
    }

    private let lock = NSLock()
    private var _key: String?
    private var _saves = 0
    private var _added: [I2PInterface] = []
    private var _removed: [String] = []
    private var _failLoad = false
    private var _failSave = false
    init(_ key: String? = nil) { _key = key }
    var key: String? { lock.lock(); defer { lock.unlock() }; return _key }
    var saves: Int { lock.lock(); defer { lock.unlock() }; return _saves }
    var added: [I2PInterface] { lock.lock(); defer { lock.unlock() }; return _added }
    var removed: [String] { lock.lock(); defer { lock.unlock() }; return _removed }
    var failLoad: Bool {
        get { lock.lock(); defer { lock.unlock() }; return _failLoad }
        set { lock.lock(); _failLoad = newValue; lock.unlock() }
    }
    var failSave: Bool {
        get { lock.lock(); defer { lock.unlock() }; return _failSave }
        set { lock.lock(); _failSave = newValue; lock.unlock() }
    }
    func load() throws -> String? {
        if failLoad { throw Unreadable() }
        return key
    }
    func save(_ key: String) throws {
        if failSave { throw Unreadable() }
        lock.lock(); _key = key; _saves += 1; lock.unlock()
    }
    func add(_ peer: I2PInterface) { lock.lock(); _added.append(peer); lock.unlock() }
    func remove(_ id: String) { lock.lock(); _removed.append(id); lock.unlock() }
}

final class I2PListenerTests: XCTestCase {

    private var bridge: MockSAMBridge!
    private let ifacKey = Data(repeating: 7, count: 64)

    override func setUpWithError() throws { bridge = try MockSAMBridge() }
    override func tearDown() { bridge.stop() }

    private func makeListener(_ box: KeyBox) throws -> I2PListener {
        var timing = I2PInterface.Timing()
        timing.reconnectWait = 0.3
        timing.sam.router = 2
        return try I2PListener(
            config: InterfaceConfig(id: "i2p-inbound", name: "I2P", type: .i2p, enabled: true, mode: .full,
                                    host: "", port: 0, bitrate: I2PInterface.bitrateGuess,
                                    ifacSize: 16, ifacKey: ifacKey),
            router: bridge.router,
            loadKey: { try box.load() }, saveKey: { try box.save($0) }, timing: timing)
    }

    /// Stand in for the transport: `addInterface` sets the delegate and then
    /// connects, and `removeInterface` disconnects.
    private func wire(_ listener: I2PListener, _ box: KeyBox, _ recorder: I2PRecorder) async {
        await listener.setPeerCallbacks(
            onPeerAdded: { peer in
                box.add(peer)
                await peer.setDelegate(recorder)
                try? await peer.connect()
            },
            onPeerRemoved: { id in
                box.remove(id)
                await box.added.first { $0.id == id }?.disconnect()
            })
    }

    private func wait(_ what: String, timeout: TimeInterval = 5, until condition: () async -> Bool) async {
        let deadline = Date().addingTimeInterval(timeout)
        while Date() < deadline {
            if await condition() { return }
            try? await Task.sleep(nanoseconds: 20_000_000)
        }
        XCTFail("timed out waiting for \(what)")
    }

    func testTheFirstRunAsksTheRouterForAKeyAndKeepsIt() async throws {
        let box = KeyBox()
        let listener = try makeListener(box)
        XCTAssertFalse(listener.transmitsDirectly, "a listener is a parent: nothing is sent to it")
        try await listener.connect()
        await wait("listening") { await listener.state == .connected }

        XCTAssertEqual(box.key, Fixtures.privateKey)
        XCTAssertEqual(box.saves, 1)
        let address = await listener.address
        XCTAssertEqual(address, Fixtures.privateB32)

        let commands = bridge.commands.filter { !$0.hasPrefix("HELLO") }
        XCTAssertEqual(commands.count, 3, "\(commands)")
        XCTAssertEqual(commands[0], "DEST GENERATE SIGNATURE_TYPE=7")
        XCTAssertTrue(commands[1].hasPrefix("SESSION CREATE STYLE=STREAM ID=skywave-"), commands[1])
        XCTAssertTrue(commands[1].hasSuffix(" DESTINATION=\(Fixtures.privateKey)"), "the session must be created with the stored key")
        let sessionID = commands[1].components(separatedBy: " ")[3]
        XCTAssertEqual(commands[2], "STREAM ACCEPT \(sessionID) SILENT=false")
        await listener.disconnect()
    }

    func testAStoredKeyIsReusedSoTheAddressNeverChanges() async throws {
        let box = KeyBox(Fixtures.privateKey)
        let listener = try makeListener(box)
        try await listener.connect()
        await wait("listening") { await listener.state == .connected }
        XCTAssertEqual(box.saves, 0)
        XCTAssertFalse(bridge.commands.contains { $0.hasPrefix("DEST GENERATE") }, "\(bridge.commands)")
        await listener.disconnect()
    }

    func testAKeyStoreThatCannotBeReadIsNotAFirstRun() async throws {
        // The device already has an address. Its store is briefly unreadable.
        let box = KeyBox(Fixtures.privateKey)
        box.failLoad = true
        let listener = try makeListener(box)
        try await listener.connect()
        await wait("failure") { await listener.lastErrorDescription != nil }
        let reported = await listener.lastErrorDescription
        XCTAssertEqual(reported, "The key store could not be read.")
        XCTAssertTrue(bridge.commands.isEmpty, "no new address may be asked for: \(bridge.commands)")
        XCTAssertEqual(box.saves, 0)

        // When it can be read again, it is the same address as before.
        box.failLoad = false
        await wait("listening") { await listener.state == .connected }
        let address = await listener.address
        XCTAssertEqual(address, Fixtures.privateB32)
        XCTAssertFalse(bridge.commands.contains { $0.hasPrefix("DEST GENERATE") })
        await listener.disconnect()
    }

    func testAKeyThatCouldNotBeStoredIsNotUsed() async throws {
        let box = KeyBox()
        box.failSave = true
        let listener = try makeListener(box)
        try await listener.connect()
        await wait("failure") { await listener.lastErrorDescription != nil }
        XCTAssertFalse(bridge.commands.contains { $0.hasPrefix("SESSION CREATE") },
                       "listening on an address that will be gone at the next launch: \(bridge.commands)")
        let address = await listener.address
        XCTAssertNil(address)
        await listener.disconnect()
    }

    func testAnInboundStreamBecomesItsOwnInterfaceAndTheNextAcceptIsAlreadyWaiting() async throws {
        let box = KeyBox(Fixtures.privateKey)
        let recorder = I2PRecorder()
        let listener = try makeListener(box)
        await wire(listener, box, recorder)
        try await listener.connect()
        await wait("listening") { self.bridge.acceptingCount == 1 }

        // The caller's destination line and its first frame in one segment.
        bridge.deliverInbound(from: Fixtures.publicDestination, firstBytes: HDLC.frame(Data("hello".utf8)))
        await wait("peer") { box.added.count == 1 }
        let peer = box.added[0]
        XCTAssertTrue(peer.id.hasPrefix("i2p-inbound-peer-"), peer.id)
        // The listener's settings, including its private network.
        XCTAssertEqual(peer.config.bitrate, I2PInterface.bitrateGuess)
        XCTAssertEqual(peer.config.ifacSize, 16)
        XCTAssertEqual(peer.config.ifacKey, ifacKey)
        await wait("first frame") { recorder.packets == [Data("hello".utf8)] }
        await wait("peer connected") { await peer.state == .connected }

        try await peer.send(Data([0x01, 0x7E]))
        await wait("reply on the stream") { self.bridge.streamBytes == HDLC.frame(Data([0x01, 0x7E])) }

        // Listening again without being asked.
        await wait("second accept") { self.bridge.acceptingCount == 1 }
        XCTAssertEqual(bridge.commands.filter { $0.hasPrefix("STREAM ACCEPT") }.count, 2)
        XCTAssertEqual(bridge.commands.filter { $0.hasPrefix("SESSION CREATE") }.count, 1)

        // The caller hangs up: the peer goes, the listener stays.
        bridge.dropStream()
        await wait("peer removed") { box.removed == [peer.id] }
        let remaining = await listener.peerCount
        XCTAssertEqual(remaining, 0)
        let state = await listener.state
        XCTAssertEqual(state, .connected)
        // A peer whose stream is gone has nothing to dial, however it is asked.
        try await peer.connect()
        try await Task.sleep(nanoseconds: 300_000_000)
        let after = await peer.state
        XCTAssertEqual(after, .disconnected)
        await listener.disconnect()
    }

    func testTurningItOffClosesEveryPeersStream() async throws {
        let box = KeyBox(Fixtures.privateKey)
        let listener = try makeListener(box)
        await wire(listener, box, I2PRecorder())
        try await listener.connect()
        await wait("listening") { self.bridge.acceptingCount == 1 }
        // As SAM 3.2 writes the caller line, with ports after the destination.
        bridge.deliverInbound(from: "\(Fixtures.publicDestination) FROM_PORT=0 TO_PORT=0")
        await wait("peer") { box.added.count == 1 }
        await wait("peer connected") { await box.added[0].state == .connected }

        await listener.disconnect()
        XCTAssertEqual(box.removed, [box.added[0].id])
        // Two sockets close at the bridge: the caller's stream, and the accept
        // that was waiting for the next caller.
        await wait("stream and waiting accept closed at the bridge") { self.bridge.closedStreams == 2 }
        let state = await listener.state
        XCTAssertEqual(state, .disconnected)
    }

    func testCallersBeyondTheLimitAreTurnedAway() async throws {
        let box = KeyBox(Fixtures.privateKey)
        let listener = try makeListener(box)
        await wire(listener, box, I2PRecorder())
        try await listener.connect()
        for count in 1...I2PListener.maxPeers {
            await wait("accept \(count)") { self.bridge.acceptingCount == 1 }
            bridge.deliverInbound(from: Fixtures.publicDestination)
            await wait("peer \(count)") { box.added.count == count }
        }
        await wait("one more accept") { self.bridge.acceptingCount == 1 }
        bridge.deliverInbound(from: Fixtures.publicDestination)
        await wait("the extra caller is closed") { self.bridge.closedStreams == 1 }
        XCTAssertEqual(box.added.count, I2PListener.maxPeers)
        let carried = await listener.peerCount
        XCTAssertEqual(carried, I2PListener.maxPeers)
        // And it goes on listening for when somebody leaves.
        await wait("still accepting") { self.bridge.acceptingCount == 1 }
        await listener.disconnect()
    }

    func testFailuresAreSentencesAndOnlyALostSessionIsRebuilt() async throws {
        let cases: [(String, (MockSAMBridge) -> Void, SAMError, Int)] = [
            ("address in use", { $0.sessionReply = "SESSION STATUS RESULT=DUPLICATED_DEST" }, .duplicated, 2),
            ("bad key", { $0.sessionReply = "SESSION STATUS RESULT=INVALID_KEY" }, .invalidKey, 2),
            ("session gone", { $0.acceptReply = "STREAM STATUS RESULT=INVALID_ID" }, .invalidSession, 2),
            // The router is having trouble, but the session and every stream
            // on it are still there: the tunnels must not be rebuilt.
            ("router trouble", { $0.acceptReply = #"STREAM STATUS RESULT=I2P_ERROR MESSAGE="busy""# }, .routerError(message: "busy"), 1),
        ]
        for (name, arrange, expected, sessions) in cases {
            let bridge = try MockSAMBridge()
            defer { bridge.stop() }
            arrange(bridge)
            self.bridge = bridge
            let listener = try makeListener(KeyBox(Fixtures.privateKey))
            try await listener.connect()
            await wait("\(name) to fail") { await listener.lastErrorDescription != nil }
            let reported = await listener.lastErrorDescription
            XCTAssertEqual(reported, expected.errorDescription, name)
            // It recovers by itself once the router does.
            bridge.sessionReply = "SESSION STATUS RESULT=OK DESTINATION=x"
            bridge.acceptReply = "STREAM STATUS RESULT=OK"
            await wait("\(name) to recover") { await listener.state == .connected }
            let cleared = await listener.lastErrorDescription
            XCTAssertNil(cleared, name)
            XCTAssertEqual(bridge.commands.filter { $0.hasPrefix("SESSION CREATE") }.count, sessions, name)
            await listener.disconnect()
        }
    }

    func testSomethingThatIsNotAKeyIsNeverStoredAsOne() async throws {
        bridge.destReply = "DEST REPLY PUB=abc PRIV=notakey"
        let box = KeyBox()
        let listener = try makeListener(box)
        try await listener.connect()
        await wait("failure") { await listener.lastErrorDescription != nil }
        XCTAssertNil(box.key)
        XCTAssertEqual(box.saves, 0)
        await listener.disconnect()
    }
}
