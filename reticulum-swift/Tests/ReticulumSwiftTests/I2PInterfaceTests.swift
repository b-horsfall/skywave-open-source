//
//  I2PInterfaceTests.swift
//  ReticulumSwiftTests
//
//  The SAM client and I2PInterface against a scripted stand-in for an I2P
//  router's SAM bridge on loopback. Nothing here touches a real router or the
//  I2P network.
//

import XCTest
import Network
@testable import ReticulumSwift

// MARK: - MockSAMBridge

/// Enough of a SAM v3 bridge to script: it answers each command with the line
/// the test chose, and after `STREAM STATUS RESULT=OK` the socket becomes a
/// stream the test reads and writes as the far peer.
final class MockSAMBridge: @unchecked Sendable {
    var helloReply = "HELLO REPLY RESULT=OK VERSION=3.1"
    var sessionReply = "SESSION STATUS RESULT=OK DESTINATION=mockprivatekey"
    var sessionDelay: TimeInterval = 0
    var namingReply = "NAMING REPLY RESULT=OK NAME=x VALUE=FULLDESTINATION"
    var destReply = "DEST REPLY PUB=\(Fixtures.publicDestination) PRIV=\(Fixtures.privateKey)"
    var acceptReply = "STREAM STATUS RESULT=OK"
    /// Consumed one per STREAM CONNECT; "OK" when it runs out.
    var streamResults: [String] = []
    /// Bytes written in the same segment as the STREAM STATUS line.
    var earlyStreamData = Data()

    private let lock = NSLock()
    private let queue = DispatchQueue(label: "mock.sam")
    private var listener: NWListener!
    private var connections: [NWConnection] = []
    private var _commands: [String] = []
    private var _streams: [NWConnection] = []
    private var _accepting: [NWConnection] = []
    private var _streamBytes = Data()
    private var _closedStreams = 0

    var commands: [String] { lock.lock(); defer { lock.unlock() }; return _commands }
    var streamCount: Int { lock.lock(); defer { lock.unlock() }; return _streams.count }
    /// Streams the client's side has closed.
    var closedStreams: Int { lock.lock(); defer { lock.unlock() }; return _closedStreams }
    var acceptingCount: Int { lock.lock(); defer { lock.unlock() }; return _accepting.count }
    /// Everything the client has written to its streams.
    var streamBytes: Data { lock.lock(); defer { lock.unlock() }; return _streamBytes }

    private(set) var port: UInt16 = 0
    var router: I2PRouter { I2PRouter(host: "127.0.0.1", port: port) }

    init() throws {
        let parameters = NWParameters.tcp
        parameters.requiredLocalEndpoint = .hostPort(host: "127.0.0.1", port: .any)
        listener = try NWListener(using: parameters)
        listener.newConnectionHandler = { [weak self] connection in self?.serve(connection) }
        let ready = DispatchSemaphore(value: 0)
        listener.stateUpdateHandler = { state in
            if case .ready = state { ready.signal() }
        }
        listener.start(queue: queue)
        _ = ready.wait(timeout: .now() + 5)
        port = listener.port?.rawValue ?? 0
    }

    func stop() {
        listener.cancel()
        lock.lock(); let all = connections; lock.unlock()
        all.forEach { $0.cancel() }
    }

    /// Write to the newest stream, as the far peer.
    func sendOnStream(_ data: Data) {
        lock.lock(); let stream = _streams.last; lock.unlock()
        stream?.send(content: data, completion: .contentProcessed { _ in })
    }

    /// Close the newest stream, as a tunnel failing would.
    func dropStream() {
        lock.lock(); let stream = _streams.last; lock.unlock()
        stream?.cancel()
    }

    /// Deliver an inbound connection to the oldest pending STREAM ACCEPT: the
    /// peer's destination line, then whatever the peer sent first.
    func deliverInbound(from destination: String, firstBytes: Data = Data()) {
        lock.lock()
        guard !_accepting.isEmpty else { lock.unlock(); return }
        let connection = _accepting.removeFirst()
        _streams.append(connection)
        lock.unlock()
        connection.send(content: Data("\(destination)\n".utf8) + firstBytes, completion: .contentProcessed { _ in })
    }

    private func serve(_ connection: NWConnection) {
        lock.lock(); connections.append(connection); lock.unlock()
        connection.start(queue: queue)
        receive(on: connection, buffer: Data(), isStream: false)
    }

    private func receive(on connection: NWConnection, buffer: Data, isStream: Bool) {
        connection.receive(minimumIncompleteLength: 1, maximumLength: 65536) { [weak self] data, _, isComplete, error in
            guard let self else { return }
            guard let data, !data.isEmpty else {
                if isStream, isComplete || error != nil {
                    self.lock.lock(); self._closedStreams += 1; self.lock.unlock()
                }
                return
            }
            if isStream {
                self.lock.lock(); self._streamBytes.append(data); self.lock.unlock()
                self.receive(on: connection, buffer: Data(), isStream: true)
                return
            }
            var buffer = buffer + data
            var becameStream = false
            while let newline = buffer.firstIndex(of: 0x0A) {
                let line = String(decoding: buffer[buffer.startIndex..<newline], as: UTF8.self)
                buffer = Data(buffer[buffer.index(after: newline)...])
                becameStream = self.answer(line, on: connection)
                if becameStream { break }
            }
            if becameStream, !buffer.isEmpty {
                self.lock.lock(); self._streamBytes.append(buffer); self.lock.unlock()
            }
            self.receive(on: connection, buffer: becameStream ? Data() : buffer, isStream: becameStream)
        }
    }

    /// Returns true when the socket has become a stream.
    private func answer(_ line: String, on connection: NWConnection) -> Bool {
        lock.lock(); _commands.append(line); lock.unlock()
        func reply(_ text: String, extra: Data = Data(), after delay: TimeInterval = 0, close: Bool = false) {
            queue.asyncAfter(deadline: .now() + delay) {
                connection.send(content: Data((text + "\n").utf8) + extra, completion: .contentProcessed { _ in
                    if close { connection.cancel() }
                })
            }
        }
        if line.hasPrefix("HELLO") {
            reply(helloReply)
        } else if line.hasPrefix("SESSION CREATE") {
            reply(sessionReply, after: sessionDelay)
        } else if line.hasPrefix("NAMING LOOKUP") {
            reply(namingReply)
        } else if line.hasPrefix("DEST GENERATE") {
            reply(destReply, close: true)
        } else if line.hasPrefix("STREAM CONNECT") {
            lock.lock()
            let result = streamResults.isEmpty ? "OK" : streamResults.removeFirst()
            if result == "OK" { _streams.append(connection) }
            lock.unlock()
            // "If the connection was not possible … the SAM bridge closes the socket."
            reply("STREAM STATUS RESULT=\(result)", extra: result == "OK" ? earlyStreamData : Data(), close: result != "OK")
            return result == "OK"
        } else if line.hasPrefix("STREAM ACCEPT") {
            let ok = acceptReply.contains("RESULT=OK")
            if ok { lock.lock(); _accepting.append(connection); lock.unlock() }
            reply(acceptReply, close: !ok)
            return ok
        }
        return false
    }
}

enum Fixtures {
    /// Made with Python's bundled i2plib (`Destination(...).base32`), so the
    /// expected addresses below are the reference's answer, not this port's.
    static let publicDestination = "~-mq6qKi1QSBdN8LgFme8Bl-wCTEsFG8mGDP9Y73-fNgI-VM2hY3Gm~BJX6zDBWF3NpKHqic4qe1QML-IcEn~fzJuh-psFDjMcPaDxACD~muKUQf3g5VijS6WTMOVz-2RbFwPBkwuU17jRgK2PFwd0OYYtjyOCfsuJoH0O8v9GPNFVBGFVln2r3F0V8QAUCY77~EHMwtfIdaD-1iklPwMuCq5TKq1sDLXg2oXGA8QpkKQ-Sf~W-nv6Ml76P3pgAIvgCRdjBNwwV7xLPd~cz2ggurjP-pj12JRCaSCpawslq96ElMpEQX5O8u1nODqOvT2fPq1dOaXGDvTPJ4j11bZW9-qQ5qeoBw5n~YGAHuReyoq8brvqwuPhHCmaGhnYz986G4Uqd3RCX6qeT6HNjzEvVXvLGizSLSVrJBqAKsuiqHQo~FIoA9MQZee8488D~kdQlmMeXge716D95gxM8lx7XfZDWNi2P1BpuM~0hbGblVXMM8iydxuTN7eszEjjHxAAAA"
    static let publicB32 = "ew6azu33jhb5ocmetkidd5u7osfyjlrhiy27njyvcovuptsawbfa.b32.i2p"
    /// A private key blob whose destination carries a 4-byte key certificate.
    static let privateKey = "Hle5M7CnggPiHUHMSxbXMbJVsEBY1IpKwnMfAIkxISkP-qwJn5siIF-WkooxGrB3tbmk~ezBFmBmPd8EsZST1bd721WJXLgp9VRLo1whGT3E-SOzQJo6Pi5HsnHLnfy78Q8BtSze7xXcLkbPflOybb2bGEwi1FMrIHq9LTMBq7AVA1SVWjRLMKT~LeFtAh5bShYJGNRPDkznDU4zCJNpGyuufN-MgtPziYOVFDzP~ojMl-cYpAoakATiiUTTzIoV~x3ZOF2US2sk3JHAr6CZBog5hVCaQP3lgYMpjbJOddc2JANQLFhNCiGDZUhnN2VCgdR7aixC8Gc1EZct8Vo0ipK-zb3qLDl4OjZOvRYPUEhVxZwUvdnAE~Bk-PscKGYPTrgFq0~fP7VjvHYtyNB1z9bYmBzj62WtuJY2QzIscBwCY4KZibb9lU9yuq8vxkvC4vAdaS1N5ymG6oCPbpmBP~6v0T5YqeGVQoTLypidaJZ4lPvSZirYRPljOH6I7x~BBQAEAAcAAOxJ8X8sIFZE06DSQutaguwiLtAfvY~WtV0PL272UeSEEsL8V~0~k2vVMHLb06Ns0BWBslz~teqNO6RHJrE8hh8gbIupNWLXjc2LR8609t-TOuWaGpnRMI~~eg6c1d-wCNxHzeVp6GdaUWBvCgx8Ik9Zb4hfMaFGDB5eI3NLjmrZ50kBSdVrDai8CVVCGeMJbysZ0faUdrvA36V9CkXvRC1gCDZGIzV6uI-Yim50pct~ogWiaVjAWvcVcyAqwZudMxYRnOwMm9DuUnvBJ8qzWcjWOWP5L9mKzzSOZSqRIz3C03ntMZHHNUGTaJ4Vxef5IDAP2ckOSWj0O5dGbOICqJsInHPOQJtZjyXY~8NDyS~tWqmeFlCzuZ8VkAuWQWceCA=="
    static let privateB32 = "brvl4t62zknccxdait5fdo5tnql2fh2vcrwwrasdqyejnqidluda.b32.i2p"
}

/// Records what an interface tells its delegate.
final class I2PRecorder: InterfaceDelegate, @unchecked Sendable {
    private let lock = NSLock()
    private var _states: [InterfaceState] = []
    private var _packets: [Data] = []
    var states: [InterfaceState] { lock.lock(); defer { lock.unlock() }; return _states }
    var packets: [Data] { lock.lock(); defer { lock.unlock() }; return _packets }
    func interface(id: String, didChangeState state: InterfaceState) { lock.lock(); _states.append(state); lock.unlock() }
    func interface(id: String, didReceivePacket data: Data) { lock.lock(); _packets.append(data); lock.unlock() }
    func interface(id: String, didFailWithError error: Error) {}
}

// MARK: - Parsing, addresses, errors

final class SAMParsingTests: XCTestCase {

    func testHelloReply() throws {
        let reply = try XCTUnwrap(SAMReply("HELLO REPLY RESULT=OK VERSION=3.1\n"))
        XCTAssertEqual(reply.command, "HELLO")
        XCTAssertEqual(reply.action, "REPLY")
        XCTAssertTrue(reply.isOK)
        XCTAssertEqual(reply.options["VERSION"], "3.1")
    }

    func testQuotedMessageKeepsItsSpaces() throws {
        let reply = try XCTUnwrap(SAMReply(#"SESSION STATUS RESULT=I2P_ERROR MESSAGE="tunnel \"build\" failed""#))
        XCTAssertFalse(reply.isOK)
        XCTAssertEqual(reply.result, "I2P_ERROR")
        XCTAssertEqual(reply.options["MESSAGE"], #"tunnel "build" failed"#)
    }

    func testValuesKeepTheirOwnEqualsSigns() throws {
        // Base64 padding: only the first "=" separates key from value.
        let reply = try XCTUnwrap(SAMReply("DEST REPLY PUB=abc== PRIV=def="))
        XCTAssertEqual(reply.options["PUB"], "abc==")
        XCTAssertEqual(reply.options["PRIV"], "def=")
        XCTAssertNil(reply.result)
        XCTAssertFalse(reply.isOK)
    }

    func testNotAReply() {
        XCTAssertNil(SAMReply(""))
        XCTAssertNil(SAMReply("HTTP/1.1"))
    }

    func testB32Addresses() {
        let hash = String(repeating: "a", count: 50) + "27"
        XCTAssertEqual(I2PAddress.normalized("  \(hash.uppercased()).B32.I2P\n"), "\(hash).b32.i2p")
        XCTAssertNotNil(I2PAddress.normalized(String(repeating: "b", count: 56) + ".b32.i2p"))
        // One short, a digit base32 has no symbol for, no hash at all, and the
        // things people paste instead.
        XCTAssertNil(I2PAddress.normalized(String(repeating: "a", count: 51) + ".b32.i2p"))
        XCTAssertNil(I2PAddress.normalized(String(repeating: "a", count: 51) + "1.b32.i2p"))
        XCTAssertNil(I2PAddress.normalized(".b32.i2p"))
        XCTAssertNil(I2PAddress.normalized("example.i2p"))
        XCTAssertNil(I2PAddress.normalized("relay.example.com"))
        XCTAssertNil(I2PAddress.normalized(""))
    }

    func testBase64Destinations() {
        XCTAssertEqual(I2PAddress.normalized(Fixtures.publicDestination), Fixtures.publicDestination)
        XCTAssertNil(I2PAddress.normalized(String(Fixtures.publicDestination.dropLast(4))), "515 characters and under is too short to be a destination")
        XCTAssertNil(I2PAddress.normalized(String(repeating: "+", count: 516)), "I2P's alphabet uses - and ~, not + and /")
    }

    func testB32MatchesPythonForADestinationAndAPrivateKey() {
        XCTAssertEqual(I2PAddress.b32(fromBase64: Fixtures.publicDestination), Fixtures.publicB32)
        XCTAssertEqual(I2PAddress.b32(fromBase64: Fixtures.privateKey), Fixtures.privateB32)
        XCTAssertNil(I2PAddress.b32(fromBase64: "AAAA"))
    }

    func testEveryResultCodeMapsToItsOwnSentence() {
        let expected: [(String, SAMError)] = [
            ("CANT_REACH_PEER", .cantReachPeer),
            ("PEER_NOT_FOUND", .peerNotFound),
            ("KEY_NOT_FOUND", .peerNotFound),
            ("INVALID_KEY", .invalidKey),
            ("TIMEOUT", .timeout),
            ("DUPLICATED_ID", .duplicated),
            ("DUPLICATED_DEST", .duplicated),
            ("INVALID_ID", .invalidSession),
            ("NOVERSION", .versionUnsupported),
            ("I2P_ERROR", .routerError(message: nil)),
            ("SOMETHING_NEW", .unknown(result: "SOMETHING_NEW")),
        ]
        for (code, error) in expected {
            XCTAssertEqual(SAMError(result: code), error, code)
            let sentence = error.errorDescription ?? ""
            XCTAssertTrue(sentence.hasSuffix("."), "\(code): \(sentence)")
            // A sentence, not the wire code handed back.
            if code != "SOMETHING_NEW" { XCTAssertFalse(sentence.contains(code), sentence) }
        }
        XCTAssertEqual(SAMError(result: "I2P_ERROR", message: "no tunnels").errorDescription,
                       "The I2P router reported a problem: no tunnels")
        XCTAssertEqual(SAMError(result: "CANT_REACH_PEER").errorDescription,
                       "The I2P router found that node but couldn't reach it. It may be offline.")
    }
}

// MARK: - Against the mock bridge

final class I2PInterfaceTests: XCTestCase {

    private var bridge: MockSAMBridge!
    private let peer = String(repeating: "q", count: 52) + ".b32.i2p"

    override func setUpWithError() throws { bridge = try MockSAMBridge() }
    override func tearDown() { bridge.stop() }

    private func makeInterface(_ adjust: (inout I2PInterface.Timing) -> Void = { _ in }) throws -> (I2PInterface, I2PRecorder) {
        var timing = I2PInterface.Timing()
        timing.reconnectWait = 0.3
        timing.sam.router = 2
        adjust(&timing)
        let interface = try I2PInterface(
            config: InterfaceConfig(id: "i2p-test", name: "I2P", type: .i2p, enabled: true, mode: .full, host: peer, port: 0),
            router: bridge.router, timing: timing)
        return (interface, I2PRecorder())
    }

    private func wait(_ what: String, timeout: TimeInterval = 5, until condition: () async -> Bool) async {
        let deadline = Date().addingTimeInterval(timeout)
        while Date() < deadline {
            if await condition() { return }
            try? await Task.sleep(nanoseconds: 20_000_000)
        }
        XCTFail("timed out waiting for \(what)")
    }

    func testConnectsWithThePythonCommandSequenceAndCarriesFramesBothWays() async throws {
        // A frame riding in the same segment as the status line must survive.
        bridge.earlyStreamData = HDLC.frame(Data("early".utf8))
        let (interface, recorder) = try makeInterface()
        await interface.setDelegate(recorder)
        try await interface.connect()
        await wait("connected") { await interface.state == .connected }

        let commands = bridge.commands
        XCTAssertEqual(commands.count, 5, "\(commands)")
        XCTAssertEqual(commands[0], "HELLO VERSION MIN=3.1 MAX=3.1")
        XCTAssertTrue(commands[1].hasPrefix("SESSION CREATE STYLE=STREAM ID=skywave-"), commands[1])
        XCTAssertTrue(commands[1].hasSuffix(" DESTINATION=TRANSIENT SIGNATURE_TYPE=7"), commands[1])
        XCTAssertEqual(commands[2], "NAMING LOOKUP NAME=\(peer)")
        XCTAssertEqual(commands[3], "HELLO VERSION MIN=3.1 MAX=3.1")
        let sessionID = commands[1].components(separatedBy: " ")[3]
        XCTAssertEqual(commands[4], "STREAM CONNECT \(sessionID) DESTINATION=FULLDESTINATION SILENT=false")

        // In: a frame with bytes that need escaping.
        let inbound = Data([0x01, 0x7E, 0x7D, 0x02])
        bridge.sendOnStream(HDLC.frame(inbound))
        await wait("both frames") { recorder.packets.count == 2 }
        XCTAssertEqual(Set(recorder.packets), [Data("early".utf8), inbound])

        // Out: HDLC-framed on the wire, exactly as a TCP peer would see it.
        let outbound = Data([0x7E, 0xAA, 0x7D])
        try await interface.send(outbound)
        await wait("outbound bytes") { self.bridge.streamBytes == HDLC.frame(outbound) }
        XCTAssertEqual(recorder.states, [.connecting, .connected])
        await interface.disconnect()
    }

    func testEachFailureIsReportedAsItsSentenceAndRetried() async throws {
        let cases: [(String, (MockSAMBridge) -> Void, SAMError)] = [
            ("cant reach", { $0.streamResults = ["CANT_REACH_PEER"] }, .cantReachPeer),
            ("stream timeout", { $0.streamResults = ["TIMEOUT"] }, .timeout),
            ("invalid key", { $0.streamResults = ["INVALID_KEY"] }, .invalidKey),
            ("invalid id", { $0.streamResults = ["INVALID_ID"] }, .invalidSession),
            ("router error", { $0.streamResults = [#"I2P_ERROR MESSAGE="no tunnels""#] }, .routerError(message: "no tunnels")),
            ("not found", { $0.namingReply = "NAMING REPLY RESULT=KEY_NOT_FOUND NAME=x" }, .peerNotFound),
            // What i2pd really says for an address it cannot find.
            ("not found, i2pd", { $0.namingReply = "NAMING REPLY RESULT=INVALID_KEY NAME=x" }, .peerNotFound),
            ("duplicate", { $0.sessionReply = "SESSION STATUS RESULT=DUPLICATED_ID" }, .duplicated),
            ("old router", { $0.helloReply = "HELLO REPLY RESULT=NOVERSION" }, .versionUnsupported),
            ("not a bridge", { $0.helloReply = "HTTP/1.1 400 Bad Request" }, .notSAM(host: "127.0.0.1", port: 0)),
        ]
        for (name, arrange, expected) in cases {
            let bridge = try MockSAMBridge()
            defer { bridge.stop() }
            arrange(bridge)
            self.bridge = bridge
            let (interface, _) = try makeInterface()
            try await interface.connect()
            await wait("\(name) to fail") { await interface.lastErrorDescription != nil }
            var want = expected
            if case .notSAM = expected { want = .notSAM(host: "127.0.0.1", port: bridge.port) }
            let reported = await interface.lastErrorDescription
            XCTAssertEqual(reported, want.errorDescription, name)
            let state = await interface.state
            XCTAssertEqual(state, .reconnecting(attempt: 1), name)
            await interface.disconnect()
        }
    }

    func testARouterThatIsNotThereSaysSo() async throws {
        let port = bridge.port
        bridge.stop()   // nothing listening now, which is also what SAM switched off looks like
        try await Task.sleep(nanoseconds: 200_000_000)
        let (interface, _) = try makeInterface()
        try await interface.connect()
        await wait("unreachable") { await interface.lastErrorDescription != nil }
        let reported = await interface.lastErrorDescription
        XCTAssertEqual(reported, SAMError.routerUnreachable(host: "127.0.0.1", port: port).errorDescription)
        await interface.disconnect()
    }

    func testASlowTunnelStaysConnectingRatherThanFailing() async throws {
        bridge.sessionDelay = 1.5
        let (interface, recorder) = try makeInterface()
        await interface.setDelegate(recorder)
        try await interface.connect()
        try await Task.sleep(nanoseconds: 1_000_000_000)
        let midway = await interface.state
        XCTAssertEqual(midway, .connecting)
        let complaint = await interface.lastErrorDescription
        XCTAssertNil(complaint)
        await wait("connected") { await interface.state == .connected }
        XCTAssertEqual(recorder.states, [.connecting, .connected])
        await interface.disconnect()
    }

    func testARouterThatNeverAnswersTimesOut() async throws {
        bridge.sessionDelay = 30
        let (interface, _) = try makeInterface { $0.sam.session = 0.5 }
        try await interface.connect()
        await wait("timeout") { await interface.lastErrorDescription != nil }
        let reported = await interface.lastErrorDescription
        XCTAssertEqual(reported, SAMError.noAnswer.errorDescription)
        await interface.disconnect()
    }

    func testAMidStreamDropReconnectsOnTheSameSession() async throws {
        let (interface, recorder) = try makeInterface()
        await interface.setDelegate(recorder)
        try await interface.connect()
        await wait("connected") { await interface.state == .connected }

        bridge.dropStream()
        await wait("reconnecting") { recorder.states.contains(.reconnecting(attempt: 1)) }
        do {
            try await interface.send(Data([1]))
            XCTFail("a send on a dropped stream must throw")
        } catch {}
        await wait("connected again") { self.bridge.streamCount == 2 }
        await wait("state connected") { await interface.state == .connected }
        XCTAssertEqual(recorder.states, [.connecting, .connected, .reconnecting(attempt: 1), .connected])

        // One session, two streams: the tunnels were not rebuilt.
        let commands = bridge.commands
        XCTAssertEqual(commands.filter { $0.hasPrefix("SESSION CREATE") }.count, 1, "\(commands)")
        XCTAssertEqual(commands.filter { $0.hasPrefix("STREAM CONNECT") }.count, 2, "\(commands)")

        // And the new stream carries traffic.
        bridge.sendOnStream(HDLC.frame(Data("after".utf8)))
        await wait("frame after reconnect") { recorder.packets == [Data("after".utf8)] }
        await interface.disconnect()
    }

    func testAnIdleStreamSendsEmptyFramesAndAQuietOneIsDropped() async throws {
        let (interface, recorder) = try makeInterface {
            $0.keepaliveAfter = 0.2
            $0.readTimeout = 1.0
        }
        await interface.setDelegate(recorder)
        try await interface.connect()
        await wait("connected") { await interface.state == .connected }
        // Python's keepalive: two flag bytes and nothing between them.
        await wait("keepalive") { self.bridge.streamBytes.starts(with: [0x7E, 0x7E]) }
        // The mock peer never sends anything, so the read timeout ends it.
        await wait("read timeout") { recorder.states.contains(.reconnecting(attempt: 1)) }
        // And the stream is closed at the router, not just forgotten here.
        await wait("stream closed at the bridge") { self.bridge.closedStreams == 1 }
        await interface.disconnect()
    }

    func testAPeerThatOnlySendsKeepalivesIsNotDropped() async throws {
        let (interface, recorder) = try makeInterface {
            $0.keepaliveAfter = 0.2
            $0.readTimeout = 0.6
        }
        await interface.setDelegate(recorder)
        try await interface.connect()
        await wait("connected") { await interface.state == .connected }
        // Three read timeouts' worth of nothing but empty frames, which is
        // what an idle Python peer sends.
        for _ in 0..<9 {
            bridge.sendOnStream(Data([0x7E, 0x7E]))
            try await Task.sleep(nanoseconds: 200_000_000)
        }
        XCTAssertEqual(recorder.states, [.connecting, .connected])
        XCTAssertTrue(recorder.packets.isEmpty, "a keepalive is not a packet")
        // Silence after that is still caught.
        await wait("read timeout") { recorder.states.contains(.reconnecting(attempt: 1)) }
        await interface.disconnect()
    }

    func testAPeerThatCannotBeReachedDoesNotCostTheSession() async throws {
        bridge.streamResults = ["CANT_REACH_PEER", #"I2P_ERROR MESSAGE="refused""#, "TIMEOUT"]
        let (interface, _) = try makeInterface { $0.reconnectWait = 0.1 }
        try await interface.connect()
        await wait("connected on the fourth try") { await interface.state == .connected }
        let commands = bridge.commands
        XCTAssertEqual(commands.filter { $0.hasPrefix("STREAM CONNECT") }.count, 4, "\(commands)")
        XCTAssertEqual(commands.filter { $0.hasPrefix("SESSION CREATE") }.count, 1, "the tunnels must not be rebuilt for a peer that is down")
        await interface.disconnect()
    }

    func testARouterThatForgotTheSessionGetsANewOne() async throws {
        bridge.streamResults = ["INVALID_ID"]
        let (interface, _) = try makeInterface { $0.reconnectWait = 0.1 }
        try await interface.connect()
        await wait("connected on the second try") { await interface.state == .connected }
        let creates = bridge.commands.filter { $0.hasPrefix("SESSION CREATE") }
        XCTAssertEqual(creates.count, 2)
        XCTAssertNotEqual(creates.first, creates.last, "a new session has a new ID")
        await interface.disconnect()
    }

    func testRouterVersionForTheTestButton() async throws {
        bridge.helloReply = "HELLO REPLY RESULT=OK VERSION=3.3"
        let version = try await SAM.routerVersion(bridge.router, timeout: 2)
        XCTAssertEqual(version, "3.3")
        XCTAssertEqual(bridge.commands, ["HELLO VERSION MIN=3.1 MAX=3.3"])
    }

    func testConfigMustBeAnI2PAddress() {
        XCTAssertThrowsError(try I2PInterface(
            config: InterfaceConfig(id: "x", name: "x", type: .i2p, enabled: true, mode: .full, host: "example.com", port: 0),
            router: bridge.router))
        XCTAssertThrowsError(try I2PInterface(
            config: InterfaceConfig(id: "x", name: "x", type: .tcp, enabled: true, mode: .full, host: peer, port: 0),
            router: bridge.router))
    }
}
