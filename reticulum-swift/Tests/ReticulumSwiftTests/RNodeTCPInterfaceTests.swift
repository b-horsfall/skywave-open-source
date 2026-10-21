// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  RNodeTCPInterfaceTests.swift
//  ReticulumSwiftTests
//
//  Drives RNodeInterface over TCP against a loopback stand-in for the radio,
//  which answers the KISS command set the real firmware answers.
//

import XCTest
import Network
@testable import ReticulumSwift

// MARK: - FakeRNode

/// A stand-in RNode that speaks KISS over a loopback TCP socket.
///
/// Enough of the firmware's command surface to take `RNodeInterface` through a
/// complete bring-up: the detect handshake, the radio configuration echoes, and
/// data frames in both directions. Every echo can be overridden, which is how a
/// radio that reports back something other than what it was told gets tested.
///
/// `@unchecked Sendable` with an `NSLock` for the same reason
/// `TCPServerInterface` is: `NWListener` and `NWConnection` callbacks arrive on
/// a dispatch queue, not an actor.
final class FakeRNode: @unchecked Sendable {

    // MARK: Configurable responses

    /// Firmware version to report. Defaults to the oldest version accepted.
    var firmwareVersion: (major: UInt8, minor: UInt8) = (1, 52)

    /// Report this coding rate instead of the one that was pushed.
    var codingRateOverride: UInt8?

    /// Report this frequency instead of the one that was pushed.
    var frequencyOverride: UInt32?

    /// Answer CMD_CR at all. False models firmware that stays silent on it.
    var echoesCodingRate: Bool = true

    // MARK: Observed state

    private let lock = NSLock()
    private var _receivedPackets: [Data] = []
    private var _commandLog: [UInt8] = []

    /// CMD_DATA payloads the interface transmitted.
    var receivedPackets: [Data] {
        lock.lock(); defer { lock.unlock() }
        return _receivedPackets
    }

    /// Every command byte received, in order.
    var commandLog: [UInt8] {
        lock.lock(); defer { lock.unlock() }
        return _commandLog
    }

    // MARK: Networking

    private var listener: NWListener?
    private var connection: NWConnection?
    private var receiveBuffer = Data()
    private let queue = DispatchQueue(label: "FakeRNode")

    /// Bind an ephemeral loopback port and start accepting.
    ///
    /// - Returns: The port that was bound.
    func start() throws -> UInt16 {
        let params = NWParameters.tcp
        params.requiredLocalEndpoint = NWEndpoint.hostPort(host: .ipv4(.loopback), port: .any)
        let l = try NWListener(using: params)

        let ready = DispatchSemaphore(value: 0)
        l.stateUpdateHandler = { state in
            if case .ready = state { ready.signal() }
        }
        l.newConnectionHandler = { [weak self] conn in
            guard let self else { return }
            self.lock.lock()
            self.connection = conn
            self.lock.unlock()
            conn.stateUpdateHandler = { state in
                if case .ready = state { self.receiveLoop(conn) }
            }
            conn.start(queue: self.queue)
        }
        l.start(queue: queue)
        listener = l

        guard ready.wait(timeout: .now() + 5) == .success, let port = l.port?.rawValue else {
            throw NSError(domain: "FakeRNode", code: 1, userInfo: [NSLocalizedDescriptionKey: "listener never became ready"])
        }
        return port
    }

    func stop() {
        lock.lock()
        let conn = connection
        connection = nil
        lock.unlock()
        conn?.cancel()
        listener?.cancel()
        listener = nil
    }

    /// Push a Reticulum packet up to the interface as the radio would.
    func deliverPacket(_ payload: Data) {
        write(KISS.frame(payload, command: RNodeConstants.CMD_DATA))
    }

    /// Push a packet the way the firmware does: CMD_STAT_RSSI and
    /// CMD_STAT_SNR immediately ahead of the CMD_DATA they describe, in one
    /// write.
    func deliverPacket(_ payload: Data, rssiByte: UInt8, snrByte: UInt8) {
        write(
            KISS.frame(Data([rssiByte]), command: RNodeConstants.CMD_STAT_RSSI)
            + KISS.frame(Data([snrByte]), command: RNodeConstants.CMD_STAT_SNR)
            + KISS.frame(payload, command: RNodeConstants.CMD_DATA)
        )
    }

    // MARK: Receiving

    private func receiveLoop(_ conn: NWConnection) {
        conn.receive(minimumIncompleteLength: 1, maximumLength: 65536) { [weak self] data, _, isComplete, error in
            guard let self else { return }
            if let data, !data.isEmpty { self.ingest(data) }
            if error != nil || isComplete { return }
            self.receiveLoop(conn)
        }
    }

    private func ingest(_ data: Data) {
        lock.lock()
        receiveBuffer.append(data)
        let frames = Self.extractFrames(from: &receiveBuffer)
        lock.unlock()
        for (command, payload) in frames {
            handle(command: command, payload: payload)
        }
    }

    /// Split `[FEND][command][escaped payload][FEND]` frames out of a stream.
    ///
    /// Same shape as `KISSFramedTransport.extractKISSFrames`, reimplemented here
    /// rather than shared: a stand-in that borrowed the code under test could
    /// agree with it about a framing that is wrong.
    private static func extractFrames(from buffer: inout Data) -> [(UInt8, Data)] {
        var frames: [(UInt8, Data)] = []
        while true {
            guard let start = buffer.firstIndex(of: KISS.FEND) else { break }
            let searchStart = buffer.index(after: start)
            guard searchStart < buffer.endIndex,
                  let end = buffer[searchStart...].firstIndex(of: KISS.FEND) else { break }
            let content = Data(buffer[buffer.index(after: start)..<end])
            buffer.removeSubrange(buffer.startIndex...end)
            guard !content.isEmpty else { continue }
            if let payload = try? KISS.unescape(Data(content.dropFirst())) {
                frames.append((content[content.startIndex], payload))
            }
        }
        return frames
    }

    // MARK: Command handling

    private func handle(command: UInt8, payload: Data) {
        lock.lock()
        _commandLog.append(command)
        lock.unlock()

        switch command {
        case RNodeConstants.CMD_DATA:
            lock.lock()
            _receivedPackets.append(payload)
            lock.unlock()

        case RNodeConstants.CMD_DETECT:
            // The real firmware answers the detect request with DETECT_RESP.
            guard payload.first == RNodeConstants.DETECT_REQ else { return }
            respond(RNodeConstants.CMD_DETECT, Data([RNodeConstants.DETECT_RESP]))

        case RNodeConstants.CMD_FW_VERSION:
            respond(RNodeConstants.CMD_FW_VERSION, Data([firmwareVersion.major, firmwareVersion.minor]))

        case RNodeConstants.CMD_PLATFORM:
            respond(RNodeConstants.CMD_PLATFORM, Data([RNodeConstants.PLATFORM_ESP32]))

        case RNodeConstants.CMD_MCU:
            respond(RNodeConstants.CMD_MCU, Data([0x81]))

        case RNodeConstants.CMD_FREQUENCY:
            guard payload.count >= 4 else { return }
            if let forced = frequencyOverride {
                respond(command, Data([
                    UInt8(forced >> 24), UInt8((forced >> 16) & 0xFF),
                    UInt8((forced >> 8) & 0xFF), UInt8(forced & 0xFF)
                ]))
            } else {
                respond(command, payload)
            }

        case RNodeConstants.CMD_BANDWIDTH,
             RNodeConstants.CMD_TXPOWER,
             RNodeConstants.CMD_SF,
             RNodeConstants.CMD_RADIO_STATE,
             RNodeConstants.CMD_ST_ALOCK,
             RNodeConstants.CMD_LT_ALOCK:
            respond(command, payload)

        case RNodeConstants.CMD_CR:
            guard echoesCodingRate else { return }
            respond(command, Data([codingRateOverride ?? payload.first ?? 0]))

        default:
            // CMD_LEAVE, CMD_FB_WRITE, CMD_FB_EXT and friends draw no reply.
            break
        }
    }

    private func respond(_ command: UInt8, _ payload: Data) {
        write(KISS.frame(payload, command: command))
    }

    private func write(_ data: Data) {
        lock.lock()
        let conn = connection
        lock.unlock()
        conn?.send(content: data, completion: .contentProcessed { _ in })
    }
}

// MARK: - Delegate spy

private final class InterfaceSpy: InterfaceDelegate, @unchecked Sendable {
    private let lock = NSLock()
    private var _states: [InterfaceState] = []
    private var _packets: [Data] = []
    private var _errors: [Error] = []
    private var _snrAtPacket: [Double?] = []

    /// Read on each delivery, which is when the transport caches it against
    /// the packet's hash.
    weak var interface: RNodeInterface?

    /// `interface.radioSnr` as it stood when each packet was delivered.
    var snrAtPacket: [Double?] { lock.lock(); defer { lock.unlock() }; return _snrAtPacket }

    var states: [InterfaceState] { lock.lock(); defer { lock.unlock() }; return _states }
    var packets: [Data] { lock.lock(); defer { lock.unlock() }; return _packets }
    var errors: [Error] { lock.lock(); defer { lock.unlock() }; return _errors }

    func interface(id: String, didChangeState state: InterfaceState) {
        lock.lock(); _states.append(state); lock.unlock()
    }
    func interface(id: String, didReceivePacket data: Data) {
        let snr = interface?.radioSnr
        lock.lock(); _packets.append(data); _snrAtPacket.append(snr); lock.unlock()
    }
    func interface(id: String, didFailWithError error: Error) {
        lock.lock(); _errors.append(error); lock.unlock()
    }
}

// MARK: - Tests

final class RNodeTCPInterfaceTests: XCTestCase {

    /// The user's configuration: 915.000 MHz, 125 kHz, SF12, CR4/8.
    private let radio = RadioConfig(
        frequency: 915_000_000,
        bandwidth: 125_000,
        txPower: 17,
        spreadingFactor: 12,
        codingRate: 8
    )

    private func tcpConfig(port: UInt16, id: String = "rnode-tcp") -> InterfaceConfig {
        InterfaceConfig(
            id: id,
            name: "RNode over WiFi",
            type: .rnodeTCP,
            enabled: true,
            mode: .full,
            host: "127.0.0.1",
            port: port
        )
    }

    /// Poll until `condition` holds or the deadline passes.
    ///
    /// Bring-up is a fixed sequence of firmware settling delays totalling about
    /// six seconds, so this waits on the outcome rather than sleeping blind.
    private func wait(
        upTo seconds: TimeInterval,
        for condition: @Sendable () async -> Bool
    ) async -> Bool {
        let deadline = Date().addingTimeInterval(seconds)
        while Date() < deadline {
            if await condition() { return true }
            try? await Task.sleep(nanoseconds: 100_000_000)
        }
        return await condition()
    }

    // MARK: Configuration

    func testDefaultTCPPortMatchesReference() {
        // RNS 1.4.2 TCPConnection.TARGET_PORT (RNodeInterface.py:1428).
        XCTAssertEqual(RNodeConstants.DEFAULT_TCP_PORT, 7633)
    }

    func testTCPConfigIsAccepted() {
        XCTAssertNoThrow(try RNodeInterface(config: tcpConfig(port: RNodeConstants.DEFAULT_TCP_PORT)))
    }

    func testTCPConfigWithoutPortIsRejected() {
        // Port 0 is the value a BLE RNode config carries, so silently accepting
        // it would turn a mis-set bearer into a refused connection much later.
        let config = InterfaceConfig(
            id: "x", name: "x", type: .rnodeTCP, enabled: true,
            mode: .full, host: "127.0.0.1", port: 0
        )
        XCTAssertThrowsError(try RNodeInterface(config: config))
    }

    func testTCPConfigWithoutHostIsRejected() {
        let config = InterfaceConfig(
            id: "x", name: "x", type: .rnodeTCP, enabled: true,
            mode: .full, host: "", port: 7633
        )
        XCTAssertThrowsError(try RNodeInterface(config: config))
    }

    func testUnrelatedInterfaceTypeIsStillRejected() {
        let config = InterfaceConfig(
            id: "x", name: "x", type: .tcp, enabled: true,
            mode: .full, host: "127.0.0.1", port: 4242
        )
        XCTAssertThrowsError(try RNodeInterface(config: config))
    }

    func testInterfaceTypeRawValuesAreStable() {
        // Persisted configurations decode by raw value; adding .rnodeTCP must
        // not have disturbed the case that was already being written out.
        XCTAssertEqual(InterfaceType.rnode.rawValue, "rnode")
        XCTAssertEqual(InterfaceType.rnodeTCP.rawValue, "rnodeTCP")
        XCTAssertEqual(try? JSONDecoder().decode(InterfaceType.self, from: Data(#""rnode""#.utf8)), .rnode)
    }

    // MARK: End-to-end bring-up

    func testBringsUpOverTCPAndCarriesPacketsBothWays() async throws {
        let radioSim = FakeRNode()
        let port = try radioSim.start()
        defer { radioSim.stop() }

        let spy = InterfaceSpy()
        let interface = try RNodeInterface(config: tcpConfig(port: port))
        await interface.setDelegate(spy)
        try await interface.configureRadio(radio)
        try await interface.connect()

        let online = await wait(upTo: 20) { await interface.online }
        let whyNot = await interface.lastErrorDescription ?? "none"
        XCTAssertTrue(online, "interface never came online; last error: \(whyNot)")

        let state = await interface.state
        XCTAssertEqual(state, .connected)
        let detected = await interface.detected
        XCTAssertTrue(detected, "detect handshake did not complete over TCP")

        // The radio was actually configured, not merely reachable.
        let commands = radioSim.commandLog
        for expected in [
            RNodeConstants.CMD_DETECT, RNodeConstants.CMD_FREQUENCY,
            RNodeConstants.CMD_BANDWIDTH, RNodeConstants.CMD_TXPOWER,
            RNodeConstants.CMD_SF, RNodeConstants.CMD_CR,
            RNodeConstants.CMD_RADIO_STATE
        ] {
            XCTAssertTrue(
                commands.contains(expected),
                "radio never received command 0x\(String(format: "%02X", expected))"
            )
        }

        // Outbound: a packet handed to the interface reaches the radio as
        // CMD_DATA, KISS-framed.
        let outbound = Data([0x51, 0x00, 0xAB, 0xCD, 0xEF])
        try await interface.send(outbound)
        let gotOutbound = await wait(upTo: 5) { radioSim.receivedPackets.contains(outbound) }
        XCTAssertTrue(gotOutbound, "radio never received the transmitted packet")

        // Inbound: a CMD_DATA frame from the radio reaches the delegate.
        let inbound = Data([0x00, 0x11, 0x22, 0x33, 0x44, 0x55])
        radioSim.deliverPacket(inbound)
        let gotInbound = await wait(upTo: 5) { spy.packets.contains(inbound) }
        XCTAssertTrue(gotInbound, "delegate never saw the received packet")

        let bytesSent = await interface.bytesSent
        XCTAssertEqual(bytesSent, UInt64(outbound.count))
        let bytesReceived = await interface.bytesReceived
        XCTAssertEqual(bytesReceived, UInt64(inbound.count))

        await interface.disconnect()
    }

    /// Fix #45, end to end.
    ///
    /// The radio is configured for CR4/8 and reports CR4/5. Everything else
    /// matches. Before the coding-rate check existed this brought the interface
    /// online and reported it connected, which on real hardware means a link
    /// that cannot decode its peer and says nothing about why.
    func testCodingRateMismatchKeepsTheInterfaceOffline() async throws {
        let radioSim = FakeRNode()
        radioSim.codingRateOverride = 5
        let port = try radioSim.start()
        defer { radioSim.stop() }

        let spy = InterfaceSpy()
        let interface = try RNodeInterface(config: tcpConfig(port: port, id: "rnode-cr"))
        await interface.setDelegate(spy)
        try await interface.configureRadio(radio)
        try await interface.connect()

        let reported = await wait(upTo: 20) { await interface.lastErrorDescription != nil }
        XCTAssertTrue(reported, "validation never reported a failure")

        let online = await interface.online
        XCTAssertFalse(online, "interface came online against a radio on the wrong coding rate")

        let detail = await interface.lastErrorDescription ?? ""
        XCTAssertTrue(detail.contains("Coding rate mismatch"), "unhelpful failure: \(detail)")
        XCTAssertTrue(detail.contains("4/8"), "failure does not name the configured rate: \(detail)")
        XCTAssertTrue(detail.contains("4/5"), "failure does not name the reported rate: \(detail)")

        // And the delegate was told, rather than the failure living only in a log.
        XCTAssertFalse(spy.errors.isEmpty, "delegate was not notified of the mismatch")

        await interface.disconnect()
    }

    /// A radio that never answers CMD_CR is refused rather than assumed correct.
    func testSilentCodingRateKeepsTheInterfaceOffline() async throws {
        let radioSim = FakeRNode()
        radioSim.echoesCodingRate = false
        let port = try radioSim.start()
        defer { radioSim.stop() }

        let interface = try RNodeInterface(config: tcpConfig(port: port, id: "rnode-nocr"))
        try await interface.configureRadio(radio)
        try await interface.connect()

        let reported = await wait(upTo: 20) { await interface.lastErrorDescription != nil }
        XCTAssertTrue(reported, "validation never reported a failure")

        let online = await interface.online
        XCTAssertFalse(online)

        let detail = await interface.lastErrorDescription ?? ""
        XCTAssertTrue(detail.contains("coding rate"), "unhelpful failure: \(detail)")

        await interface.disconnect()
    }

    // MARK: Frame order

    /// Each packet is delivered with its own SNR, not a neighbour's.
    ///
    /// The firmware sends the signal frames ahead of the data they describe,
    /// and the delegate reads `radioSnr` as the packet arrives. One task per
    /// transport callback let the data frame overtake its signal frames.
    func testEachPacketArrivesWithItsOwnSignal() async throws {
        let radioSim = FakeRNode()
        let port = try radioSim.start()
        defer { radioSim.stop() }

        let spy = InterfaceSpy()
        let interface = try RNodeInterface(config: tcpConfig(port: port))
        spy.interface = interface
        await interface.setDelegate(spy)
        try await interface.configureRadio(radio)
        try await interface.connect()
        let online = await wait(upTo: 20) { await interface.online }
        XCTAssertTrue(online, "interface never came online")

        let count = 250
        for i in 0..<count {
            radioSim.deliverPacket(Data([0x00, UInt8(i >> 8), UInt8(i & 0xFF)]), rssiByte: 100, snrByte: UInt8(i & 0x7F))
        }
        let all = await wait(upTo: 10) { spy.packets.count >= count }
        XCTAssertTrue(all, "only \(spy.packets.count) of \(count) packets arrived")

        // SNR byte b reads as b / 4 dB; packet i carries byte i & 0x7F, kept
        // positive so the signed decode does not enter into it.
        let expected = (0..<count).map { Optional(Double($0 & 0x7F) / 4.0) }
        XCTAssertEqual(spy.packets.map { Int($0[1]) << 8 | Int($0[2]) }, Array(0..<count), "packets reordered")
        XCTAssertEqual(spy.snrAtPacket, expected)

        await interface.disconnect()
    }
}
