// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Horsfall Labs LLC

//
//  RNodeReconnectTests.swift
//  ReticulumSwiftTests
//
//  What RNodeInterface does when a radio accepts the link and then fails.
//

import XCTest
@testable import ReticulumSwift

// MARK: - ScriptedRadio

/// A radio that fails when told to.
///
/// It behaves as the Bluetooth and serial transports do in the way that matters
/// here: `connect()` on a link that is already up does nothing, so a retry that
/// forgets to drop the link never reaches the radio again.
final class ScriptedRadio: Transport, @unchecked Sendable {

    struct WriteFailed: Error {}

    private let queue = DispatchQueue(label: "ScriptedRadio")
    private let lock = NSLock()
    private var buffer = Data()

    private var _state: TransportState = .disconnected
    private var _links = 0
    private var _packets: [Data] = []
    private var _failingHandshakes = 0
    private var _failingPackets = 0
    private var _wrongCodingRates = 0
    private var _firmware: (UInt8, UInt8) = (1, 52)

    var onStateChange: ((TransportState) -> Void)?
    var onDataReceived: ((Data) -> Void)?

    var state: TransportState { lock.withLock { _state } }
    /// How many times the link has come up.
    var links: Int { lock.withLock { _links } }
    /// CMD_DATA payloads that reached the radio.
    var packets: [Data] { lock.withLock { _packets } }

    /// Fail this many handshake writes. An interface makes three per link.
    func failHandshakes(_ count: Int) { lock.withLock { _failingHandshakes = count } }
    func failPackets(_ count: Int) { lock.withLock { _failingPackets = count } }
    /// Report the wrong coding rate this many times.
    func misreportCodingRate(_ count: Int) { lock.withLock { _wrongCodingRates = count } }
    func useFirmware(_ major: UInt8, _ minor: UInt8) { lock.withLock { _firmware = (major, minor) } }

    func connect() {
        guard state != .connected else { return }
        lock.withLock { _links += 1 }
        change(to: .connected)
    }

    func disconnect() { change(to: .disconnected) }

    func say(_ command: UInt8, _ payload: [UInt8]) {
        let frame = KISS.frame(Data(payload), command: command)
        queue.async { self.onDataReceived?(frame) }
    }

    private func change(to new: TransportState) {
        lock.withLock { _state = new; buffer = Data() }
        queue.async { self.onStateChange?(new) }
    }

    func send(_ data: Data, completion: ((Error?) -> Void)?) {
        guard state == .connected else { completion?(WriteFailed()); return }

        lock.lock()
        buffer.append(data)
        var frames: [(UInt8, Data)] = []
        while let start = buffer.firstIndex(of: KISS.FEND),
              let end = buffer[(start + 1)...].firstIndex(of: KISS.FEND) {
            let content = Data(buffer[(start + 1)..<end])
            buffer = Data(buffer[(end + 1)...])
            if let command = content.first, let payload = try? KISS.unescape(Data(content.dropFirst())) {
                frames.append((command, payload))
            }
        }
        var failed = false
        if frames.contains(where: { $0.0 == RNodeConstants.CMD_DETECT }), _failingHandshakes > 0 {
            _failingHandshakes -= 1
            failed = true
        }
        if frames.contains(where: { $0.0 == RNodeConstants.CMD_DATA }), _failingPackets > 0 {
            _failingPackets -= 1
            failed = true
        }
        lock.unlock()

        guard !failed else { completion?(WriteFailed()); return }
        for (command, payload) in frames { answer(command, payload) }
        completion?(nil)
    }

    private func answer(_ command: UInt8, _ payload: Data) {
        switch command {
        case RNodeConstants.CMD_DATA:
            lock.withLock { _packets.append(payload) }
        case RNodeConstants.CMD_DETECT:
            say(command, [RNodeConstants.DETECT_RESP])
        case RNodeConstants.CMD_FW_VERSION:
            let version = lock.withLock { _firmware }
            say(command, [version.0, version.1])
        case RNodeConstants.CMD_PLATFORM:
            say(command, [RNodeConstants.PLATFORM_ESP32])
        case RNodeConstants.CMD_MCU:
            say(command, [0x81])
        case RNodeConstants.CMD_CR:
            let wrong = lock.withLock { () -> Bool in
                guard _wrongCodingRates > 0 else { return false }
                _wrongCodingRates -= 1
                return true
            }
            say(command, wrong ? [5] : [UInt8](payload))
        case RNodeConstants.CMD_FREQUENCY, RNodeConstants.CMD_BANDWIDTH, RNodeConstants.CMD_TXPOWER,
             RNodeConstants.CMD_SF, RNodeConstants.CMD_RADIO_STATE:
            say(command, [UInt8](payload))
        default:
            break
        }
    }
}

// MARK: - Tests

final class RNodeReconnectTests: XCTestCase {

    private func attach(_ radio: ScriptedRadio, configured: Bool = true) async throws -> RNodeInterface {
        let interface = try RNodeInterface(config: InterfaceConfig(
            id: "rnode", name: "RNode", type: .rnodeTCP, enabled: true,
            mode: .full, host: "scripted", port: 1
        ))
        await interface.useTransport { radio }
        if configured {
            try await interface.configureRadio(RadioConfig(
                frequency: 915_000_000, bandwidth: 125_000, txPower: 17,
                spreadingFactor: 8, codingRate: 8
            ))
        }
        try await interface.connect()
        return interface
    }

    private func wait(_ seconds: TimeInterval, for condition: () async -> Bool) async -> Bool {
        let deadline = Date().addingTimeInterval(seconds)
        while Date() < deadline {
            if await condition() { return true }
            try? await Task.sleep(nanoseconds: 50_000_000)
        }
        return await condition()
    }

    // MARK: Startup failures (#293)

    func testAFailedHandshakeIsTriedAgain() async throws {
        let radio = ScriptedRadio()
        radio.failHandshakes(3)
        let interface = try await attach(radio, configured: false)

        let failed = await wait(10) { await interface.lastErrorDescription != nil }
        XCTAssertTrue(failed, "the handshake never failed")
        let state = await interface.state
        guard case .reconnecting = state else { return XCTFail("gave up: \(state)") }

        let online = await wait(20) { await interface.online }
        XCTAssertTrue(online, "never came back")
        XCTAssertEqual(radio.links, 2, "the link should be dropped once and reopened once")
        await interface.disconnect()
    }

    func testRepeatedFailuresKeepBackingOff() async throws {
        let radio = ScriptedRadio()
        radio.failHandshakes(6)
        let interface = try await attach(radio, configured: false)

        // The link comes up each time, which must not start the count over.
        let second = await wait(30) { await interface.state == .reconnecting(attempt: 2) }
        XCTAssertTrue(second, "the attempt count was reset by a link that came up")
        await interface.disconnect()
    }

    func testARadioThatMisreportsItsSettingsOnceIsTriedAgain() async throws {
        let radio = ScriptedRadio()
        radio.misreportCodingRate(1)
        let interface = try await attach(radio)

        let online = await wait(30) { await interface.online }
        XCTAssertTrue(online, "never came back")
        XCTAssertEqual(radio.links, 2)
        await interface.disconnect()
    }

    func testARadioThatRestartsIsConfiguredAgain() async throws {
        let radio = ScriptedRadio()
        let interface = try await attach(radio)
        let up = await wait(15) { await interface.online }
        XCTAssertTrue(up)

        radio.say(RNodeConstants.CMD_RESET, [0xF8])

        let back = await wait(20) {
            guard radio.links == 2 else { return false }
            return await interface.online
        }
        XCTAssertTrue(back, "a restarted radio was never set up again")
        await interface.disconnect()
    }

    func testOldFirmwareStillStops() async throws {
        let radio = ScriptedRadio()
        radio.useFirmware(1, 20)
        let interface = try await attach(radio)

        let failed = await wait(10) { await interface.lastErrorDescription != nil }
        XCTAssertTrue(failed)
        try await Task.sleep(nanoseconds: 4_000_000_000)

        let state = await interface.state
        XCTAssertEqual(state, .disconnected)
        XCTAssertEqual(radio.links, 1, "retrying cannot update the firmware")
    }

    func testDisconnectDuringAFailingStartupStays() async throws {
        let radio = ScriptedRadio()
        radio.failHandshakes(100)
        let interface = try await attach(radio, configured: false)

        try await Task.sleep(nanoseconds: 2_500_000_000)
        await interface.disconnect()
        try await Task.sleep(nanoseconds: 6_000_000_000)

        let state = await interface.state
        XCTAssertEqual(state, .disconnected)
        XCTAssertEqual(radio.links, 1)
    }

    // MARK: Failed sends (#294)

    func testAFailedSendDoesNotHoldUpTheNextOne() async throws {
        let radio = ScriptedRadio()
        let interface = try await attach(radio, configured: false)
        let up = await wait(15) { await interface.online }
        XCTAssertTrue(up)

        radio.failPackets(1)
        do {
            try await interface.send(Data([1]))
            XCTFail("the first send should have failed")
        } catch {}
        try await interface.send(Data([2]))

        let arrived = await wait(2) { radio.packets == [Data([2])] }
        XCTAssertTrue(arrived, "the next packet was queued and never sent")
        await interface.disconnect()
    }
}
