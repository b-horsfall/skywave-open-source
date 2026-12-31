// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

import XCTest
@testable import ReticulumSwift

/// An announce the airtime limit holds back must go out later, and must not
/// push an address past what nodes accept.
final class HeldAnnounceTests: XCTestCase {

    private final class RadioStub: NetworkInterface, @unchecked Sendable {
        let id: String
        let config: InterfaceConfig
        private let lock = NSLock()
        private var _state = InterfaceState.connected
        private var _sent: [Data] = []

        /// - Parameter hold: Seconds one announce keeps the next one waiting.
        init(id: String = "radio", hold: TimeInterval) {
            self.id = id
            let bits = Double(HeldAnnounceTests.announce(1, at: 1).encode().count * 8)
            config = InterfaceConfig(id: id, name: id, type: .tcp, enabled: true, mode: .full,
                                     host: "127.0.0.1", port: 0,
                                     bitrate: Int(bits / TransportConstants.ANNOUNCE_CAP / hold))
        }

        var state: InterfaceState {
            get { lock.withLock { _state } }
            set { lock.withLock { _state = newValue } }
        }
        /// First byte of each announced address, in the order sent.
        var sent: [UInt8] { lock.withLock { _sent.map { $0[$0.startIndex + 2] } } }
        var raw: [Data] { lock.withLock { _sent } }

        func connect() async throws {}
        func disconnect() async {}
        func send(_ data: Data) async throws { lock.withLock { _sent.append(data) } }
        func setDelegate(_ delegate: InterfaceDelegate) async {}
    }

    /// An announce for address `n`, made at `time` (its emission timestamp).
    private static func announce(_ n: UInt8, at time: UInt8, hops: UInt8 = 0) -> Packet {
        var data = Data(repeating: 0xCC, count: 171)
        data.replaceSubrange(80..<90, with: Data(repeating: 0, count: 9) + [time])
        return Packet(header: PacketHeader(headerType: .header1, hasContext: false,
                                           transportType: .broadcast, destinationType: .single,
                                           packetType: .announce, hopCount: hops),
                      destination: Data(repeating: n, count: 16), context: 0x00, data: data)
    }

    private func transport(with radio: RadioStub) async throws -> ReticulumTransport {
        let transport = ReticulumTransport(pathTable: PathTable())
        try await transport.addInterface(radio)
        return transport
    }

    private func wait(upTo limit: TimeInterval = 5, until done: () -> Bool) async throws {
        let end = Date().addingTimeInterval(limit)
        while !done(), Date() < end { try await Task.sleep(for: .milliseconds(10)) }
    }

    func testAHeldAnnounceGoesOutOnAPhoneThatDoesNotRelay() async throws {
        let radio = RadioStub(hold: 0.4)
        let transport = try await transport(with: radio)

        _ = try await transport.sendAnnounce(Self.announce(1, at: 1))
        let report = try await transport.sendAnnounce(Self.announce(2, at: 1))
        _ = try await transport.sendAnnounce(Self.announce(3, at: 1))
        XCTAssertEqual(report.outcomes["radio"], .queued)
        XCTAssertEqual(radio.sent, [1], "the airtime limit still holds")

        let start = Date()
        try await wait { radio.sent.count == 3 }
        XCTAssertEqual(radio.sent, [1, 2, 3])
        XCTAssertGreaterThan(Date().timeIntervalSince(start), 0.6, "each waits out the one before it")
    }

    /// The relay's loop used to stop before the queue when it had nothing to relay.
    func testAHeldAnnounceGoesOutOnAQuietRelay() async throws {
        let radio = RadioStub(hold: 0.3)
        let transport = try await transport(with: radio)
        await transport.setTransportEnabled(true, identity: Identity())

        _ = try await transport.sendAnnounce(Self.announce(1, at: 1))
        _ = try await transport.sendAnnounce(Self.announce(2, at: 1))
        try await wait { radio.sent.count == 2 }
        await transport.setTransportEnabled(false)
        XCTAssertEqual(radio.sent, [1, 2])
    }

    func testRepeatsWhileHeldGoOutOnceAndTheNewestWins() async throws {
        let radio = RadioStub(hold: 0.4)
        let transport = try await transport(with: radio)
        for time in UInt8(1)...5 {
            _ = try await transport.sendAnnounce(Self.announce(1, at: time))
        }
        try await Task.sleep(for: .seconds(1.4))
        XCTAssertEqual(radio.raw, [Self.announce(1, at: 1).encode(), Self.announce(1, at: 5).encode()])
    }

    /// The app announces again on reconnect, so a held one would be a second.
    func testAHeldAnnounceIsDroppedWhenTheInterfaceGoesDown() async throws {
        let radio = RadioStub(hold: 0.3)
        let transport = try await transport(with: radio)
        _ = try await transport.sendAnnounce(Self.announce(1, at: 1))
        _ = try await transport.sendAnnounce(Self.announce(1, at: 2))
        radio.state = .disconnected
        try await Task.sleep(for: .seconds(0.7))
        radio.state = .connected
        _ = try await transport.sendAnnounce(Self.announce(1, at: 3))
        try await Task.sleep(for: .seconds(0.7))
        XCTAssertEqual(radio.raw, [Self.announce(1, at: 1).encode(), Self.announce(1, at: 3).encode()])
    }

    /// Announcing to one link skips the limit, and makes a held one redundant.
    func testAnAnnounceToOneLinkReplacesAHeldOne() async throws {
        let radio = RadioStub(hold: 0.3)
        let transport = try await transport(with: radio)
        let mine = Destination(identity: Identity(), appName: "test", aspects: ["held"])
        await transport.registerDestination(mine)
        func packet(_ time: UInt8) -> Packet {
            let base = Self.announce(1, at: time)
            return Packet(header: base.header, destination: mine.hash, context: 0x00, data: base.data)
        }
        _ = try await transport.sendAnnounce(packet(1))
        _ = try await transport.sendAnnounce(packet(2))
        try await transport.sendToInterface(packet(3).encode(), interfaceId: "radio")
        try await Task.sleep(for: .seconds(0.7))
        XCTAssertEqual(radio.raw, [packet(1).encode(), packet(3).encode()])
    }

    func testARemovedAddressIsNotAnnouncedLater() async throws {
        let radio = RadioStub(hold: 0.3)
        let transport = try await transport(with: radio)
        let mine = Destination(identity: Identity(), appName: "test", aspects: ["held"])
        await transport.registerDestination(mine)
        _ = try await transport.sendAnnounce(Self.announce(1, at: 1))
        let base = Self.announce(1, at: 1)
        _ = try await transport.sendAnnounce(
            Packet(header: base.header, destination: mine.hash, context: 0x00, data: base.data))
        await transport.unregisterDestination(hash: mine.hash)
        try await Task.sleep(for: .seconds(0.7))
        XCTAssertEqual(radio.sent, [1])
    }

    /// Held announces stop one short of the point where a node stops listening.
    func testHeldAnnouncesStayWithinWhatNodesAccept() async throws {
        let radio = RadioStub(hold: 0.05)
        let transport = try await transport(with: radio)
        _ = try await transport.sendAnnounce(Self.announce(1, at: 1))
        // Each of these finds the limit spent by address 9, so it is held.
        for time in UInt8(2)...9 {
            _ = try await transport.sendAnnounce(Self.announce(9, at: time))
            _ = try await transport.sendAnnounce(Self.announce(1, at: time))
            try await Task.sleep(for: .milliseconds(200))
        }
        XCTAssertEqual(radio.sent.filter { $0 == 1 }.count, 5)
    }

    func testAllowanceCountsAsANodeDoes() {
        let start = Date(timeIntervalSince1970: 1_000_000)
        var allowance = AnnounceAllowance()
        XCTAssertEqual(allowance.heldAnnounceMayGoAt, .distantPast)
        for minute in 0..<4 { allowance.recordSent(at: start.addingTimeInterval(Double(minute) * 60)) }
        XCTAssertEqual(allowance.heldAnnounceMayGoAt, .distantPast, "three early ones used")
        allowance.recordSent(at: start.addingTimeInterval(240))
        let hourAfterLast = start.addingTimeInterval(240 + 3600)
        XCTAssertEqual(allowance.heldAnnounceMayGoAt, hourAfterLast, "one early one is kept back")
        // The fifth early one is taken; the sixth is ignored and moves nothing.
        allowance.recordSent(at: start.addingTimeInterval(300))
        allowance.recordSent(at: start.addingTimeInterval(360))
        allowance.recordSent(at: start.addingTimeInterval(420))
        XCTAssertEqual(allowance.heldAnnounceMayGoAt, start.addingTimeInterval(300 + 3600))
        // One more fits for each hour kept.
        for hour in 1...3 { allowance.recordSent(at: start.addingTimeInterval(300 + Double(hour) * 3601)) }
        XCTAssertEqual(allowance.heldAnnounceMayGoAt, .distantPast)
    }
}
