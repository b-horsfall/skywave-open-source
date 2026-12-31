// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

import XCTest
@testable import ReticulumSwift

/// An announce must say which interfaces it really went out on.
final class AnnounceSendReportTests: XCTestCase {

    private actor StubInterface: NetworkInterface {
        struct Broken: Error {}

        let id: String
        let config: InterfaceConfig
        nonisolated let state: InterfaceState
        private let fails: Bool

        init(id: String, state: InterfaceState = .connected, fails: Bool = false) {
            self.id = id
            self.state = state
            self.fails = fails
            self.config = InterfaceConfig(id: id, name: id, type: .tcp, enabled: true,
                                          mode: .full, host: "127.0.0.1", port: 0)
        }

        func connect() async throws {}
        func disconnect() async {}
        func send(_ data: Data) async throws { if fails { throw Broken() } }
        func setDelegate(_ delegate: InterfaceDelegate) async {}
    }

    private var announce: Packet {
        Packet(header: PacketHeader(headerType: .header1, hasContext: false,
                                    transportType: .broadcast, destinationType: .single,
                                    packetType: .announce, hopCount: 0),
               destination: Data(repeating: 0x07, count: 16),
               context: 0x00,
               data: Data(repeating: 0xCC, count: 171))
    }

    /// REVERT: drop the `.notConnected` line in `sendAnnounceFiltered`. The
    /// skipped link then vanishes from the report.
    func testReportsSentSkippedAndFailedLinks() async throws {
        let transport = ReticulumTransport(pathTable: PathTable())
        try await transport.addInterface(StubInterface(id: "up"))
        try await transport.addInterface(StubInterface(id: "down", state: .disconnected))
        try await transport.addInterface(StubInterface(id: "broken", fails: true))

        let report = try await transport.sendAnnounce(announce)

        XCTAssertEqual(report.outcomes["up"], .sent)
        XCTAssertEqual(report.outcomes["down"], .notConnected)
        guard case .failed? = report.outcomes["broken"] else {
            return XCTFail("got \(String(describing: report.outcomes["broken"]))")
        }
    }

    /// The case #262 is about: nothing went out, and nothing threw.
    func testNoConnectedLinkIsReportedRatherThanThrown() async throws {
        let transport = ReticulumTransport(pathTable: PathTable())
        try await transport.addInterface(StubInterface(id: "down", state: .disconnected))

        let report = try await transport.sendAnnounce(announce)

        XCTAssertEqual(report.summary, "sent on no links; not connected: down")
    }

    func testSummaryIsOneStableLine() {
        let report = AnnounceSendReport(outcomes: [
            "tcp-b": .sent, "ble": .sent, "rnode": .queued,
            "i2p": .notConnected, "auto": .filtered, "tnc": .failed("no reply"),
        ])
        XCTAssertEqual(report.summary,
                       "sent on ble, tcp-b; queued: rnode; not connected: i2p; filtered: auto; failed: tnc (no reply)")
    }
}
