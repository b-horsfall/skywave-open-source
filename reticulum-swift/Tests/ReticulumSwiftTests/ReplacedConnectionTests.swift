// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

import XCTest
@testable import ReticulumSwift

/// What was waiting for an answer when its connection was replaced is told so,
/// rather than left to its timeout. See `port-deviations.md`, "Links pinned to
/// a TCP interface are closed when it reconnects".
final class ReplacedConnectionTests: XCTestCase {

    private var scratch: URL!
    private var listener: Int32 = -1
    private var port: UInt16 = 0

    override func setUpWithError() throws {
        scratch = FileManager.default.temporaryDirectory.appendingPathComponent("replaced-\(UUID().uuidString)")
        try FileManager.default.createDirectory(at: scratch, withIntermediateDirectories: true)
        (listener, port) = try Self.listen()
    }

    override func tearDown() {
        close(listener)
        try? FileManager.default.removeItem(at: scratch)
    }

    private func peer() -> Destination {
        Destination(identity: Identity(), appName: "lxmf", aspects: ["propagation"], type: .single, direction: .out)
    }

    private func config(_ id: String) -> InterfaceConfig {
        InterfaceConfig(id: id, name: id, type: .tcp, enabled: true, mode: .full, host: "127.0.0.1", port: port)
    }

    private func waitUntilClosed(_ link: Link) async throws -> Bool {
        for _ in 0..<40 {
            if await link.state.isTerminal { return true }
            try await Task.sleep(for: .milliseconds(25))
        }
        return false
    }

    /// Starts a link whose request leaves on `hub`. It has to get out: a link
    /// whose request could not be sent isn't waiting for anything.
    private func pendingLink(on transport: ReticulumTransport, table: PathTable) async throws -> Link {
        let destination = peer()
        await table.record(destinationHash: destination.hash, publicKeys: destination.identity!.publicKeys,
                           randomBlob: Data(repeating: 1, count: 10), interfaceId: "hub", hopCount: 1)
        _ = try await transport.initiateLink(to: destination, identity: Identity())
        let pending = await transport.pendingLinksForTesting
        return try XCTUnwrap(pending.first)
    }

    private func makeTransport() async throws -> (ReticulumTransport, PathTable) {
        let table = try PathTable(databasePath: scratch.appendingPathComponent("paths.db").path)
        let transport = ReticulumTransport(pathTable: table)
        for id in ["hub", "other"] {
            let interface = try TCPInterface(config: config(id))
            try await transport.addInterface(interface)
            for _ in 0..<200 where await interface.state != .connected {
                try await Task.sleep(for: .milliseconds(25))
            }
        }
        // The transport hears of a connection a moment after it is made, and
        // closes the links it finds then.
        try await Task.sleep(for: .milliseconds(300))
        return (transport, table)
    }

    /// A local port that takes connections and answers nothing.
    private static func listen() throws -> (Int32, UInt16) {
        let fd = socket(AF_INET, SOCK_STREAM, 0)
        var address = sockaddr_in()
        address.sin_family = sa_family_t(AF_INET)
        address.sin_addr.s_addr = inet_addr("127.0.0.1")
        var length = socklen_t(MemoryLayout<sockaddr_in>.size)
        let ready = withUnsafeMutablePointer(to: &address) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                Darwin.bind(fd, $0, length) == 0 && Darwin.listen(fd, 4) == 0 && getsockname(fd, $0, &length) == 0
            }
        }
        guard ready else { throw POSIXError(.EADDRINUSE) }
        return (fd, UInt16(bigEndian: address.sin_port))
    }

    func testALinkWaitingForItsProofClosesWithTheConnectionItAskedOn() async throws {
        let (transport, table) = try await makeTransport()
        let link = try await pendingLink(on: transport, table: table)
        await transport.handleInterfaceStateChange(id: "hub", state: .connected)
        let closed = try await waitUntilClosed(link)
        XCTAssertTrue(closed)
    }

    func testAnotherConnectionComingUpLeavesItWaiting() async throws {
        let (transport, table) = try await makeTransport()
        let link = try await pendingLink(on: transport, table: table)
        await transport.handleInterfaceStateChange(id: "other", state: .connected)
        try await Task.sleep(for: .milliseconds(200))
        let ended = await link.state.isTerminal
        XCTAssertFalse(ended)
    }

    func testARequestFailsWhenItsLinkCloses() async throws {
        let link = Link(destination: peer(), identity: Identity())
        let receipt = RequestReceipt(requestId: Data(repeating: 2, count: 16),
                                     pathHash: Data(repeating: 3, count: 16), timeout: 120)
        await link.addPendingRequest(receipt)
        await link.close(reason: .transportError)
        for _ in 0..<40 {
            if case .failed = await receipt.status { return }
            try await Task.sleep(for: .milliseconds(25))
        }
        XCTFail("Still waiting for an answer on a closed link")
    }
}
