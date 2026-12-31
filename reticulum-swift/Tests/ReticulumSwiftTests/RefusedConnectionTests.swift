// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

import XCTest
@testable import ReticulumSwift

/// A server that was down is told apart from a link that only dropped. See
/// `port-deviations.md`, "A refused connection is told apart".
final class RefusedConnectionTests: XCTestCase {

    private var listener: Int32 = -1

    override func tearDown() {
        if listener >= 0 { close(listener) }
    }

    /// Bind `listener` to a local port, any free one for 0.
    private func bindPort(_ port: UInt16 = 0) throws -> UInt16 {
        listener = socket(AF_INET, SOCK_STREAM, 0)
        var address = sockaddr_in()
        address.sin_family = sa_family_t(AF_INET)
        address.sin_port = port.bigEndian
        address.sin_addr.s_addr = inet_addr("127.0.0.1")
        var length = socklen_t(MemoryLayout<sockaddr_in>.size)
        let ready = withUnsafeMutablePointer(to: &address) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                Darwin.bind(listener, $0, length) == 0 && getsockname(listener, $0, &length) == 0
            }
        }
        guard ready else { throw POSIXError(.EADDRINUSE) }
        return UInt16(bigEndian: address.sin_port)
    }

    private func wait(for count: Int, on interface: TCPInterface) async throws {
        for _ in 0..<600 {
            if await interface.connectionCount >= count { return }
            try await Task.sleep(for: .milliseconds(25))
        }
        XCTFail("Connection \(count) was never made")
    }

    func testOnlyAConnectionAfterARefusalSaysTheServerWasDown() async throws {
        // Closed again, because macOS doesn't refuse connections to a port that
        // is bound but not listening. It leaves them unanswered.
        let port = try bindPort()
        close(listener)
        listener = -1
        let interface = try TCPInterface(config: InterfaceConfig(
            id: "hub", name: "hub", type: .tcp, enabled: true, mode: .full, host: "127.0.0.1", port: port))
        try await interface.connect()
        for _ in 0..<200 {
            if await interface.lastErrorDescription != nil { break }
            try await Task.sleep(for: .milliseconds(25))
        }
        let refusal = await interface.lastErrorDescription
        XCTAssertNotNil(refusal, "the connection was never refused")
        XCTAssertEqual(try bindPort(port), port)
        XCTAssertEqual(Darwin.listen(listener, 4), 0)
        try await wait(for: 1, on: interface)
        let afterRefusal = await interface.serverWasDown
        XCTAssertTrue(afterRefusal)

        // The server closes the connection and takes the next one.
        close(accept(listener, nil, nil))
        try await wait(for: 2, on: interface)
        let afterDrop = await interface.serverWasDown
        XCTAssertFalse(afterDrop)
        await interface.disconnect()
    }
}
