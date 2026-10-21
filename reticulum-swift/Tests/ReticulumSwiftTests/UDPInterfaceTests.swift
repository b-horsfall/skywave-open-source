#if canImport(Darwin)
import Darwin
import XCTest
@testable import ReticulumSwift

/// The UDP interface against real sockets on loopback, with the test holding
/// a plain socket as the other party so nothing is compared with itself.
final class UDPInterfaceTests: XCTestCase {

    private final class Sink: InterfaceDelegate, @unchecked Sendable {
        let lock = NSLock()
        var packets: [Data] = []
        var onPacket: (() -> Void)?
        func interface(id: String, didChangeState state: InterfaceState) {}
        func interface(id: String, didFailWithError error: Error) {}
        func interface(id: String, didReceivePacket data: Data) {
            lock.lock(); packets.append(data); lock.unlock()
            onPacket?()
        }
    }

    private func config(forward port: UInt16, host: String = "127.0.0.1", ifacSize: Int = 0) -> InterfaceConfig {
        InterfaceConfig(id: "udp", name: "UDP", type: .udp, enabled: true, mode: .full,
                        host: host, port: port, ifacSize: ifacSize)
    }

    /// A plain UDP socket bound to an OS-chosen loopback port.
    private func plainSocket() -> (fd: Int32, port: UInt16) {
        let fd = socket(AF_INET, SOCK_DGRAM, 0)
        var address = sockaddr_in()
        address.sin_len = UInt8(MemoryLayout<sockaddr_in>.size)
        address.sin_family = sa_family_t(AF_INET)
        address.sin_addr.s_addr = inet_addr("127.0.0.1")
        var length = socklen_t(MemoryLayout<sockaddr_in>.size)
        withUnsafeMutablePointer(to: &address) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                _ = Darwin.bind(fd, $0, length)
                _ = getsockname(fd, $0, &length)
            }
        }
        var timeout = timeval(tv_sec: 2, tv_usec: 0)
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, socklen_t(MemoryLayout<timeval>.size))
        return (fd, UInt16(bigEndian: address.sin_port))
    }

    private func freePort() -> UInt16 {
        let (fd, port) = plainSocket()
        close(fd)
        return port
    }

    private func send(_ data: Data, from fd: Int32, to port: UInt16) {
        var address = sockaddr_in()
        address.sin_len = UInt8(MemoryLayout<sockaddr_in>.size)
        address.sin_family = sa_family_t(AF_INET)
        address.sin_port = port.bigEndian
        address.sin_addr.s_addr = inet_addr("127.0.0.1")
        data.withUnsafeBytes { bytes in
            withUnsafePointer(to: &address) {
                $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                    _ = sendto(fd, bytes.baseAddress, bytes.count, 0, $0, socklen_t(MemoryLayout<sockaddr_in>.size))
                }
            }
        }
    }

    /// A packet leaves as exactly one datagram holding exactly its bytes: no
    /// flag bytes, no escaping, no length prefix. 0x7E and 0xC0 are the bytes
    /// a framed interface would have touched.
    func testAPacketIsOneUnframedDatagram() async throws {
        let (peer, peerPort) = plainSocket()
        defer { close(peer) }
        let interface = try UDPInterface(config: config(forward: peerPort), listenAddress: "127.0.0.1", listenPort: freePort())
        try await interface.connect()
        let packet = Data([0x7E, 0x7D, 0xC0, 0xDB, 0x00, 0xFF] + (0 ..< 200).map { UInt8($0) })
        try await interface.send(packet)

        var buffer = [UInt8](repeating: 0, count: 2048)
        let count = recv(peer, &buffer, buffer.count, 0)
        XCTAssertEqual(count, packet.count)
        XCTAssertEqual(Data(buffer[0 ..< max(count, 0)]), packet)
        await interface.disconnect()
    }

    /// Each datagram that arrives is delivered as one packet, unchanged.
    func testEachDatagramArrivesAsOnePacket() async throws {
        let (peer, _) = plainSocket()
        defer { close(peer) }
        let listen = freePort()
        let interface = try UDPInterface(config: config(forward: 9), listenAddress: "127.0.0.1", listenPort: listen)
        let sink = Sink()
        let two = expectation(description: "two packets")
        two.expectedFulfillmentCount = 2
        sink.onPacket = { two.fulfill() }
        await interface.setDelegate(sink)
        try await interface.connect()

        let first = Data([0x7E, 0x01, 0x02]), second = Data(repeating: 0xC0, count: 500)
        send(first, from: peer, to: listen)
        send(second, from: peer, to: listen)
        await fulfillment(of: [two], timeout: 2)
        XCTAssertEqual(Set(sink.packets), [first, second])
        await interface.disconnect()
    }

    /// The reference drops a frame over HW_MTU (1064) plus the access code
    /// bytes, and an empty one. 1064 itself is allowed.
    func testOversizedAndEmptyDatagramsAreDropped() async throws {
        let (peer, _) = plainSocket()
        defer { close(peer) }
        let listen = freePort()
        let interface = try UDPInterface(config: config(forward: 9, ifacSize: 16), listenAddress: "127.0.0.1", listenPort: listen)
        let sink = Sink()
        let one = expectation(description: "the one that fits")
        sink.onPacket = { one.fulfill() }
        await interface.setDelegate(sink)
        try await interface.connect()

        send(Data(), from: peer, to: listen)
        send(Data(repeating: 1, count: 1064 + 16 + 1), from: peer, to: listen)
        send(Data(repeating: 2, count: 1064 + 16), from: peer, to: listen)
        await fulfillment(of: [one], timeout: 2)
        try await Task.sleep(for: .milliseconds(100))
        XCTAssertEqual(sink.packets.map(\.count), [1064 + 16])
        await interface.disconnect()
    }

    /// Forwarding to its own listening port is what a broadcast does to its
    /// sender. The interface must not hear itself, and must still hear others
    /// on the same port.
    func testItDoesNotHearItsOwnDatagrams() async throws {
        let (peer, _) = plainSocket()
        defer { close(peer) }
        let port = freePort()
        let interface = try UDPInterface(config: config(forward: port), listenAddress: "127.0.0.1", listenPort: port)
        let sink = Sink()
        let other = expectation(description: "the other party's packet")
        sink.onPacket = { other.fulfill() }
        await interface.setDelegate(sink)
        try await interface.connect()

        try await interface.send(Data("mine".utf8))
        try await Task.sleep(for: .milliseconds(150))
        send(Data("theirs".utf8), from: peer, to: port)
        await fulfillment(of: [other], timeout: 2)
        XCTAssertEqual(sink.packets, [Data("theirs".utf8)])
        await interface.disconnect()
    }

    func testAPortInUseIsNamedAsTheReason() async throws {
        let (taken, port) = plainSocket()
        defer { close(taken) }
        let interface = try UDPInterface(config: config(forward: 9), listenAddress: "127.0.0.1", listenPort: port)
        do {
            try await interface.connect()
            XCTFail("bound a port that was taken")
        } catch {
            XCTAssertEqual(error as? InterfaceError,
                           .connectionFailed(underlying: "port \(port) is already in use on this device"))
        }
        let state = await interface.state
        XCTAssertEqual(state, .disconnected)
    }

    private func waitUntil(_ what: String, timeout: TimeInterval = 3, _ condition: () async -> Bool) async {
        let deadline = Date().addingTimeInterval(timeout)
        while Date() < deadline {
            if await condition() { return }
            try? await Task.sleep(for: .milliseconds(20))
        }
        XCTFail("timed out waiting for \(what)")
    }

    /// A send the system refuses (here a datagram too large for UDP) replaces
    /// the sending socket and nothing else. The connection stays up, still
    /// hears others, and still recognises its own datagrams from the new
    /// sending port.
    func testAFailedSendLeavesTheConnectionUp() async throws {
        let (peer, _) = plainSocket()
        defer { close(peer) }
        let port = freePort()
        let interface = try UDPInterface(config: config(forward: port), listenAddress: "127.0.0.1", listenPort: port)
        let sink = Sink()
        await interface.setDelegate(sink)
        try await interface.connect()

        for round in 0 ..< 50 {
            do {
                try await interface.send(Data(count: 70_000))
                XCTFail("a 70,000 byte datagram was sent")
            } catch {
                guard case InterfaceError.sendFailed = error else { return XCTFail("round \(round): \(error)") }
            }
            let state = await interface.state
            XCTAssertEqual(state, .connected, "round \(round)")
            if state != .connected { break }
        }
        try await interface.send(Data("mine".utf8))
        try await Task.sleep(for: .milliseconds(150))
        send(Data("theirs".utf8), from: peer, to: port)
        await waitUntil("the other party's packet") { !sink.packets.isEmpty }
        try await Task.sleep(for: .milliseconds(150))
        XCTAssertEqual(sink.packets, [Data("theirs".utf8)])
        await interface.disconnect()
    }

    /// A failed read replaces the listening socket on the same port, which
    /// only works once the old descriptor is closed.
    func testTheListeningSocketReopensOnItsPort() async throws {
        let (peer, _) = plainSocket()
        defer { close(peer) }
        let port = freePort()
        let interface = try UDPInterface(config: config(forward: 9), listenAddress: "127.0.0.1", listenPort: port)
        let sink = Sink()
        await interface.setDelegate(sink)
        try await interface.connect()

        for round in 0 ..< 200 {
            await interface.receiveFailed("test")
            let state = await interface.state
            XCTAssertEqual(state, .connected, "round \(round)")
            if state != .connected { break }
        }
        send(Data("still here".utf8), from: peer, to: port)
        await waitUntil("a packet on the reopened socket") { sink.packets == [Data("still here".utf8)] }
        await interface.disconnect()
    }

    /// Sockets that cannot be reopened are tried again until they can be.
    func testADroppedConnectionIsRetried() async throws {
        let (peer, _) = plainSocket()
        defer { close(peer) }
        let port = freePort()
        let interface = try UDPInterface(config: config(forward: 9), listenAddress: "127.0.0.1", listenPort: port,
                                         retryEvery: .milliseconds(300))
        let sink = Sink()
        await interface.setDelegate(sink)
        try await interface.connect()

        await interface.dropped("test")
        // Something else has the port for the first couple of retries.
        let blocker = socket(AF_INET, SOCK_DGRAM, 0)
        var address = sockaddr_in()
        address.sin_len = UInt8(MemoryLayout<sockaddr_in>.size)
        address.sin_family = sa_family_t(AF_INET)
        address.sin_port = port.bigEndian
        address.sin_addr.s_addr = inet_addr("127.0.0.1")
        let bound = withUnsafePointer(to: &address) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                Darwin.bind(blocker, $0, socklen_t(MemoryLayout<sockaddr_in>.size))
            }
        }
        XCTAssertEqual(bound, 0)
        try await Task.sleep(for: .milliseconds(750))
        var state = await interface.state
        XCTAssertEqual(state, .reconnecting(attempt: 1))
        do {
            try await interface.send(Data("x".utf8))
            XCTFail("sent while down")
        } catch {}

        close(blocker)
        await waitUntil("the retry to succeed") { await interface.state == .connected }
        send(Data("back".utf8), from: peer, to: port)
        await waitUntil("a packet after the retry") { sink.packets == [Data("back".utf8)] }

        // Disconnecting stops the retrying.
        await interface.dropped("test")
        await interface.disconnect()
        try await Task.sleep(for: .milliseconds(500))
        state = await interface.state
        XCTAssertEqual(state, .disconnected)
    }

    func testConfigurationIsValidated() {
        XCTAssertThrowsError(try UDPInterface(config: config(forward: 4242, host: "not an address"), listenPort: 4242))
        XCTAssertThrowsError(try UDPInterface(config: config(forward: 4242, host: "fe80::1"), listenPort: 4242))
        XCTAssertThrowsError(try UDPInterface(config: config(forward: 0), listenPort: 4242))
        XCTAssertThrowsError(try UDPInterface(config: config(forward: 4242), listenPort: 0))
        XCTAssertThrowsError(try UDPInterface(config: config(forward: 4242), listenAddress: "localhost", listenPort: 4242))
        XCTAssertThrowsError(try UDPInterface(
            config: InterfaceConfig(id: "x", name: "x", type: .tcp, enabled: true, mode: .full, host: "127.0.0.1", port: 1),
            listenPort: 1))
        XCTAssertNoThrow(try UDPInterface(config: config(forward: 4242, host: "255.255.255.255"), listenPort: 4242))
    }

    /// Links over UDP stay at the base MTU, as in the reference, which has no
    /// MTU autoconfiguration on this interface.
    func testLinkMTUIsNotRaised() throws {
        let interface = try UDPInterface(config: config(forward: 4242), listenPort: 4242)
        let any: any NetworkInterface = interface
        XCTAssertEqual(any.hwMtu, 500)
    }
}
#endif
