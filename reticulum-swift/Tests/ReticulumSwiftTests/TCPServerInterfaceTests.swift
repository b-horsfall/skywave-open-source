//
//  TCPServerInterfaceTests.swift
//  ReticulumSwiftTests
//
//  The listener against clients that misbehave: one that stops reading, one
//  too many, and the keepalive that notices one that vanished. Real sockets
//  on loopback throughout.
//

import XCTest
import Network
@testable import ReticulumSwift

final class TCPServerInterfaceTests: XCTestCase {

    /// A plain socket connected to a loopback port, owing nothing to the code
    /// under test.
    private func connectSocket(port: UInt16, receiveBuffer: Int32? = nil) throws -> Int32 {
        let fd = socket(AF_INET, SOCK_STREAM, 0)
        if var size = receiveBuffer {
            setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &size, socklen_t(MemoryLayout<Int32>.size))
        }
        var address = sockaddr_in()
        address.sin_family = sa_family_t(AF_INET)
        address.sin_port = port.bigEndian
        address.sin_addr.s_addr = inet_addr("127.0.0.1")
        let result = withUnsafePointer(to: &address) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                connect(fd, $0, socklen_t(MemoryLayout<sockaddr_in>.size))
            }
        }
        guard result == 0 else {
            close(fd)
            throw InterfaceError.connectionFailed(underlying: "connect: \(errno)")
        }
        return fd
    }

    /// A started listener whose clients are started as they arrive, which is
    /// the part of `addInterface` these tests need.
    private func listening(configure: (TCPServerInterface) -> Void = { _ in }) async throws -> TCPServerInterface {
        let server = try TCPServerInterface(config: InterfaceConfig(
            id: "server-\(UUID().uuidString)", name: "Server", type: .tcp, enabled: true, mode: .full,
            host: "0.0.0.0", port: UInt16.random(in: 40000...60000)))
        configure(server)
        server.onClientConnected = { peer in Task { try? await peer.connect() } }
        try server.start()
        await eventually("listening") { server.state == .connected }
        return server
    }

    private func eventually(_ what: String, within seconds: TimeInterval = 10,
                            file: StaticString = #filePath, line: UInt = #line,
                            _ condition: () async -> Bool) async {
        let deadline = Date().addingTimeInterval(seconds)
        while Date() < deadline {
            if await condition() { return }
            try? await Task.sleep(nanoseconds: 50_000_000)
        }
        XCTFail("never happened: \(what)", file: file, line: line)
    }

    /// Bytes read from a socket by a thread of its own.
    private final class Reader: @unchecked Sendable {
        private let lock = NSLock()
        private var total = 0
        var count: Int { lock.lock(); defer { lock.unlock() }; return total }

        init(fd: Int32) {
            Thread.detachNewThread { [self] in
                var buffer = [UInt8](repeating: 0, count: 65536)
                while true {
                    let n = read(fd, &buffer, buffer.count)
                    guard n > 0 else { return }
                    lock.lock(); total += n; lock.unlock()
                }
            }
        }
    }

    func testAcceptedSocketsHaveTheReferencesKeepalive() async throws {
        let wanted = TCPServerInterface.listenerParameters()
            .defaultProtocolStack.transportProtocol as? NWProtocolTCP.Options
        // RNS/Interfaces/TCPInterface.py: probe after 5 s, every 2 s, 12
        // times, and give up on unacknowledged data after 24 s.
        XCTAssertEqual(wanted?.enableKeepalive, true)
        XCTAssertEqual(wanted?.keepaliveIdle, 5)
        XCTAssertEqual(wanted?.keepaliveInterval, 2)
        XCTAssertEqual(wanted?.keepaliveCount, 12)
        XCTAssertEqual(wanted?.connectionDropTime, 24)

        let server = try await listening()
        defer { server.stop() }
        let fd = try connectSocket(port: server.config.port)
        defer { close(fd) }
        await eventually("one client") { server.spawnedPeers.count == 1 }
        let options = server.spawnedPeers.first?.tcpOptions
        XCTAssertEqual(options?.enableKeepalive, true)
        XCTAssertEqual(options?.keepaliveIdle, 5)
        XCTAssertEqual(options?.connectionDropTime, 24)
    }

    func testAClientThatStopsReadingIsDroppedAndTheOthersStillHearEverything() async throws {
        let server = try await listening { $0.sendTimeout = 0.5 }
        defer { server.stop() }

        // One client that never reads, and one that does.
        // The silent one's buffer is fixed small, so how much it swallows
        // before the stall does not depend on what the kernel tunes it to.
        let silent = try connectSocket(port: server.config.port, receiveBuffer: 8192)
        let reading = try connectSocket(port: server.config.port)
        defer { close(silent); close(reading) }
        let reader = Reader(fd: reading)
        await eventually("two clients") {
            server.spawnedPeers.filter { $0.state == .connected }.count == 2
        }

        // Broadcast until the silent client has taken all that will be queued
        // for a socket nobody reads, and been dropped for it; how much that
        // is varies from run to run. Then some more, which only the reading
        // client is left to hear. No byte needs escaping, so each frame is
        // its payload and two flags.
        let frame = Data(repeating: 0x41, count: 65536)
        let sent = Tally()
        let finished = expectation(description: "every broadcast returned")
        let sending = Task {
            while sent.count < 4096, server.spawnedPeers.count == 2 {
                try? await server.send(frame)
                sent.add()
            }
            for _ in 0..<32 {
                try? await server.send(frame)
                sent.add()
            }
            finished.fulfill()
        }
        await fulfillment(of: [finished], timeout: 60)
        sending.cancel()

        XCTAssertEqual(server.spawnedPeers.count, 1, "the silent client was not dropped")
        await eventually("the reading client got every frame") {
            reader.count == sent.count * (frame.count + 2)
        }
    }

    private final class Tally: @unchecked Sendable {
        private let lock = NSLock()
        private var n = 0
        var count: Int { lock.lock(); defer { lock.unlock() }; return n }
        func add() { lock.lock(); n += 1; lock.unlock() }
    }

    func testClientsPastTheLimitAreRefused() async throws {
        let server = try await listening { $0.maxClients = 2 }
        defer { server.stop() }

        let first = try connectSocket(port: server.config.port)
        let second = try connectSocket(port: server.config.port)
        defer { close(first); close(second) }
        await eventually("two clients") { server.spawnedPeers.count == 2 }

        let third = try connectSocket(port: server.config.port)
        defer { close(third) }
        // The kernel completed the handshake; the listener closes it. A read
        // that returns nothing is the far end's close.
        var timeout = timeval(tv_sec: 5, tv_usec: 0)
        setsockopt(third, SOL_SOCKET, SO_RCVTIMEO, &timeout, socklen_t(MemoryLayout<timeval>.size))
        var byte: UInt8 = 0
        XCTAssertEqual(read(third, &byte, 1), 0)
        XCTAssertEqual(server.spawnedPeers.count, 2)

        // A place freed is a place offered again.
        close(first)
        await eventually("one left") { server.spawnedPeers.count == 1 }
        let fourth = try connectSocket(port: server.config.port)
        defer { close(fourth) }
        await eventually("two again") { server.spawnedPeers.count == 2 }
    }
}
