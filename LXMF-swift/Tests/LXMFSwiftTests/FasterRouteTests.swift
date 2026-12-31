// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  FasterRouteTests.swift
//  LXMFSwiftTests
//
//  Two phones in reach of each other over a slow connection and a fast one.
//

import XCTest
@testable import LXMFSwift
@testable import ReticulumSwift

final class FasterRouteTests: XCTestCase {

    /// One end of a connection. Hands each packet to the other end in order,
    /// `pause` apart.
    private final class Wire: NetworkInterface, @unchecked Sendable {
        let id: String
        let config: InterfaceConfig
        let hwMtu: Int
        let pause: UInt64
        var state: InterfaceState { .connected }
        /// Loses everything sent.
        nonisolated(unsafe) var isDead = false
        nonisolated(unsafe) private(set) var largest = 0
        nonisolated(unsafe) weak var other: Wire?
        nonisolated(unsafe) private var delegate: (any InterfaceDelegate)?
        private let packets: AsyncStream<Data>
        private let queue: AsyncStream<Data>.Continuation
        private var pump: Task<Void, Never>?

        init(_ id: String, hwMtu: Int, pause: UInt64) {
            self.id = id
            self.hwMtu = hwMtu
            self.pause = pause
            config = InterfaceConfig(id: id, name: id, type: .tcp, enabled: true, mode: .full,
                                     host: "127.0.0.1", port: 0)
            (packets, queue) = AsyncStream.makeStream()
        }

        func start() {
            pump = Task { [packets, pause, weak self] in
                for await data in packets {
                    if pause > 0 { try? await Task.sleep(nanoseconds: pause) }
                    guard let other = self?.other else { return }
                    other.delegate?.interface(id: other.id, didReceivePacket: data)
                }
            }
        }

        func connect() async throws {}
        func disconnect() async { pump?.cancel() }
        func send(_ data: Data) async throws {
            guard !isDead else { return }
            largest = max(largest, data.count)
            queue.yield(data)
        }
        func setDelegate(_ delegate: any InterfaceDelegate) async { self.delegate = delegate }
    }

    @MainActor
    private final class Inbox: LXMRouterDelegate, @unchecked Sendable {
        var received: [Data] = []
        func router(_ router: LXMRouter, didReceiveMessage message: LXMessage) { received.append(message.content) }
    }

    private let me = Identity()
    private let peer = Identity()
    private var address: Data { Destination.hash(identity: peer, appName: "lxmf", aspects: ["delivery"]) }

    private struct Phones {
        let router: LXMRouter
        let transport: ReticulumTransport
        let far: (LXMRouter, ReticulumTransport)
        let slow: Wire
        let fast: Wire
        let inbox: Inbox
        let wires: [Wire]
    }

    private func makePhone(_ identity: Identity, _ wires: [Wire]) async throws -> (LXMRouter, ReticulumTransport) {
        let path = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-faster-route-\(UUID().uuidString).db").path
        addTeardownBlock { try? FileManager.default.removeItem(atPath: path) }
        let router = try await LXMRouter(identity: identity, databasePath: path)
        let transport = ReticulumTransport()
        for wire in wires { try await transport.addInterface(wire) }
        await transport.getPathTable().setInterfacePriority { $0 == "fast" ? 0 : 1 }
        await router.setTransport(transport)
        return (router, transport)
    }

    private func makePhones(slowPause: UInt64) async throws -> Phones {
        let near = [Wire("slow", hwMtu: 508, pause: slowPause), Wire("fast", hwMtu: 16384, pause: 0)]
        let far = [Wire("slow", hwMtu: 508, pause: slowPause), Wire("fast", hwMtu: 16384, pause: 0)]
        for (a, b) in zip(near, far) { a.other = b; b.other = a; a.start(); b.start() }
        let (router, transport) = try await makePhone(me, near)
        let (farRouter, farTransport) = try await makePhone(peer, far)
        try await farRouter.registerDeliveryDestination(
            Destination(identity: peer, appName: "lxmf", aspects: ["delivery"]))
        let inbox = await Inbox()
        await farRouter.setDelegate(inbox)
        return Phones(router: router, transport: transport, far: (farRouter, farTransport),
                      slow: near[0], fast: near[1], inbox: inbox, wires: near + far)
    }

    /// The peer was heard on `wire`, `age` after the first time.
    private func hear(on wire: String, _ transport: ReticulumTransport, age: UInt8) async {
        let blob = Data((0..<5).map { _ in UInt8.random(in: 0...255) }) + Data([0, 0, 0, 0, age])
        await transport.getPathTable().record(entry: PathEntry(
            destinationHash: address, publicKeys: peer.publicKeys, interfaceId: wire, hopCount: 1, randomBlob: blob))
    }

    private func send(_ count: Int, with phones: Phones) async throws -> Data {
        let body = Data((0..<count).map { _ in UInt8.random(in: 0...255) })
        var message = LXMessage(destinationHash: address, sourceIdentity: me, content: body,
                                title: Data(), fields: nil, desiredMethod: .direct)
        try await phones.router.handleOutbound(&message)
        return body
    }

    private func wait(_ limit: TimeInterval, for body: Data, in phones: Phones) async throws -> Bool {
        let end = Date().addingTimeInterval(limit)
        while Date() < end {
            if await phones.inbox.received.contains(body) { return true }
            await phones.router.processOutbound()
            try await Task.sleep(nanoseconds: 200_000_000)
        }
        return false
    }

    /// Seen on a phone: a file sent with Hail in the background stayed on
    /// Bluetooth at 7 KB/s, an hour's worth, with both apps open again.
    func testALongTransferMovesToAFasterConnection() async throws {
        let phones = try await makePhones(slowPause: 50_000_000)
        await hear(on: "slow", phones.transport, age: 1)
        let body = try await send(1_000_000, with: phones)      // over 100 s on the slow one
        try await Task.sleep(nanoseconds: 3_000_000_000)
        await hear(on: "fast", phones.transport, age: 2)

        let arrived = try await wait(60, for: body, in: phones)
        XCTAssertTrue(arrived)
        XCTAssertGreaterThan(phones.fast.largest, 8192, "And in packets of the fast connection's size")
    }

    /// A photo has under 20 s left on Bluetooth, and used to stay there with
    /// Nearby Wi-Fi up.
    func testAPhotoMovesToAFasterConnection() async throws {
        let phones = try await makePhones(slowPause: 40_000_000)
        await hear(on: "slow", phones.transport, age: 1)
        let body = try await send(200_000, with: phones)        // under 20 s on the slow one
        try await Task.sleep(nanoseconds: 2_000_000_000)
        await hear(on: "fast", phones.transport, age: 2)

        let arrived = try await wait(40, for: body, in: phones)
        XCTAssertTrue(arrived)
        XCTAssertGreaterThan(phones.fast.largest, 8192)
    }

    func testWhenATransferIsWorthMoving() {
        func moves(_ elapsed: TimeInterval, _ sent: Int, _ total: Int, larger: Bool = true) -> Bool {
            LXMRouter.isWorthMoving(elapsed: elapsed, sent: sent, of: total, toLargerParts: larger)
        }
        XCTAssertTrue(moves(6, 0, 100), "Nothing has got through")
        XCTAssertTrue(moves(6, 30, 100), "A photo with 14 s left")
        XCTAssertFalse(moves(6, 60, 100), "4 s left")
        XCTAssertFalse(moves(60, 80, 100), "15 s left of a large file, most of it sent")
        XCTAssertTrue(moves(60, 50, 100), "A minute left")
        XCTAssertFalse(moves(6, 30, 100, larger: false), "From the internet to Bluetooth")
        XCTAssertTrue(moves(10, 30, 100, larger: false), "Over 20 s left, as before")
    }

    /// A link that is up is reused, but not when a better connection is too.
    func testTheNextMessageUsesAFasterConnection() async throws {
        let phones = try await makePhones(slowPause: 0)
        await hear(on: "slow", phones.transport, age: 1)
        let first = try await send(2_000, with: phones)
        let firstArrived = try await wait(20, for: first, in: phones)
        XCTAssertTrue(firstArrived)
        XCTAssertLessThan(phones.fast.largest, 500, "Only broadcasts went there")

        await hear(on: "fast", phones.transport, age: 2)
        let second = try await send(100_000, with: phones)
        let secondArrived = try await wait(20, for: second, in: phones)
        XCTAssertTrue(secondArrived)
        XCTAssertGreaterThan(phones.fast.largest, 8192)
    }

    /// Wi-Fi that was heard but doesn't answer must not cost the message.
    func testTheOldLinkIsUsedWhenTheFasterConnectionDoesNotAnswer() async throws {
        let phones = try await makePhones(slowPause: 0)
        await hear(on: "slow", phones.transport, age: 1)
        let first = try await send(2_000, with: phones)
        let firstArrived = try await wait(20, for: first, in: phones)
        XCTAssertTrue(firstArrived)

        phones.fast.isDead = true
        await hear(on: "fast", phones.transport, age: 2)
        let second = try await send(20_000, with: phones)
        let secondArrived = try await wait(40, for: second, in: phones)
        XCTAssertTrue(secondArrived)
    }

    private final class Log: @unchecked Sendable {
        private let lock = NSLock()
        private var kept: [String] = []
        func add(_ line: String) { lock.withLock { kept.append(line) } }
        func has(_ what: String, on wire: String) -> Bool {
            lock.withLock { kept.contains { $0.hasPrefix("[ROUTE]") && $0.contains(what) && $0.contains("on \(wire)") } }
        }
        func clear() { lock.withLock { kept.removeAll() } }
    }

    /// A long transfer leaves Bluetooth for Wi-Fi that turns out to be dead. Its
    /// old link is closed by then, and it goes back to Bluetooth, not to the
    /// mailbox (#380).
    func testATransferMovedToADeadConnectionComesBackBeforeTheMailbox() async throws {
        Stamps.stampAnnounces = false
        defer { Stamps.stampAnnounces = true }
        let phones = try await makePhones(slowPause: 50_000_000)
        await phones.far.1.registerPathRequestHandler()
        let log = Log()
        await phones.transport.setOnDiagnostic { log.add($0) }
        await phones.router.setOutboundPropagationNode(Data(repeating: 0xAB, count: 16))
        await phones.router.setPropagationFallback(true)
        await hear(on: "slow", phones.transport, age: 1)
        _ = try await send(1_000_000, with: phones)
        try await Task.sleep(nanoseconds: 3_000_000_000)
        XCTAssertTrue(log.has("direct send", on: "slow"))
        log.clear()
        phones.fast.isDead = true
        await hear(on: "fast", phones.transport, age: 2)

        let end = Date().addingTimeInterval(45)
        while Date() < end, !log.has("direct send", on: "slow") {
            await phones.router.processOutbound()
            let methods = await phones.router.pendingOutbound.map(\.method)
            XCTAssertFalse(methods.contains(.propagated))
            try await Task.sleep(nanoseconds: 200_000_000)
        }
        XCTAssertTrue(log.has("no answer", on: "fast"))
        XCTAssertTrue(log.has("direct send", on: "slow"))
    }
}
