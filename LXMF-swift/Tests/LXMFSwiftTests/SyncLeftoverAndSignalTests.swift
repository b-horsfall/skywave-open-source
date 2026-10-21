//
//  SyncLeftoverAndSignalTests.swift
//  LXMFSwiftTests
//
//  Two things the router knew and did not pass on: how many messages a sync
//  left on the node, and what the radio measured for a delivered packet.
//

import XCTest
@testable import LXMFSwift
import ReticulumSwift

/// A connection that takes readings, as an RNode does.
private actor RadioInterface: NetworkInterface {
    let id = "radio"
    let config = InterfaceConfig(id: "radio", name: "Radio", type: .tcp, enabled: true,
                                 mode: .full, host: "127.0.0.1", port: 0)
    nonisolated var state: InterfaceState { .connected }
    nonisolated var radioRssi: Double? { -91 }
    nonisolated var radioSnr: Double? { 7.5 }
    nonisolated var radioQuality: Double? { 0.8 }
    func connect() async throws {}
    func disconnect() async {}
    func send(_ data: Data) async throws {}
    func setDelegate(_ delegate: InterfaceDelegate) async {}
}

final class SyncLeftoverAndSignalTests: XCTestCase {

    // MARK: - M5

    func testWhatASyncLeavesBehindIsCounted() async throws {
        let path = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-leftover-\(UUID().uuidString).db").path
        addTeardownBlock { try? FileManager.default.removeItem(atPath: path) }
        let router = try await LXMRouter(identity: Identity(), databasePath: path)

        // Five offered, one already held, a limit of three per sync.
        let offered = (1 ... 5).map { Data(repeating: UInt8($0), count: 32) }
        await router.rememberDelivered(offered[1])
        await router.setSyncLimits(maxMessages: 3, transferLimitKB: 128)
        let lists = await router.syncLists(offered: offered)

        XCTAssertEqual(PropagationTransferState.left(offered: offered.count, held: lists.haves.count,
                                                     received: lists.wants.count), 1)
        // The node skipped one of the three as too large.
        XCTAssertEqual(PropagationTransferState.left(offered: offered.count, held: lists.haves.count,
                                                     received: 2), 2)
        XCTAssertEqual(PropagationTransferState.left(offered: 4, held: 1, received: 3), 0)
        XCTAssertEqual(PropagationTransferState().leftOnNode, 0)
    }

    // MARK: - L2

    func testADeliveredPacketCarriesWhatTheRadioMeasured() async throws {
        let path = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-signal-\(UUID().uuidString).db").path
        addTeardownBlock { try? FileManager.default.removeItem(atPath: path) }
        let me = Identity()
        let sender = Identity()
        let router = try await LXMRouter(identity: me, databasePath: path)
        await router.registerIdentity(sender)
        let myHash = Destination.hash(identity: me, appName: "lxmf", aspects: ["delivery"])

        var message = LXMessage(destinationHash: myHash, sourceIdentity: sender,
                                content: Data("how do you hear me".utf8), title: Data(),
                                fields: nil, desiredMethod: .opportunistic)
        let packed = try message.pack()

        // The packet as the transport saw it arrive on a radio.
        let header = PacketHeader(headerType: .header1, hasContext: false, hasIFAC: false,
                                  transportType: .broadcast, destinationType: .single,
                                  packetType: .data, hopCount: 0)
        let packet = Packet(header: header, destination: myHash, data: Data(packed.dropFirst(16)))
        let transport = ReticulumTransport(pathTable: PathTable())
        try await transport.addInterface(RadioInterface())
        // The figures travel with the packet, captured by the delegate bridge
        // at delivery; reading them off the interface here would be stale.
        await transport.receive(packet: packet, from: "radio",
                                signal: .init(rssi: -91, snr: 7.5, quality: 0.8))
        await router.setTransport(transport)

        // What the app is handed, which is what a signal report is built from.
        let heard = Listener(expecting: expectation(description: "both messages arrive"))
        await router.setDelegate(heard)
        await router.deliveryPacket(Data(packed.dropFirst(16)), packet)

        // A packet the transport took no reading for has none, not zeroes.
        var second = LXMessage(destinationHash: myHash, sourceIdentity: sender,
                               content: Data("and now".utf8), title: Data(),
                               fields: nil, desiredMethod: .opportunistic)
        let packedSecond = try second.pack()
        let unseen = Packet(header: header, destination: myHash, data: Data(packedSecond.dropFirst(16)))
        await router.deliveryPacket(Data(packedSecond.dropFirst(16)), unseen)

        await fulfillment(of: [heard.done], timeout: 30)
        let received = await heard.received
        let stored = try XCTUnwrap(received[message.hash])
        XCTAssertEqual(stored.rssi, -91)
        XCTAssertEqual(stored.snr, 7.5)
        XCTAssertEqual(stored.q, 0.8)
        let plain = try XCTUnwrap(received[second.hash])
        XCTAssertNil(plain.rssi)
        XCTAssertNil(plain.snr)
        XCTAssertNil(plain.q)
    }
}

@MainActor
private final class Listener: LXMRouterDelegate {
    var received: [Data: LXMessage] = [:]
    nonisolated let done: XCTestExpectation

    nonisolated init(expecting done: XCTestExpectation) {
        self.done = done
        done.expectedFulfillmentCount = 2
    }

    func router(_ router: LXMRouter, didReceiveMessage message: LXMessage) {
        received[message.hash] = message
        done.fulfill()
    }
}
