//
//  TransportInboundSignalTests.swift
//  ReticulumSwiftTests
//
//  The delegate bridge must cache each packet with the radio figures of its
//  own reception, and hand a burst to the transport in the order it arrived.
//  It used to spawn a Task per packet and read the interface's "latest"
//  figures after the dedup awaits, so a burst was cached with later packets'
//  SNR and could reach the transport shuffled.
//

import XCTest
@testable import ReticulumSwift

final class TransportInboundSignalTests: XCTestCase {

    func testEachPacketIsCachedWithItsOwnSignalAndArrivesInOrder() async throws {
        let radio = FakeRadio()
        let transport = ReticulumTransport()
        let order = OrderLog()
        await transport.setOnDiagnostic { line in
            if line.hasPrefix("[RECV] ") { order.append(line) }
        }
        try await transport.addInterface(radio)
        let delegate = try XCTUnwrap(radio.delegate)

        let count = 250
        var hashes: [Data] = []
        var expectedOrder: [String] = []
        for i in 0..<count {
            var dest = Data(repeating: 0, count: 16)
            dest[0] = UInt8(i >> 8)
            dest[1] = UInt8(i & 0xff)
            let header = PacketHeader(headerType: .header1, hasContext: false, transportType: .broadcast,
                                      destinationType: .single, packetType: .data, hopCount: 0)
            let packet = Packet(header: header, destination: dest, context: 0x00, data: Data("p\(i)".utf8))
            hashes.append(packet.getFullHash())
            expectedOrder.append(dest.prefix(8).map { String(format: "%02x", $0) }.joined())

            // As RNodeInterface does: set this frame's figures, then deliver
            // it, synchronously, before the next frame is parsed.
            radio.set(rssi: -100 - Double(i), snr: Double(i))
            delegate.interface(id: radio.id, didReceivePacket: packet.encode())
        }

        // Wait for every packet to be processed.
        let deadline = Date().addingTimeInterval(10)
        while order.count < count, Date() < deadline {
            try await Task.sleep(nanoseconds: 10_000_000)
        }
        XCTAssertEqual(order.count, count, "not every packet reached the transport")

        var wrong = 0
        for (i, hash) in hashes.enumerated() {
            let stats = await transport.radioStats(forPacketHash: hash)
            if stats.snr != Double(i) || stats.rssi != -100 - Double(i) { wrong += 1 }
        }
        XCTAssertEqual(wrong, 0, "\(wrong) of \(count) packets cached with another packet's signal")

        let seen = order.lines.compactMap { line -> String? in
            line.split(separator: " ").first { $0.hasPrefix("dest=") }.map { String($0.dropFirst(5)) }
        }
        XCTAssertEqual(seen, expectedOrder, "packets reached the transport out of order")
    }
}

/// A radio whose figures are read synchronously, the way RNodeInterface's are.
private final class FakeRadio: NetworkInterface, @unchecked Sendable {
    let id = "fake-radio-\(UUID().uuidString)"
    let config = InterfaceConfig(id: "fake-radio", name: "Fake Radio", type: .tcp, enabled: true,
                                 mode: .full, host: "127.0.0.1", port: 0)
    var state: InterfaceState { .connected }

    private let lock = NSLock()
    private var rssi: Double?
    private var snr: Double?
    private var _delegate: InterfaceDelegate?

    var radioRssi: Double? { lock.withLock { rssi } }
    var radioSnr: Double? { lock.withLock { snr } }
    var radioQuality: Double? { nil }
    var delegate: InterfaceDelegate? { lock.withLock { _delegate } }

    func set(rssi: Double, snr: Double) {
        lock.withLock { self.rssi = rssi; self.snr = snr }
    }

    func connect() async throws {}
    func disconnect() async {}
    func send(_ data: Data) async throws {}
    func setDelegate(_ delegate: InterfaceDelegate) async { lock.withLock { _delegate = delegate } }
}

private final class OrderLog: @unchecked Sendable {
    private let lock = NSLock()
    private var _lines: [String] = []
    func append(_ line: String) { lock.withLock { _lines.append(line) } }
    var lines: [String] { lock.withLock { _lines } }
    var count: Int { lock.withLock { _lines.count } }
}
