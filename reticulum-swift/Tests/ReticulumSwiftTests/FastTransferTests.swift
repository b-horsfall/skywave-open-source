// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  FastTransferTests.swift
//  ReticulumSwiftTests
//
//  What keeps a fast link full during a large transfer, and what notices when
//  part of it goes missing.
//

import XCTest
@testable import ReticulumSwift

final class FastTransferTests: XCTestCase {

    private func random(_ count: Int) -> Data {
        var generator = SystemRandomNumberGenerator()
        return Data((0..<count).map { _ in UInt8.random(in: 0...255, using: &generator) })
    }

    // MARK: - Window

    private let fast = ResourceConstants.RATE_FAST

    func testTheWindowDoublesWhileThatMakesItFaster() {
        let window = ResourceWindow()
        XCTAssertEqual(window.currentWindow, 4)
        window.onRoundCompleted(transferRate: fast * 2)
        XCTAssertEqual(window.currentWindow, 8)
        XCTAssertFalse(window.isFast)
        window.onRoundCompleted(transferRate: fast * 4)
        XCTAssertEqual(window.currentWindow, 10, "the ceiling still stood")
        XCTAssertTrue(window.isFast)
        window.onRoundCompleted(transferRate: fast * 8)
        XCTAssertEqual(window.currentWindow, 20)
        window.onRoundCompleted(transferRate: fast * 8)
        XCTAssertEqual(window.currentWindow, 21, "no faster, so one at a time")
        for _ in 0..<9 { window.onRoundCompleted(transferRate: fast * 800) }
        XCTAssertLessThanOrEqual(window.currentWindow, ResourceConstants.WINDOW_MAX_FAST)
    }

    /// A radio's rounds never double the window or start to overlap.
    func testASlowLinkGrowsOnePartAtATime() {
        let window = ResourceWindow()
        for expected in 5...10 {
            window.onRoundCompleted(transferRate: fast / 2)
            XCTAssertEqual(window.currentWindow, expected)
        }
        window.onRoundCompleted(transferRate: fast / 2)
        XCTAssertEqual(window.currentWindow, 10)
        XCTAssertFalse(window.isFast)
    }

    func testTheNextTransferStartsWhereTheLastLeftOff() {
        let first = ResourceWindow(), second = ResourceWindow()
        for step in 1...6 { first.onRoundCompleted(transferRate: fast * pow(2, Double(step))) }
        second.adopt(first.learned)
        XCTAssertEqual(second.currentWindow, first.currentWindow)
        XCTAssertGreaterThan(second.currentWindow, 10)
        XCTAssertTrue(second.isFast)

        second.onLinkStalled()
        XCTAssertFalse(second.isFast)
        XCTAssertLessThanOrEqual(second.currentWindow, ResourceConstants.WINDOW_MAX_SLOW)
    }

    // MARK: - Lost packets

    /// The deadline is worked out from the measured rate, and the rate used to
    /// be measured up to now. So it fell for as long as nothing came, the
    /// deadline moved away as the clock ran, and nothing was asked for again.
    func testAPartLostEarlyIsAskedForAgain() async throws {
        let randomHash = Data([1, 2, 3, 4])
        let parts = (0..<4).map { Data(repeating: UInt8($0), count: 400) }
        let resource = Resource(advertisement: ResourceAdvertisement(
            transferSize: 1600, dataSize: 1596, numParts: 4, hash: Data(count: 32), randomHash: randomHash,
            originalHash: Data(count: 32), segmentIndex: 1, totalSegments: 1, requestId: nil,
            flags: ResourceFlags(encrypted: false, compressed: false, split: false),
            hashmapChunk: parts.reduce(into: Data()) { $0 += ResourceHashmap.partHash($1, randomHash: randomHash) }),
            link: Link(destination: Destination(identity: Identity(), appName: "test", aspects: ["lost"]),
                       identity: Identity()))
        await resource.setSendCallback { _ in }
        try await resource.accept()
        for part in parts.prefix(3) { _ = try await resource.handlePartPacket(part) }

        try await Task.sleep(nanoseconds: 1_000_000_000)
        let outcome = await resource.watchdogTick(rtt: 0.01)
        XCTAssertEqual(outcome, .retried)
    }

    private actor Counter {
        private(set) var counts: [UInt8: Int] = [:]
        func add(_ context: UInt8) -> Int {
            counts[context, default: 0] += 1
            return counts[context]!
        }
    }

    /// Every kind of packet goes missing now and then.
    func testALargeFileArrivesOverALossyLink() async throws {
        let seen = Counter()
        let wire: TransferPair.Wire = { context, _ in
            let count = await seen.add(context)
            switch context {
            case ResourcePacketContext.resource: return count % 60 != 7
            case ResourcePacketContext.resourceRequest: return count % 20 != 9
            default: return count % 5 != 2
            }
        }
        let pair = try await TransferPair(toReceiver: wire, toSender: wire)
        defer { pair.stop() }
        let payload = random(ResourceConstants.MAX_EFFICIENT_SIZE + 400_000)
        let received = try await pair.send(payload)
        XCTAssertEqual(received, payload)
    }

    // MARK: - Segments

    /// What went out: the size of each segment advertised, and the parts.
    private actor Sent {
        private(set) var segmentSizes: [Int] = []
        private(set) var parts: Set<Data> = []
        func add(_ context: UInt8, _ data: Data) {
            if context == ResourcePacketContext.resource { parts.insert(data) }
            if context == ResourcePacketContext.resourceAdvertisement,
               let advertisement = try? ResourceAdvertisement.unpack(data) { segmentSizes.append(advertisement.numParts) }
        }
    }

    /// The next segment is on its way before this one is proven, and still
    /// can't finish first: a Python receiver appends them as they finish.
    func testTheNextSegmentIsSentEarlyButFinishesInOrder() async throws {
        let sent = Sent(), proofs = Counter()
        let size = ResourceConstants.MAX_EFFICIENT_SIZE
        let pair = try await TransferPair(toReceiver: { context, data in
            await sent.add(context, data)
            return true
        }, toSender: { context, _ in
            guard context == ResourcePacketContext.resourceProof, await proofs.add(context) == 1 else { return true }
            // Hold the first proof back. The link sends on meanwhile.
            try? await Task.sleep(nanoseconds: 700_000_000)
            let sizes = await sent.segmentSizes, parts = await sent.parts.count
            XCTAssertGreaterThanOrEqual(sizes.count, 2, "advertised early")
            XCTAssertGreaterThan(parts, sizes.first ?? 0, "and sent early")
            XCTAssertLessThanOrEqual(parts, sizes.reduce(0, +) - (sizes.count - 1), "but not their last parts")
            return true
        })
        defer { pair.stop() }

        let payload = random(size * 2 + 300_000)
        let received = try await pair.send(payload)
        XCTAssertEqual(received, payload)
        let count = await proofs.counts[ResourcePacketContext.resourceProof]
        // Or more: the sender asks again for the one held back.
        XCTAssertGreaterThanOrEqual(count ?? 0, 3)
    }

    // MARK: - Framing

    func testFramesSurviveAnyBytesInAnyPieces() throws {
        var packets = (0..<40).map { random($0 * 37) }
        packets.append(Data(repeating: HDLC.FLAG, count: 50))
        packets.append(Data(repeating: HDLC.ESC, count: 50))
        packets.append(Data((0...255).map { UInt8($0) }).dropFirst(100))
        let stream = packets.reduce(into: Data()) { $0 += HDLC.frame($1) }

        for piece in [1, 7, 1000, stream.count] {
            var buffer = Data(), frames: [Data] = []
            for start in stride(from: 0, to: stream.count, by: piece) {
                buffer.append(stream[start..<min(start + piece, stream.count)])
                frames += HDLC.extractFrames(from: &buffer)
            }
            XCTAssertEqual(frames, packets.filter { !$0.isEmpty })
            XCTAssertEqual(buffer, Data([HDLC.FLAG]))
        }
    }

    func testEscapingMatchesPython() throws {
        let plain = Data([0x01, 0x7E, 0x7D, 0x5E, 0x7E])
        // data.replace(ESC, ESC+0x5D).replace(FLAG, ESC+0x5E)
        let escaped = Data([0x01, 0x7D, 0x5E, 0x7D, 0x5D, 0x5E, 0x7D, 0x5E])
        XCTAssertEqual(HDLC.escape(plain), escaped)
        XCTAssertEqual(HDLC.frame(plain), Data([0x7E]) + escaped + Data([0x7E]))
        XCTAssertEqual(try HDLC.unescape(escaped), plain)
        XCTAssertEqual(try HDLC.unescape(Data()), Data())
        XCTAssertThrowsError(try HDLC.unescape(Data([0x01, 0x7D])))
    }

    // MARK: - Wi-Fi

    func testADatagramFitsWhatTheSystemWillSend() {
        // Darwin's net.inet.udp.maxdgram, with room for an access code.
        XCTAssertLessThanOrEqual(AutoInterfaceConstants.hwMTU + 64, 9216)
        XCTAssertTrue(UDPSocketHelper.isQueueFull(ENOBUFS))
        XCTAssertTrue(UDPSocketHelper.isQueueFull(EAGAIN))
        XCTAssertFalse(UDPSocketHelper.isQueueFull(EHOSTUNREACH))
    }
}
