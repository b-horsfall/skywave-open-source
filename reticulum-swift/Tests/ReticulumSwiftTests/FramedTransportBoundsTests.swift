//
//  FramedTransportBoundsTests.swift
//  ReticulumSwiftTests
//
//  Three things a peer or a caller could grow without limit: the receive
//  buffer behind HDLC framing, a Resource's metadata, and the table of
//  private-network signing seeds.
//

import XCTest
import CryptoKit
@testable import ReticulumSwift

final class FramedTransportBoundsTests: XCTestCase {

    private func makeFramed(hardwareMTU: Int = 262144) -> (MockTransport, FramedTransport, () -> [Data]) {
        let mock = MockTransport()
        let framed = FramedTransport(transport: mock, hardwareMTU: hardwareMTU)
        let box = FrameBox()
        framed.onDataReceived = { box.frames.append($0) }
        return (mock, framed, { box.frames })
    }

    private final class FrameBox { var frames: [Data] = [] }

    /// What `FramedTransport` is holding, read from the object itself.
    private func buffered(_ framed: FramedTransport) -> Int {
        let buffer = Mirror(reflecting: framed).children.first { $0.label == "receiveBuffer" }?.value as? Data
        return buffer?.count ?? -1
    }

    // MARK: - The receive buffer (TCPInterface.py:408, I2PInterface.py:661)

    /// An opening flag and then megabytes with no closing flag: the buffer
    /// stops growing, and the next real frame still arrives.
    func testAFrameThatNeverClosesStaysBounded() {
        let (mock, framed, frames) = makeFramed(hardwareMTU: 1064)
        mock.simulateReceive(Data([HDLC.FLAG]))
        let chunk = Data(repeating: 0x41, count: 4096)
        var peak = 0
        for _ in 0..<1024 {           // 4 MB
            mock.simulateReceive(chunk)
            peak = max(peak, buffered(framed))
        }
        XCTAssertLessThanOrEqual(peak, framed.maxBufferedBytes + chunk.count)
        XCTAssertLessThanOrEqual(buffered(framed), framed.maxBufferedBytes)
        XCTAssertTrue(frames().isEmpty)

        // The runaway frame finally closes; the one after it is delivered.
        mock.simulateReceive(Data([HDLC.FLAG]) + HDLC.frame(Data("after".utf8)))
        XCTAssertEqual(frames(), [Data("after".utf8)])
    }

    /// The same with no flag at all, which is not a frame that began.
    func testBytesWithNoFlagStayBoundedAndTheNextFrameArrives() {
        let (mock, framed, frames) = makeFramed(hardwareMTU: 1064)
        for _ in 0..<1024 { mock.simulateReceive(Data(repeating: 0x41, count: 4096)) }
        XCTAssertLessThanOrEqual(buffered(framed), framed.maxBufferedBytes)
        mock.simulateReceive(HDLC.frame(Data("after".utf8)))
        XCTAssertEqual(frames(), [Data("after".utf8)])
    }

    /// The largest frame TCP carries, made entirely of bytes that double
    /// when escaped, arriving in pieces.
    func testTheLargestFrameStillPassesInPieces() {
        let (mock, framed, frames) = makeFramed()
        let payload = Data(repeating: HDLC.FLAG, count: 262144)
        let wire = HDLC.frame(payload)
        XCTAssertEqual(wire.count, 262144 * 2 + 2)
        var offset = 0
        while offset < wire.count {
            let end = min(offset + 65536, wire.count)
            mock.simulateReceive(wire.subdata(in: offset..<end))
            offset = end
        }
        XCTAssertEqual(frames().count, 1)
        XCTAssertEqual(frames().first, payload)
        // The closing flag, kept as the next frame's opening flag.
        XCTAssertEqual(buffered(framed), 1)
    }

    // MARK: - A closing flag opens the next frame (TCPInterface.py:392-404)

    private let a = Data("first".utf8), b = Data("second".utf8), c = Data("third".utf8)

    /// One flag between frames, which Python reads and some senders write.
    func testBackToBackFramesSharingAFlagAllArrive() {
        var buffer = Data([HDLC.FLAG]) + HDLC.escape(a) + Data([HDLC.FLAG])
            + HDLC.escape(b) + Data([HDLC.FLAG]) + HDLC.escape(c) + Data([HDLC.FLAG])
        XCTAssertEqual(HDLC.extractFrames(from: &buffer), [a, b, c])
        XCTAssertEqual(buffer, Data([HDLC.FLAG]))
    }

    /// A stream joined part way through a frame: the tail is not a frame,
    /// and everything after it is. Consuming the closing flag left the reader
    /// one flag out of step for good, delivering nothing.
    func testAStreamThatBeginsMidFrameFallsIntoStep() {
        var buffer = Data("tail of a frame".utf8) + Data([HDLC.FLAG]) + HDLC.frame(a) + HDLC.frame(b)
        XCTAssertEqual(HDLC.extractFrames(from: &buffer), [a, b])
        // And stays in step for what arrives later.
        buffer.append(HDLC.frame(c))
        XCTAssertEqual(HDLC.extractFrames(from: &buffer), [c])
    }

    /// The same through the transport, a few bytes at a time, with a
    /// keepalive (an empty frame) in the middle.
    func testAMidFrameStartRecoversThroughTheTransport() {
        let (mock, framed, frames) = makeFramed()
        let wire = Data("tail".utf8) + Data([HDLC.FLAG]) + HDLC.frame(a)
            + Data([HDLC.FLAG, HDLC.FLAG]) + HDLC.frame(b) + HDLC.frame(c)
        var offset = 0
        while offset < wire.count {
            let end = min(offset + 3, wire.count)
            mock.simulateReceive(wire.subdata(in: offset..<end))
            offset = end
        }
        XCTAssertEqual(frames(), [a, b, c])
        XCTAssertEqual(buffered(framed), 1)
    }

    /// Frames as Python and this port write them, a flag at each end, are
    /// read as before, whole or split anywhere.
    func testFramesWithAFlagAtEachEndAreUnchanged() {
        let odd = Data([HDLC.FLAG, HDLC.ESC, 0x00])
        let wire = HDLC.frame(a) + HDLC.frame(odd) + HDLC.frame(c)
        for cut in 0...wire.count {
            var buffer = Data(wire.prefix(cut))
            var got = HDLC.extractFrames(from: &buffer)
            buffer.append(wire.dropFirst(cut))
            got += HDLC.extractFrames(from: &buffer)
            XCTAssertEqual(got, [a, odd, c], "cut at \(cut)")
        }
    }

    /// Many whole frames in one read add up to far more than the limit and
    /// all arrive: the limit is on what is left waiting, not on a read.
    func testBackToBackFramesPastTheLimitAllArrive() {
        let (mock, framed, frames) = makeFramed(hardwareMTU: 1064)
        let one = Data(repeating: 0x42, count: 1000)
        var wire = Data()
        for _ in 0..<50 { wire.append(HDLC.frame(one)) }
        XCTAssertGreaterThan(wire.count, framed.maxBufferedBytes)
        // Whole, then again split mid-frame.
        mock.simulateReceive(wire)
        mock.simulateReceive(wire.prefix(1500))
        mock.simulateReceive(wire.dropFirst(1500))
        XCTAssertEqual(frames().count, 100)
        XCTAssertTrue(frames().allSatisfy { $0 == one })
    }

    func testI2PUsesItsOwnHardwareMTU() {
        let (_, framed, _) = makeFramed(hardwareMTU: 1064)
        XCTAssertEqual(framed.maxBufferedBytes, 4256)
        XCTAssertEqual(FramedTransport(transport: MockTransport()).maxBufferedBytes, 1_048_576)
    }

    // MARK: - Resource metadata

    /// Metadata whose prefix fills a whole segment cannot be received
    /// (Resource.py:711 reads it from the first segment), so it is refused.
    func testMetadataThatFillsASegmentIsRefused() async throws {
        let identity = Identity()
        let dest = Destination(identity: identity, appName: "test", aspects: ["metadata-bound"])
        var requestData = Data()
        requestData.append(Curve25519.KeyAgreement.PrivateKey().publicKey.rawRepresentation)
        requestData.append(Curve25519.Signing.PrivateKey().publicKey.rawRepresentation)
        requestData.append(IncomingLinkRequest.encodeSignaling(mtu: 500, mode: LinkConstants.MODE_DEFAULT))
        let header = PacketHeader(headerType: .header1, hasContext: false, transportType: .broadcast,
                                  destinationType: .single, packetType: .linkRequest, hopCount: 0)
        let packet = Packet(header: header, destination: dest.hash, context: 0x00, data: requestData)
        let link = Link(incomingRequest: try IncomingLinkRequest(data: requestData, packet: packet),
                        destination: dest, identity: identity)
        await link._setStateForTesting(.active)

        // Three bytes of length ahead of it bring the prefix to exactly a segment.
        let packed = Data(count: ResourceConstants.MAX_EFFICIENT_SIZE - 3)
        do {
            _ = try await link.sendResource(data: Data([1, 2, 3]), metadata: packed)
            XCTFail("oversized metadata was accepted")
        } catch let ResourceError.transferFailed(reason) {
            XCTAssertEqual(reason, "Resource metadata is too large to send")
        }
    }

    // MARK: - Private-network signing seeds

    func testRemovingAConnectionForgetsItsSigningSeed() async throws {
        let transport = ReticulumTransport()
        for n in 0..<5 {
            let config = InterfaceConfig(id: "inbound-\(n)", name: "Inbound", type: .tcp, enabled: true,
                                         mode: .full, host: "127.0.0.1", port: 0,
                                         ifacSize: 16, ifacKey: Data(repeating: UInt8(n), count: 64))
            try await transport.addInterface(MockIFACInterface(config: config))
            let held = await transport.ifacSigningSeeds.count
            XCTAssertEqual(held, 1)
            await transport.removeInterface(id: config.id)
        }
        let left = await transport.ifacSigningSeeds
        XCTAssertTrue(left.isEmpty, "\(left.keys.sorted())")
    }
}
