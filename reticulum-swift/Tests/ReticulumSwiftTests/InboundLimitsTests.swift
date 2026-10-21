//
//  InboundLimitsTests.swift
//  ReticulumSwiftTests
//
//  What a stranger can make a node hold: a file read a segment at a time
//  rather than mapped, a ceiling on the responses going out on one link, and
//  a ceiling on the links one destination answers.
//

import XCTest
import CryptoKit
@testable import ReticulumSwift

final class InboundLimitsTests: XCTestCase {

    private var scratch: URL!

    override func setUp() {
        super.setUp()
        scratch = FileManager.default.temporaryDirectory
            .appendingPathComponent("inbound-limits-\(UUID().uuidString)")
        try? FileManager.default.createDirectory(at: scratch, withIntermediateDirectories: true)
    }

    override func tearDown() {
        try? FileManager.default.removeItem(at: scratch)
        super.tearDown()
    }

    /// Data that differs at every offset.
    private func pattern(_ count: Int) -> Data {
        var state: UInt32 = 0x9E3779B9
        return Data((0..<count).map { _ in
            state = state &* 1664525 &+ 1013904223
            return UInt8(truncatingIfNeeded: state >> 24)
        })
    }

    private func makeLink(to dest: Destination? = nil) throws -> Link {
        let identity = Identity()
        let dest = dest ?? Destination(identity: identity, appName: "test", aspects: ["limits"])
        var requestData = Data()
        requestData.append(Curve25519.KeyAgreement.PrivateKey().publicKey.rawRepresentation)
        requestData.append(Curve25519.Signing.PrivateKey().publicKey.rawRepresentation)
        requestData.append(IncomingLinkRequest.encodeSignaling(mtu: 500, mode: LinkConstants.MODE_DEFAULT))
        let header = PacketHeader(headerType: .header1, hasContext: false, transportType: .broadcast,
                                  destinationType: .single, packetType: .linkRequest, hopCount: 0)
        let packet = Packet(header: header, destination: dest.hash, context: 0x00, data: requestData)
        return Link(incomingRequest: try IncomingLinkRequest(data: requestData, packet: packet),
                    destination: dest, identity: identity)
    }

    // MARK: - The MTU an inbound link may ask for

    /// One link request for `dest` arriving on an interface of the given
    /// hardware MTU, asking for `asked`. Returns the MTU the responder link
    /// took and the signalling in the proof it sent back.
    private func answer(asking asked: UInt32, onHardwareMTU hwMtu: Int) async throws -> (link: Int, proof: UInt32) {
        let identity = Identity()
        let dest = Destination(identity: identity, appName: "test", aspects: ["limits"])
        let iface = SizedInterface(hwMtu: hwMtu)
        let transport = ReticulumTransport()
        try await transport.addInterface(iface)
        await transport.registerDestination(dest)
        let box = LinkBox()
        await transport.registerDestinationLinkCallback(for: dest.hash) { await box.set($0) }

        var requestData = Data()
        requestData.append(Curve25519.KeyAgreement.PrivateKey().publicKey.rawRepresentation)
        requestData.append(Curve25519.Signing.PrivateKey().publicKey.rawRepresentation)
        requestData.append(IncomingLinkRequest.encodeSignaling(mtu: asked, mode: LinkConstants.MODE_DEFAULT))
        let header = PacketHeader(headerType: .header1, hasContext: false, transportType: .broadcast,
                                  destinationType: .single, packetType: .linkRequest, hopCount: 0)
        await transport.receive(packet: Packet(header: header, destination: dest.hash, context: 0x00, data: requestData),
                                from: iface.id)

        let made = await box.link
        let sent = await iface.sent
        let link = try XCTUnwrap(made)
        let proof = try XCTUnwrap(sent.last)
        let linkMtu = await link.mtu
        return (linkMtu, IncomingLinkRequest.decodeSignaling(Data(proof.suffix(3))).mtu)
    }

    /// Python clamps a link request for a local destination to the receiving
    /// interface (Transport.inbound). A Backbone initiator asks for 1 MiB; a
    /// TCP interface carries 262144.
    func testAnInboundLinkCannotAskForMoreThanTheInterfaceCarries() async throws {
        let onTCP = try await answer(asking: 1_048_576, onHardwareMTU: 262_144)
        XCTAssertEqual(onTCP.link, 262_144)
        XCTAssertEqual(onTCP.proof, 262_144, "the proof must sign the clamped value")

        let onRadio = try await answer(asking: 262_144, onHardwareMTU: 508)
        XCTAssertEqual(onRadio.link, 508)
        XCTAssertEqual(onRadio.proof, 508)
    }

    func testAnInboundLinkWithinTheInterfaceIsUnchanged() async throws {
        let plain = try await answer(asking: 500, onHardwareMTU: 262_144)
        XCTAssertEqual(plain.link, 500)
        XCTAssertEqual(plain.proof, 500)

        let tcp = try await answer(asking: 262_144, onHardwareMTU: 262_144)
        XCTAssertEqual(tcp.link, 262_144)
        XCTAssertEqual(tcp.proof, 262_144)
    }

    func testClampingKeepsTheModeAndLeavesAnUnsignalledRequestAlone() {
        let keys = pattern(64)
        XCTAssertEqual(IncomingLinkRequest.clampingSignaling(in: keys, toHardwareMTU: 500), keys)
        let asked = keys + IncomingLinkRequest.encodeSignaling(mtu: 1_048_576, mode: 3)
        let clamped = IncomingLinkRequest.clampingSignaling(in: asked, toHardwareMTU: 262_144)
        XCTAssertEqual(clamped.prefix(64), keys)
        let (mtu, mode) = IncomingLinkRequest.decodeSignaling(Data(clamped.suffix(3)))
        XCTAssertEqual(mtu, 262_144)
        XCTAssertEqual(mode, 3)
    }

    // MARK: - A file as a payload

    func testAFilePayloadReadsTheRangeAsked() throws {
        let bytes = pattern(3 * 1024 * 1024 + 17)
        let url = scratch.appendingPathComponent("big.bin")
        try bytes.write(to: url)
        let payload = try XCTUnwrap(ResourcePayload.file(at: url))

        XCTAssertEqual(payload.count, bytes.count)
        for range in [0..<1, 1_048_575..<2_097_150, (bytes.count - 17)..<bytes.count, 5..<5] {
            XCTAssertEqual(try payload.read(range), bytes[range], "\(range)")
            XCTAssertEqual(try ResourcePayload.data(bytes).read(range), bytes[range], "\(range)")
        }
    }

    func testAFileThatChangedFailsTheReadAndNotTheProcess() throws {
        let url = scratch.appendingPathComponent("big.bin")
        try pattern(2 * 1024 * 1024).write(to: url)
        let payload = try XCTUnwrap(ResourcePayload.file(at: url))
        XCTAssertNoThrow(try payload.read(1_048_576..<1_048_600))

        // Cut short in place, as an editor or a copy over the top does.
        let handle = try FileHandle(forWritingTo: url)
        try handle.truncate(atOffset: 4096)
        try handle.close()
        XCTAssertThrowsError(try payload.read(1_048_576..<1_048_600)) {
            XCTAssertEqual($0 as? ResourceError, .sourceChanged)
        }
        // Even a part that is still there: the file is not the one offered.
        XCTAssertThrowsError(try payload.read(0..<16))

        // The same size again, written later.
        try pattern(2 * 1024 * 1024).write(to: url)
        try FileManager.default.setAttributes([.modificationDate: Date().addingTimeInterval(60)],
                                              ofItemAtPath: url.path)
        XCTAssertThrowsError(try payload.read(0..<16)) {
            XCTAssertEqual($0 as? ResourceError, .sourceChanged)
        }
    }

    /// A segment handed its own bytes is the segment cut from the whole
    /// payload, with and without metadata ahead of it.
    func testASegmentBuiltFromItsOwnBytesMatchesOneCutFromTheWhole() async throws {
        let link = try makeLink()
        let data = pattern(ResourceConstants.MAX_EFFICIENT_SIZE * 2 + 1234)
        let named = try Resource.metadataPrefix(
            packed: packMsgPack(.map([.string("name"): .binary(Data("big.bin".utf8))])))

        for prefix in [Data(), named] {
            let segments = Resource.segmentCount(forTotalSize: prefix.count + data.count)
            XCTAssertEqual(segments, 3)
            var rebuilt = Data()
            for index in 1...segments {
                let range = Resource.dataRange(ofSegment: index, dataCount: data.count, prefixSize: prefix.count)
                let lazy = Resource(segmentData: data[range], dataCount: data.count, link: link,
                                    segmentIndex: index, metadataPrefix: prefix)
                let whole = Resource(data: data, link: link, segmentIndex: index, metadataPrefix: prefix)
                let a = await lazy.segmentPlaintext
                let b = await whole.segmentPlaintext
                XCTAssertEqual(a, b, "segment \(index)")
                rebuilt.append(data[range])
            }
            XCTAssertEqual(rebuilt, data)
        }
    }

    // MARK: - Responses going out on one link

    private actor Counter {
        var count = 0
        func add() { count += 1 }
    }

    private func outbound(_ seed: UInt8, on link: Link) -> Resource {
        Resource(advertisement: ResourceAdvertisement(
            transferSize: 16, dataSize: 16, numParts: 1,
            hash: Data(repeating: seed, count: 32), randomHash: Data([1, 2, 3, 4]),
            originalHash: Data(repeating: seed, count: 32),
            segmentIndex: 1, totalSegments: 1, requestId: nil,
            flags: [.encrypted], hashmapChunk: Data(repeating: 0, count: 4)), link: link)
    }

    func testALinkWithFourResponsesGoingOutIgnoresFurtherRequests() async throws {
        let link = try makeLink()
        await link.forceActiveForTesting()
        let asked = Counter()
        // Answers nothing, so nothing has to be encrypted or sent.
        await link.destination.requestHandlers.registerAnswerer(path: "/page/a.mu", policy: .all) { _ in
            await asked.add()
            return nil
        }
        let request = packMsgPack(.array([
            .double(Date().timeIntervalSince1970),
            .binary(RequestHandlerRegistry.pathHash("/page/a.mu")),
            .null,
        ]))

        XCTAssertEqual(Link.maxOutboundResponses, 4)
        for seed in UInt8(1)...3 {
            await link.registerOutboundResourceForTesting(outbound(seed, on: link))
        }
        await link.handleIncomingRequest(requestID: Data(repeating: 1, count: 16), plaintext: request)
        var count = await asked.count
        XCTAssertEqual(count, 1, "three going out is still under the limit")

        await link.registerOutboundResourceForTesting(outbound(4, on: link))
        await link.handleIncomingRequest(requestID: Data(repeating: 2, count: 16), plaintext: request)
        count = await asked.count
        XCTAssertEqual(count, 1, "the handler ran with four responses still going out")
    }

    // MARK: - Links to one destination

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

    func testADestinationAtItsLinkLimitIgnoresFurtherLinkRequests() async throws {
        // Two transports joined by a real socket on loopback.
        let host = ReticulumTransport()
        let reader = ReticulumTransport()
        let port = UInt16.random(in: 40000...60000)
        let server = try TCPServerInterface(config: InterfaceConfig(
            id: "limits-server", name: "Server", type: .tcp, enabled: true, mode: .full,
            host: "0.0.0.0", port: port))
        server.onClientConnected = { peer in Task { try? await host.addInterface(peer) } }
        try server.start()
        defer { server.stop() }
        await eventually("listening") { server.state == .connected }
        try await reader.addInterface(try TCPInterface(config: InterfaceConfig(
            id: "limits-client", name: "Client", type: .tcp, enabled: true, mode: .full,
            host: "127.0.0.1", port: port)))
        await eventually("joined") { server.spawnedPeers.contains { $0.state == .connected } }

        let destination = Destination(identity: Identity(), appName: "test", aspects: ["limits"])
        destination.maxInboundLinks = 2
        await host.registerDestination(destination)
        try await host.send(packet: Announce(destination: destination, appData: nil, ratchet: nil).buildPacket())
        await eventually("the reader knows the way") { await reader.hasPath(for: destination.hash) }

        var links: [Link] = []
        for _ in 0..<2 {
            links.append(try await reader.initiateLink(to: destination, identity: Identity()))
        }
        for link in links {
            await eventually("a link inside the limit comes up") { await link.state.isEstablished }
        }

        let third = try await reader.initiateLink(to: destination, identity: Identity())
        try await Task.sleep(nanoseconds: 2_000_000_000)
        let established = await third.state.isEstablished
        XCTAssertFalse(established, "a third link was answered past a limit of two")
    }
}

/// An interface that records what it is asked to send and reports the
/// hardware MTU it was made with.
private actor SizedInterface: NetworkInterface {
    nonisolated let id = "sized-\(UUID().uuidString)"
    nonisolated let config: InterfaceConfig
    nonisolated let hwMtu: Int
    nonisolated var state: InterfaceState { .connected }
    private(set) var sent: [Data] = []

    init(hwMtu: Int) {
        self.hwMtu = hwMtu
        self.config = InterfaceConfig(id: "sized", name: "Sized", type: .tcp, enabled: true,
                                      mode: .full, host: "127.0.0.1", port: 0)
    }
    func connect() async throws {}
    func disconnect() async {}
    func send(_ data: Data) async throws { sent.append(data) }
    func setDelegate(_ delegate: InterfaceDelegate) async {}
}

private actor LinkBox {
    private(set) var link: Link?
    func set(_ link: Link) { self.link = link }
}
