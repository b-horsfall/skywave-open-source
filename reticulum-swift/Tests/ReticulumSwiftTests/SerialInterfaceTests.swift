#if canImport(Darwin)
import Darwin
import XCTest
@testable import ReticulumSwift

/// The framing of `SerialInterface.py`, checked against bytes written out by
/// hand from its `HDLC` class and read loop rather than against this port's
/// own encoder.
final class SerialDeframerTests: XCTestCase {

    func testAFrameIsFlagEscapedPacketFlag() {
        // HDLC.FLAG 0x7E, HDLC.ESC 0x7D, HDLC.ESC_MASK 0x20:
        // 0x7E -> 7D 5E, 0x7D -> 7D 5D.
        XCTAssertEqual(HDLC.frame(Data([0x01, 0x7E, 0x02, 0x7D, 0x03])),
                       Data([0x7E, 0x01, 0x7D, 0x5E, 0x02, 0x7D, 0x5D, 0x03, 0x7E]))
    }

    func testEscapesAreUndoneOnReceive() {
        var deframer = SerialDeframer()
        let packets = deframer.feed(Data([0x7E, 0x01, 0x7D, 0x5E, 0x02, 0x7D, 0x5D, 0x03, 0x7E]), now: 0)
        XCTAssertEqual(packets, [Data([0x01, 0x7E, 0x02, 0x7D, 0x03])])
    }

    func testAFrameSplitAcrossReadsIsOnePacket() {
        var deframer = SerialDeframer()
        XCTAssertEqual(deframer.feed(Data([0x7E, 0x0A, 0x7D]), now: 0), [])
        XCTAssertEqual(deframer.feed(Data([0x5E, 0x0B]), now: 0.05), [])
        XCTAssertEqual(deframer.feed(Data([0x7E]), now: 0.09), [Data([0x0A, 0x7E, 0x0B])])
    }

    func testBackToBackFramesEachNeedTheirOwnFlags() {
        var deframer = SerialDeframer()
        XCTAssertEqual(deframer.feed(Data([0x7E, 0x01, 0x7E, 0x7E, 0x02, 0x7E]), now: 0),
                       [Data([0x01]), Data([0x02])])
        // The reference's closing flag does not open the next frame, so a
        // single shared flag loses the second packet.
        var shared = SerialDeframer()
        XCTAssertEqual(shared.feed(Data([0x7E, 0x01, 0x7E, 0x02, 0x7E]), now: 0), [Data([0x01])])
    }

    func testBytesOutsideAFrameAndEmptyFramesAreIgnored() {
        var deframer = SerialDeframer()
        XCTAssertEqual(deframer.feed(Data([0x55, 0xAA, 0x7E, 0x7E, 0x7E, 0x09, 0x7E]), now: 0), [Data([0x09])])
    }

    /// `self.timeout = 100`: a frame left unfinished for more than 100 ms is
    /// thrown away, and one that pauses for less is kept.
    func testAnUnfinishedFrameIsDroppedAfterTheTimeout() {
        var slow = SerialDeframer()
        XCTAssertEqual(slow.feed(Data([0x7E, 0x01, 0x02]), now: 10), [])
        XCTAssertEqual(slow.feed(Data([0x03, 0x7E]), now: 10.101), [])
        XCTAssertEqual(slow.feed(Data([0x7E, 0x04, 0x7E]), now: 10.102), [Data([0x04])])

        var quick = SerialDeframer()
        XCTAssertEqual(quick.feed(Data([0x7E, 0x01, 0x02]), now: 10), [])
        XCTAssertEqual(quick.feed(Data([0x03, 0x7E]), now: 10.099), [Data([0x01, 0x02, 0x03])])
    }

    /// `len(data_buffer) < self.HW_MTU`, with HW_MTU 564: the 565th byte and
    /// everything after it is dropped, and the frame still ends at its flag.
    func testAFrameIsCappedAtTheHardwareMTU() {
        var deframer = SerialDeframer()
        let packets = deframer.feed(Data([0x7E]) + Data(repeating: 0x11, count: 600) + Data([0x7E]), now: 0)
        XCTAssertEqual(packets.map(\.count), [564])
    }
}

/// The interface on a pseudo-terminal, with the test holding the other end.
final class SerialInterfaceTests: XCTestCase {

    private final class Sink: InterfaceDelegate, @unchecked Sendable {
        var packets: [Data] = []
        var states: [InterfaceState] = []
        var onPacket: (() -> Void)?
        var onState: ((InterfaceState) -> Void)?
        func interface(id: String, didChangeState state: InterfaceState) { states.append(state); onState?(state) }
        func interface(id: String, didFailWithError error: Error) {}
        func interface(id: String, didReceivePacket data: Data) { packets.append(data); onPacket?() }
    }

    private var master: Int32 = -1
    private var slavePath = ""

    override func setUpWithError() throws {
        var slave: Int32 = -1
        var name = [CChar](repeating: 0, count: 256)
        guard openpty(&master, &slave, &name, nil, nil) == 0 else { throw XCTSkip("no pseudo-terminal available") }
        slavePath = String(cString: name)
        close(slave)
    }

    override func tearDown() {
        if master >= 0 { close(master) }
    }

    private func config(_ path: String) -> InterfaceConfig {
        InterfaceConfig(id: "serial", name: "Serial", type: .serial, enabled: true, mode: .full, host: path, port: 0)
    }

    func testPacketsCrossFramedInBothDirections() async throws {
        let interface = try SerialInterface(config: config(slavePath))
        let sink = Sink()
        let got = expectation(description: "packet in")
        sink.onPacket = { got.fulfill() }
        await interface.setDelegate(sink)
        try await interface.connect()

        try await interface.send(Data([0x10, 0x7E, 0x20]))
        var buffer = [UInt8](repeating: 0, count: 64)
        let count = read(master, &buffer, buffer.count)
        XCTAssertEqual(Data(buffer[0 ..< max(count, 0)]), Data([0x7E, 0x10, 0x7D, 0x5E, 0x20, 0x7E]))

        let inbound: [UInt8] = [0x7E, 0x30, 0x7D, 0x5D, 0x40, 0x7E]
        _ = write(master, inbound, inbound.count)
        await fulfillment(of: [got], timeout: 2)
        XCTAssertEqual(sink.packets, [Data([0x30, 0x7D, 0x40])])
        await interface.disconnect()
    }

    /// The character format reaches the port: 7 data bits, even parity, two
    /// stop bits at 19200, read back from the terminal itself.
    func testSpeedAndCharacterFormatAreApplied() async throws {
        let interface = try SerialInterface(config: config(slavePath), speed: 19200, dataBits: 7, parity: .even, stopBits: 2)
        try await interface.connect()
        var settings = termios()
        XCTAssertEqual(tcgetattr(master, &settings), 0)
        XCTAssertEqual(settings.c_cflag & tcflag_t(CSIZE), tcflag_t(CS7))
        XCTAssertEqual(settings.c_cflag & tcflag_t(PARENB | PARODD), tcflag_t(PARENB))
        XCTAssertEqual(settings.c_cflag & tcflag_t(CSTOPB), tcflag_t(CSTOPB))
        XCTAssertEqual(cfgetospeed(&settings), 19200)
        await interface.disconnect()
    }

    func testFormatFlags() {
        XCTAssertEqual(SerialTransport.formatFlags(dataBits: 8, parity: .none, stopBits: 1), tcflag_t(CS8))
        XCTAssertEqual(SerialTransport.formatFlags(dataBits: 5, parity: .odd, stopBits: 1), tcflag_t(CS5 | PARENB | PARODD))
        XCTAssertEqual(SerialTransport.formatFlags(dataBits: 6, parity: .even, stopBits: 2), tcflag_t(CS6 | PARENB | CSTOPB))
    }

    func testAMissingPortFailsWithTheReason() async throws {
        let interface = try SerialInterface(config: config("/dev/cu.skywave-no-such-port"))
        do {
            try await interface.connect()
            XCTFail("opened a port that does not exist")
        } catch let InterfaceError.connectionFailed(reason) {
            XCTAssertTrue(reason.contains("No such file"), reason)
        }
        let state = await interface.state
        XCTAssertEqual(state, .disconnected)
    }

    func testConfigurationIsValidated() {
        XCTAssertThrowsError(try SerialInterface(config: config("")))
        XCTAssertThrowsError(try SerialInterface(config: config("/dev/cu.x"), speed: 0))
        XCTAssertThrowsError(try SerialInterface(config: config("/dev/cu.x"), dataBits: 9))
        XCTAssertThrowsError(try SerialInterface(config: config("/dev/cu.x"), dataBits: 4))
        XCTAssertThrowsError(try SerialInterface(config: config("/dev/cu.x"), stopBits: 3))
        XCTAssertThrowsError(try SerialInterface(
            config: InterfaceConfig(id: "x", name: "x", type: .tcp, enabled: true, mode: .full, host: "/dev/cu.x", port: 0)))
    }

    /// A transport that opens only when told to.
    private final class HeldTransport: Transport, @unchecked Sendable {
        var state: TransportState = .disconnected
        var onStateChange: ((TransportState) -> Void)?
        var onDataReceived: ((Data) -> Void)?
        func connect() {}
        func open() { state = .connected; onStateChange?(.connected) }
        func send(_ data: Data, completion: ((Error?) -> Void)?) { completion?(nil) }
        func disconnect() { state = .disconnected }
    }

    private final class Made: @unchecked Sendable {
        private let lock = NSLock()
        private var transports: [HeldTransport] = []
        func next() -> HeldTransport {
            lock.lock(); defer { lock.unlock() }
            transports.append(HeldTransport())
            return transports.last!
        }
        var all: [HeldTransport] { lock.lock(); defer { lock.unlock() }; return transports }
    }

    /// Two readers on one port would split its bytes between them.
    func testASecondConnectWhileThePortOpensDoesNotOpenItAgain() async throws {
        let made = Made()
        let interface = try SerialInterface(config: config("/dev/cu.test"))
        await interface._setTransportForTesting { made.next() }
        async let first: Void = interface.connect()
        async let second: Void = interface.connect()
        try await Task.sleep(for: .milliseconds(150))
        XCTAssertEqual(made.all.count, 1)
        made.all.forEach { $0.open() }
        try await first
        try await second
        let state = await interface.state
        XCTAssertEqual(state, .connected)
        await interface.disconnect()
    }

    /// Disconnected during the half second before going online: stays offline.
    func testDisconnectingWhileGoingOnlineStaysDisconnected() async throws {
        let interface = try SerialInterface(config: config("/dev/cu.test"))
        await interface._setTransportForTesting { MockTransport() }
        let connecting = Task { try await interface.connect() }
        try await Task.sleep(for: .milliseconds(150))
        await interface.disconnect()
        try? await connecting.value
        let state = await interface.state
        XCTAssertEqual(state, .disconnected)
    }

    /// A port that goes away is retried, and the interface says so meanwhile.
    func testALostPortIsReportedAndRetried() async throws {
        let interface = try SerialInterface(config: config(slavePath))
        let sink = Sink()
        let dropped = expectation(description: "reported the drop")
        sink.onState = { if case .reconnecting = $0 { dropped.fulfill() } }
        await interface.setDelegate(sink)
        try await interface.connect()
        close(master)
        master = -1
        await fulfillment(of: [dropped], timeout: 3)
        let reason = await interface.lastErrorDescription
        XCTAssertNotNil(reason)
        await interface.disconnect()
    }
}
#endif
