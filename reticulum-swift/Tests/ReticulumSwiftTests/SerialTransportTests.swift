#if canImport(Darwin)
import Darwin
import XCTest
@testable import ReticulumSwift

/// The serial transport against a pseudo-terminal: a real device node with a
/// real line discipline, and the test holding the other end of the cable.
final class SerialTransportTests: XCTestCase {

    private var master: Int32 = -1
    private var slavePath = ""

    override func setUpWithError() throws {
        var slave: Int32 = -1
        var name = [CChar](repeating: 0, count: 256)
        guard openpty(&master, &slave, &name, nil, nil) == 0 else {
            throw XCTSkip("no pseudo-terminal available")
        }
        slavePath = String(cString: name)
        close(slave)
    }

    override func tearDown() {
        if master >= 0 { close(master) }
    }

    private func connected() throws -> SerialTransport {
        let transport = SerialTransport(path: slavePath)
        let up = expectation(description: "connected")
        transport.onStateChange = { if $0 == .connected { up.fulfill() } }
        transport.connect()
        wait(for: [up], timeout: 2)
        return transport
    }

    /// Every byte value, both ways, unchanged. 0x0D, 0x0A, 0x11, 0x13 and 0x03
    /// are the ones a cooked terminal rewrites or eats, and 0xC0 / 0xDB are
    /// KISS's own.
    func testBytesCrossUnchangedInBothDirections() throws {
        let transport = try connected()
        let everything = Data((0 ... 255).map { UInt8($0) })

        let received = expectation(description: "received")
        var inbound = Data()
        transport.onDataReceived = { chunk in
            inbound.append(chunk)
            if inbound.count >= everything.count { received.fulfill() }
        }
        everything.withUnsafeBytes { _ = write(master, $0.baseAddress, $0.count) }
        wait(for: [received], timeout: 2)
        XCTAssertEqual(inbound, everything)

        let sent = expectation(description: "sent")
        transport.send(everything) { error in
            XCTAssertNil(error)
            sent.fulfill()
        }
        wait(for: [sent], timeout: 2)
        var outbound = [UInt8](repeating: 0, count: 512)
        var total = 0
        while total < everything.count {
            let count = read(master, &outbound[total], outbound.count - total)
            guard count > 0 else { break }
            total += count
        }
        XCTAssertEqual(Data(outbound[0 ..< total]), everything)
    }

    func testAMissingPortFailsRatherThanHangs() {
        let transport = SerialTransport(path: "/dev/cu.skywave-no-such-port")
        let failed = expectation(description: "failed")
        transport.onStateChange = { if case .failed = $0 { failed.fulfill() } }
        transport.connect()
        wait(for: [failed], timeout: 2)
    }

    func testUnpluggingIsReportedAsAFailure() throws {
        let transport = try connected()
        let failed = expectation(description: "failed")
        transport.onStateChange = { if case .failed = $0 { failed.fulfill() } }
        close(master)
        master = -1
        wait(for: [failed], timeout: 2)
    }

    /// Nobody reads the far end, so a large write fills the driver's buffer
    /// and waits. Bytes arriving meanwhile are still read promptly: a frame
    /// read late is a frame the 100 ms timeout discards.
    func testReadsAreNotHeldUpByAWaitingWrite() throws {
        let transport = try connected()
        let received = expectation(description: "read during the write")
        received.assertForOverFulfill = false
        transport.onDataReceived = { _ in received.fulfill() }
        let finished = expectation(description: "the write gave up")
        transport.send(Data(count: 1_000_000)) { _ in finished.fulfill() }
        usleep(100_000)
        let inbound: [UInt8] = [0x01, 0x02, 0x03]
        XCTAssertEqual(write(master, inbound, inbound.count), 3)
        wait(for: [received], timeout: 0.3)
        wait(for: [finished], timeout: 3)
    }
}
#endif
