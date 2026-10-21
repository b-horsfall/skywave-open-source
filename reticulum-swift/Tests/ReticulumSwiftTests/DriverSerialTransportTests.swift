#if os(iOS) || os(macOS)
import CDriverSerial
import XCTest
@testable import ReticulumSwift

/// The driver transport without the driver. There is no stand-in for a
/// DriverKit service the way a pseudo-terminal stands in for a serial port, so
/// what can be held to account here is the part that does not need one: how a
/// payload is cut up for the user client, and that a missing driver is a
/// prompt failure rather than a hang. Bytes actually crossing the pipe are
/// untested until there is an iPad with the driver on it.
final class DriverSerialTransportTests: XCTestCase {

    private let limit = Int(kDriverSerialMaxTransfer)

    /// The driver refuses a write over the limit, and refuses an empty one.
    func testAPayloadIsCutIntoWritesTheDriverAccepts() {
        for length in [0, 1, limit - 1, limit, limit + 1, 3 * limit, 3 * limit + 7] {
            let payload = Data((0 ..< length).map { UInt8(truncatingIfNeeded: $0 &* 31) })
            let chunks = DriverSerialTransport.chunks(of: payload)
            XCTAssertEqual(chunks.reduce(Data(), +), payload, "length \(length)")
            XCTAssertTrue(chunks.allSatisfy { !$0.isEmpty && $0.count <= limit }, "length \(length)")
            XCTAssertEqual(chunks.count, (length + limit - 1) / limit, "length \(length)")
        }
    }

    /// A slice's indices do not start at zero; a KISS frame handed down as a
    /// slice of a larger buffer must still go out whole and in order.
    func testASliceIsCutByItsOwnIndices() {
        let buffer = Data((0 ..< 3 * limit).map { UInt8(truncatingIfNeeded: $0) })
        let slice = buffer[100 ..< 2 * limit + 150]
        let chunks = DriverSerialTransport.chunks(of: slice)
        XCTAssertEqual(chunks.map(\.count), [limit, limit, 50])
        XCTAssertEqual(chunks.reduce(Data(), +), Data(slice))
    }

    func testNoDriverFailsRatherThanHangs() throws {
        try XCTSkipIf(DriverSerialTransport.isRadioAttached, "the driver is running on this machine")
        let transport = DriverSerialTransport()
        let failed = expectation(description: "failed")
        transport.onStateChange = { if case .failed = $0 { failed.fulfill() } }
        transport.connect()
        wait(for: [failed], timeout: 2)

        let refused = expectation(description: "refused")
        transport.send(Data([0xC0])) { error in
            XCTAssertNotNil(error)
            refused.fulfill()
        }
        wait(for: [refused], timeout: 2)
    }
}
#endif
