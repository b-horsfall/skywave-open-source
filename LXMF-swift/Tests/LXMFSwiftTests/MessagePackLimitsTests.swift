//
//  MessagePackLimitsTests.swift
//  LXMFSwiftTests
//
//  The decoder reads bytes from strangers before any signature is checked, so
//  it has to refuse what it cannot afford: nesting it would recurse through,
//  and element counts with no bytes behind them.
//

import XCTest
@testable import LXMFSwift
import ReticulumSwift

final class MessagePackLimitsTests: XCTestCase {

    /// `levels` one-element arrays, one inside the next, around a nil.
    private func nested(_ levels: Int) -> Data {
        Data(repeating: 0x91, count: levels) + Data([0xc0])
    }

    /// The input that crashed the app: 20,000 nested arrays.
    func testVeryDeepNestingIsRefusedInsteadOfOverrunningTheStack() {
        XCTAssertThrowsError(try unpackLXMF(nested(20_000)))
        XCTAssertThrowsError(try unpackLXMF(Data(repeating: 0x81, count: 20_000)), "maps too")
    }

    func testOrdinaryNestingStillDecodes() throws {
        XCTAssertNoThrow(try unpackLXMF(nested(32)))
        XCTAssertThrowsError(try unpackLXMF(nested(33)))
        // The shape of a real message: [timestamp, title, content, {field: [[name, bytes]]}].
        let fields = LXMFMessagePackValue.map(LXMFMessagePackMap([
            .init(key: .uint(5), value: .array([.array([.string("a.txt"), .binary(Data([1, 2, 3]))])])),
        ]))
        let message = LXMFMessagePackValue.array([.double(1), .binary(Data()), .binary(Data("hi".utf8)), fields])
        XCTAssertEqual(try unpackLXMF(packLXMF(message)), message)
    }

    func testACountWithNoBytesBehindItIsRefused() {
        // array32 and map32 claiming four billion elements, with none present.
        XCTAssertThrowsError(try unpackLXMF(Data([0xdd, 0xff, 0xff, 0xff, 0xff])))
        XCTAssertThrowsError(try unpackLXMF(Data([0xdf, 0xff, 0xff, 0xff, 0xff])))
        // A map of three pairs needs six bytes; five are here.
        XCTAssertThrowsError(try unpackLXMF(Data([0x83, 1, 2, 3, 4, 5])))
        // An honest count is still fine.
        XCTAssertNoThrow(try unpackLXMF(Data([0x83, 1, 2, 3, 4, 5, 6])))
    }

    /// Through the door a stranger actually uses.
    func testADeliveryCarryingDeepNestingIsDroppedNotCrashedOn() async throws {
        let path = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-msgpack-limits-\(UUID().uuidString).db").path
        addTeardownBlock { try? FileManager.default.removeItem(atPath: path) }
        let router = try await LXMRouter(identity: Identity(), databasePath: path)

        let wire = Data(repeating: 0x11, count: 16) + Data(repeating: 0x22, count: 16)
            + Data(repeating: 0x33, count: 64) + nested(20_000)
        let accepted = await router.lxmfDelivery(wire, method: .direct)
        XCTAssertFalse(accepted)
    }
}
