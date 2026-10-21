//
//  MessagePackLimitsTests.swift
//  ReticulumSwiftTests
//
//  The decoder reads announce app data, requests and link packets from
//  strangers. It has to refuse nesting it would recurse through and element
//  counts with no bytes behind them.
//

import XCTest
@testable import ReticulumSwift

final class MessagePackLimitsTests: XCTestCase {

    private func nested(_ levels: Int) -> Data {
        Data(repeating: 0x91, count: levels) + Data([0xc0])
    }

    func testVeryDeepNestingIsRefusedInsteadOfOverrunningTheStack() {
        XCTAssertThrowsError(try unpackMsgPack(nested(20_000)))
        XCTAssertThrowsError(try unpackMsgPack(Data(repeating: 0x81, count: 20_000)), "maps too")
    }

    func testOrdinaryNestingStillDecodes() throws {
        XCTAssertNoThrow(try unpackMsgPack(nested(32)))
        XCTAssertThrowsError(try unpackMsgPack(nested(33)))
        let value = MessagePackValue.array([.string("a"), .map([.uint(1): .array([.binary(Data([1, 2]))])])])
        XCTAssertEqual(try unpackMsgPack(packMsgPack(value)), value)
    }

    func testACountWithNoBytesBehindItIsRefused() {
        XCTAssertThrowsError(try unpackMsgPack(Data([0xdd, 0xff, 0xff, 0xff, 0xff])))
        XCTAssertThrowsError(try unpackMsgPack(Data([0xdf, 0xff, 0xff, 0xff, 0xff])))
        XCTAssertThrowsError(try unpackMsgPack(Data([0x83, 1, 2, 3, 4, 5])))
        XCTAssertNoThrow(try unpackMsgPack(Data([0x83, 1, 2, 3, 4, 5, 6])))
    }
}
