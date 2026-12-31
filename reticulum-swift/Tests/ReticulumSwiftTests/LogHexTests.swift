//
//  LogHexTests.swift
//  ReticulumSwiftTests
//

import XCTest
@testable import ReticulumSwift

final class LogHexTests: XCTestCase {
    func testEveryByteReadsAsItDidBefore() {
        let all = Data((0...255).map { UInt8($0) })
        XCTAssertEqual(all.hexString, all.map { String(format: "%02x", $0) }.joined())
        XCTAssertEqual(all.dropFirst(250).hexString, "fafbfcfdfeff")
        XCTAssertEqual("\(all.prefix(3).logHex)", "000102")
        XCTAssertEqual(Data().hexString, "")
    }
}
