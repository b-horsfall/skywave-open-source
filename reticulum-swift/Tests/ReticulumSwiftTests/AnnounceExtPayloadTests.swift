import XCTest
@testable import ReticulumSwift

/// RNS 1.6 appends `0xC1 | flags | stamp(14) | cost_frac | cost_int` to announce app_data
/// (Identity.py EXTPAYLOADMARKER; Destination.py `_announce`). The block must not reach
/// the application, and the cost must be readable. Cost 12.5 is the 1.6 default LR_COST:
/// integer 12, fraction 128/256.
final class AnnounceExtPayloadTests: XCTestCase {
    private func parsed(_ appData: Data?) -> ParsedAnnounce {
        ParsedAnnounce(publicKeys: Data(repeating: 1, count: 64), nameHash: Data(repeating: 2, count: 10),
                       randomHash: Data(repeating: 3, count: 10), ratchet: nil,
                       signature: Data(repeating: 4, count: 64), appData: appData,
                       destinationHash: Data(repeating: 5, count: 16))
    }
    private let block = Data([0xC1, 0x00]) + Data(repeating: 0xAB, count: 14) + Data([128, 12])

    func testStripsBlockAndReadsCost() {
        let name = Data([0x91, 0xA3, 0x42, 0x6F, 0x62])
        let p = parsed(name + block)
        XCTAssertEqual(p.announcedLinkCost, 12.5)
        XCTAssertEqual(p.applicationData, name)
        XCTAssertEqual(p.appData, name + block, "raw app_data stays intact: the signature covers it")
    }

    func testBlockOnlyLeavesNoAppData() {
        XCTAssertNil(parsed(block).applicationData)
    }

    func testPlainAppDataUntouched() {
        let name = Data([0x91, 0xA3, 0x42, 0x6F, 0x62]) + Data(repeating: 0x00, count: 20)
        let p = parsed(name)
        XCTAssertNil(p.announcedLinkCost)
        XCTAssertEqual(p.applicationData, name)
    }

    func testUnknownFormatIsNotStripped() {
        var reserved = block; reserved[reserved.count - 1] |= 0x80  // MSB reserved flag
        XCTAssertNil(parsed(reserved).announcedLinkCost)
        var over = block; over[over.count - 1] = 101                  // above cap of 100
        XCTAssertNil(parsed(over).announcedLinkCost)
    }
}
