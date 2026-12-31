// Copyright (c) 2026 Skywave. LXMF 1.3.0 wire changes: fractional stamp costs in
// announces, fixed-point stamp validity, non-expanded workblock acceptance.
// Every hex vector below was produced by Python LXMF 1.3.0 / RNS 1.6.0.

import XCTest
@testable import LXMFSwift
import ReticulumSwift

final class LXMF13InteropTests: XCTestCase {

    private func hex(_ s: String) -> Data {
        var d = Data(); var i = s.startIndex
        while i < s.endIndex { let j = s.index(i, offsetBy: 2); d.append(UInt8(s[i..<j], radix: 16)!); i = j }
        return d
    }
    private func hex(_ d: Data) -> String { d.map { String(format: "%02x", $0) }.joined() }

    private func makeRouter() async throws -> LXMRouter {
        let dbPath = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf13-\(UUID().uuidString).db").path
        addTeardownBlock { for s in ["", ".stampcosts.json", ".tickets.json"] { try? FileManager.default.removeItem(atPath: dbPath + s) } }
        return try await LXMRouter(identity: Identity(), databasePath: dbPath)
    }

    // MARK: Announces (LXMRouter.get_announce_app_data / get_propagation_node_app_data)

    /// `[b"Blake", ceil(c), [SF_COMPRESSION], quantize_cost(c)]`; Python reads 8.5, 12.0, None.
    func testDeliveryAnnounceCostsFromPython() async throws {
        let router = try await makeRouter()
        let frac = hex("94c405426c616b65099100cb4021000000000000")
        let whole = hex("94c405426c616b650c9100cb4028000000000000")
        let none = hex("94c405426c616b65c09100c0")
        let a = await router.parseStampCostFromAppData(frac)
        let b = await router.parseStampCostFromAppData(whole)
        let c = await router.parseStampCostFromAppData(none)
        XCTAssertEqual(a, 8.5)
        XCTAssertEqual(b, 12.0)
        XCTAssertNil(c)

        let peer = Data(repeating: 0x11, count: 16)
        await router.cacheStampCost(fromAppData: frac, for: peer)
        let unpaid = await router.unpaidStampCost(for: peer)
        XCTAssertEqual(unpaid, 8.5)
    }

    /// Element 7 `[16.25, 3.0, 18.5]` wins over element 5 `[17, 3, 19]`; Python
    /// `pn_stamp_cost_from_app_data` gives 16.25. A malformed element 7 makes Python's
    /// `pn_announce_data_is_valid` False, and the announce is refused here too.
    func testPropagationAnnounceCostsFromPython() {
        let pn = hex("98c2ce6ab13b80c3cd0100cd2800931103138101c4044e6f646593cb4030400000000000cb4008000000000000cb4032800000000000")
        let info = PropagationNodeInfo.parse(from: pn)
        XCTAssertEqual(info?.stampCost, 16.25)
        XCTAssertEqual(info?.stampFlexibility, 3.0)
        XCTAssertEqual(info?.displayName, "Node")
        XCTAssertEqual(info?.perTransferLimit, 256)
        let bad = hex("98c2ce6ab13b80c3cd0100cd28009311031380a46e6f7065")
        XCTAssertNil(PropagationNodeInfo.parse(from: bad))
    }

    /// lxmd reads its limits with `as_float`, so a real node announces
    /// `25000.0`, not `25000` (here: Hail Network's 25 MB). Reading only
    /// integers fell back to the 1000 KB default for every stock node.
    func testPropagationAnnounceFloatLimits() {
        let pn = hex("98c2ce6aa1f940c3cb40d86a0000000000cb40d86a0000000000931103138101c4044e6f646593cb4030400000000000cb4008000000000000cb4032800000000000")
        let info = PropagationNodeInfo.parse(from: pn)
        XCTAssertEqual(info?.perTransferLimit, 25_000)
        XCTAssertEqual(info?.perSyncLimit, 25_000)
    }

    /// Costs file written before this change (whole numbers as JSON doubles) still loads,
    /// and a fractional one round-trips.
    func testStoredCostsLoadWholeAndFractional() throws {
        let url = FileManager.default.temporaryDirectory.appendingPathComponent("costs-\(UUID().uuidString).json")
        defer { try? FileManager.default.removeItem(at: url) }
        let now = Date().timeIntervalSince1970
        let a = String(repeating: "aa", count: 16), b = String(repeating: "bb", count: 16)
        try Data(#"{"\#(a)":[\#(now),12],"\#(b)":[\#(now),8.5]}"#.utf8).write(to: url)
        let costs = LXMRouter.loadStampCosts(from: url)
        XCTAssertEqual(costs[hex(a)]?.1, 12.0)
        XCTAssertEqual(costs[hex(b)]?.1, 8.5)
    }

    // MARK: Stamps

    private let messageID = "6f5139d834d95bbd82224c67e3d3b5852c3420d552cd371f5daa1e724bd5aebf"

    /// Python `generate_stamp(mid, 10.75)` (value 11.8828125), and a stamp of value
    /// 10.7265625 that Python accepts at 10 and refuses at 10.75.
    func testFractionalStampVectorsFromPython() {
        let mid = hex(messageID)
        let wb = LXStamper.stampWorkblock(material: mid)
        let good = hex("0e5ea8772dea65a39b81305ef4186c5865a35167d1c728e46b65e8f4bba5b657")
        XCTAssertTrue(LXStamper.stampValid(stamp: good, cost: 10.75, workblock: wb))
        XCTAssertEqual(LXStamper.fractionalStampValue(workblock: wb, stamp: good), 11.8828125)
        let between = hex("397a49176750b234e80891f0edac237c4ef9fb8afc8ba0169035c5dd1801c2da")
        XCTAssertTrue(LXStamper.stampValid(stamp: between, cost: 10.0, workblock: wb))
        XCTAssertFalse(LXStamper.stampValid(stamp: between, cost: 10.75, workblock: wb))
        XCTAssertEqual(LXStamper.fractionalStampValue(workblock: wb, stamp: between), 10.7265625)
    }

    /// LXMF fbcb642: Python `generate_stamp(mid, 8, no_expand=True)` is accepted by a
    /// receiver now, and is not valid against the expanded workblock.
    func testNonExpandedWorkblockStampIsAcceptedOnReceipt() {
        let mid = hex(messageID)
        let ne = hex("d8a1adf62e645deeba09fe57d755c88bbea30667bd983ffabcd88fe0b493857d")
        XCTAssertFalse(LXStamper.stampValid(stamp: ne, cost: 8.0, workblock: LXStamper.stampWorkblock(material: mid)))
        XCTAssertTrue(LXStamper.receivedStampValid(stamp: ne, cost: 8, material: mid))
    }

    /// For whole costs the fixed-point bound accepts exactly what the old
    /// leading-zero rule did (the sole difference, a digest equal to 2^(256-c), is 1 in 2^256).
    func testWholeCostsBehaveAsBefore() {
        let wb = Data((0..<64).map { UInt8($0) })
        for _ in 0..<20_000 {
            let stamp = Data((0..<32).map { _ in UInt8.random(in: 0...255) })
            for cost in 0...16 {
                XCTAssertEqual(LXStamper.stampValid(stamp: stamp, cost: cost, workblock: wb),
                               LXStamper.stampValid(stamp: stamp, cost: Double(cost), workblock: wb), "cost \(cost)")
            }
        }
        for cost in [0, 1, 8, 12] {
            let (stamp, _) = LXStamper.generateStampSync(workblock: wb, cost: cost)
            XCTAssertTrue(LXStamper.stampValid(stamp: stamp, cost: cost, workblock: wb))
        }
    }

    /// Prints a stamped message and a propagation stamp for checking in Python 1.3.0
    /// (`LXMessage.unpack_from_bytes(...).validate_stamp(10.75)`, `stamp_valid` at PN rounds).
    func testSwiftFractionalStampsForPythonCheck() async throws {
        var message = LXMessage(
            destinationHash: Data(repeating: 0x42, count: 16), sourceIdentity: Identity(),
            content: Data("fractional".utf8), title: Data(), fields: nil, desiredMethod: .direct)
        _ = try message.pack()
        let (stamp, _) = await LXStamper.generateStamp(messageID: message.hash, cost: 10.75)
        let s = try XCTUnwrap(stamp)
        XCTAssertTrue(LXStamper.stampValid(stamp: s, cost: 10.75, workblock: LXStamper.stampWorkblock(material: message.hash)))
        message.stamp = s
        message.packed = nil
        let packed = try message.pack()
        print("SWIFT_STAMPED_MESSAGE \(hex(packed))")

        let transientID = hex(messageID)
        let (pn, _) = await LXStamper.generateStamp(messageID: transientID, cost: 9.5, expandRounds: LXStamper.EXPAND_ROUNDS_PN)
        print("SWIFT_PN_STAMP \(hex(try XCTUnwrap(pn)))")
    }
}
