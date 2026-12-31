// Copyright (c) 2026 Horsfall Labs LLC All rights reserved.
// Written by Blake Horsfall.

import XCTest
@testable import LXMFSwift

/// Limits in a mailbox announce come from the network, so any number has to
/// parse without stopping the app.
final class PropagationLimitRangeTests: XCTestCase {
    private func parse(_ limit: LXMFMessagePackValue) -> PropagationNodeInfo? {
        PropagationNodeInfo.parse(from: packLXMF(.array([.bool(false), .uint(0), .bool(true), limit, limit])))
    }

    func testOversizedLimitsAreCapped() throws {
        for limit in [LXMFMessagePackValue.uint(.max), .uint(1 << 62), .double(1e300)] {
            let info = try XCTUnwrap(parse(limit))
            XCTAssertEqual(info.perTransferLimit, 1_000_000_000)
            XCTAssertEqual(info.perSyncLimit, 1_000_000_000)
        }
    }

    func testRealAndUnusableLimitsAreUnchanged() {
        XCTAssertEqual(parse(.double(25_000))?.perTransferLimit, 25_000)
        XCTAssertEqual(parse(.uint(256))?.perTransferLimit, 256)
        for limit in [LXMFMessagePackValue.double(.nan), .double(.infinity), .int(-1)] {
            XCTAssertEqual(parse(limit)?.perTransferLimit, PropagationConstants.DEFAULT_PER_TRANSFER_LIMIT)
        }
    }
}
