// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

import XCTest
@testable import ReticulumSwift

/// See `port-deviations.md`, "A server that comes back is noticed sooner".
final class ExponentialBackoffTests: XCTestCase {

    private func delays(_ backoff: ExponentialBackoff, _ count: Int) -> [TimeInterval] {
        (0..<count).map { backoff.nextDelay(attempt: $0) }
    }

    func testDelaysDoubleThenGrowByAQuarterUpToTheCap() {
        let some = delays(ExponentialBackoff(doublingLimit: 16, jitterFraction: 0), 40)
        XCTAssertEqual(Array(some.prefix(7)), [1, 2, 4, 8, 16, 20, 25])
        XCTAssertEqual(some.max(), 300)
        XCTAssertEqual(some, some.sorted())
        XCTAssertEqual(ExponentialBackoff(doublingLimit: 16, jitterFraction: 0).nextDelay(attempt: 5_000), 300)
    }

    func testWithoutALimitDelaysKeepDoubling() {
        XCTAssertEqual(delays(ExponentialBackoff(baseDelay: 2, maxDelay: 30, jitterFraction: 0), 6), [2, 4, 8, 16, 30, 30])
    }

    /// However long the server was down, the wait after it is back is short
    /// next to that, and a server that never returns isn't tried more often.
    func testTheWaitStaysInProportionToTheOutage() {
        var elapsed: TimeInterval = 0, tries = 0
        for delay in delays(ExponentialBackoff(doublingLimit: 16, jitterFraction: 0), 60) {
            if elapsed >= 120 { XCTAssertLessThanOrEqual(delay, elapsed / 2.5, "after \(elapsed) s") }
            elapsed += delay
            if elapsed <= 3600 { tries += 1 }
        }
        XCTAssertLessThan(tries, 30)
    }

    /// Phones that lost a server together must not all return together.
    func testDelaysAreSpread() {
        let backoff = ExponentialBackoff(doublingLimit: 16)
        let some = (0..<500).map { _ in backoff.nextDelay(attempt: 6) }
        XCTAssertTrue(some.allSatisfy { (18.75...31.25).contains($0) })
        XCTAssertGreaterThan(some.max()! - some.min()!, 9)
    }
}
