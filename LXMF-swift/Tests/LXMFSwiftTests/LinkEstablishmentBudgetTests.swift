import XCTest
@testable import LXMFSwift

/// How long to wait for a link, and how many times to wait per pass.
///
/// Both were wrong in the same direction: they made one unreachable peer
/// expensive enough to freeze the whole outbox. A device log showed nine
/// messages and no movement across eight minutes while the node relayed other
/// people's traffic the entire time.
final class LinkEstablishmentBudgetTests: XCTestCase {

    /// `RNS/Link.py:282-283`:
    ///
    ///     establishment_timeout  = get_first_hop_timeout(destination.hash)
    ///     establishment_timeout += ESTABLISHMENT_TIMEOUT_PER_HOP * max(1, hops_to(...))
    ///
    /// with `DEFAULT_PER_HOP_TIMEOUT = 6` (`RNS/Reticulum.py:142`), which is
    /// also what `get_first_hop_timeout` returns when no path is known.
    func testTimeoutMatchesThePythonFormula() {
        let per = LXMFConstants.PER_HOP_TIMEOUT
        XCTAssertEqual(per, 6.0, "RNS Reticulum.DEFAULT_PER_HOP_TIMEOUT")

        for hops in 1...12 {
            XCTAssertEqual(
                LXMFConstants.linkEstablishmentTimeout(hops: hops),
                per + per * Double(hops),
                accuracy: 0.001,
                "\(hops) hops")
        }
    }

    /// `max(1, hops)` — Python floors it, and a zero or negative hop count from
    /// a malformed path entry must not produce a zero-second budget that fails
    /// every link instantly.
    func testHopCountIsFlooredAtOne() {
        let oneHop = LXMFConstants.linkEstablishmentTimeout(hops: 1)
        XCTAssertEqual(LXMFConstants.linkEstablishmentTimeout(hops: 0), oneHop)
        XCTAssertEqual(LXMFConstants.linkEstablishmentTimeout(hops: -3), oneHop)
        XCTAssertGreaterThan(oneHop, 0)
    }

    /// The flat 30 s was wrong in *both* directions, which is the part worth
    /// pinning: it over-waited on a peer in the same room and gave up early on
    /// a long path. A regression to any single constant fails this.
    func testTheFlatConstantWasWrongInBothDirections() {
        let flat = LXMFConstants.LINK_ESTABLISHMENT_TIMEOUT
        XCTAssertLessThan(
            LXMFConstants.linkEstablishmentTimeout(hops: 1), flat,
            "a one-hop BLE peer in the same room should not get a multi-hop budget")
        XCTAssertGreaterThan(
            LXMFConstants.linkEstablishmentTimeout(hops: 8), flat,
            "an eight-hop path should not be cut off at a near peer's budget")
    }

    /// Monotonic: further away is never given less time.
    func testBudgetGrowsWithDistance() {
        let budgets = (1...10).map { LXMFConstants.linkEstablishmentTimeout(hops: $0) }
        XCTAssertEqual(budgets, budgets.sorted())
        XCTAssertEqual(Set(budgets).count, budgets.count, "each hop count is distinct")
    }

    /// What the change is worth on the logged scenario: six messages queued to
    /// one unreachable peer, one hop away.
    func testCostOfTheLoggedScenario() {
        let before = 6 * LXMFConstants.LINK_ESTABLISHMENT_TIMEOUT          // six waits, flat 30s
        let after = LXMFConstants.linkEstablishmentTimeout(hops: 1)        // one wait, scaled
        XCTAssertEqual(before, 180)
        XCTAssertEqual(after, 12)
        XCTAssertLessThan(after * 10, before,
                          "the pass should cost an order of magnitude less than it did")
    }
}
