// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  PacketCacheTests.swift
//  ReticulumSwift
//
//  The one packet in a resource transfer that has no retransmission of its own.
//
//  Every part can be re-requested; the proof cannot. So a lost proof used to
//  fail a transfer that had arrived complete — the sender waited out its retry
//  budget and gave up on bytes the far end already had. Python keeps the proof
//  and answers a CACHE_REQUEST for it (Resource.py:773, Transport.py:2576-2581);
//  this port logged the request and dropped it.
//

import XCTest
import CryptoKit
@testable import ReticulumSwift

final class PacketCacheTests: XCTestCase {

    private func hash(_ byte: UInt8) -> Data { Data(repeating: byte, count: 32) }

    // MARK: - Holding and returning

    func testACachedPacketComesBack() async {
        let cache = PacketCache()
        await cache.cache(packetHash: hash(0x11), raw: Data([0xAA, 0xBB]))
        let got = await cache.cached(packetHash: hash(0x11))
        XCTAssertEqual(got, Data([0xAA, 0xBB]))
    }

    func testAnUncachedHashReturnsNothing() async {
        let cache = PacketCache()
        let got = await cache.cached(packetHash: hash(0x11))
        XCTAssertNil(got)
    }

    /// The bytes are replayed exactly, which is what makes this a
    /// retransmission rather than a fresh proof — by the time the request
    /// arrives, the resource it would be built from may be gone.
    func testTheExactBytesAreReplayed() async {
        let cache = PacketCache()
        let raw = Data((0..<120).map { UInt8($0 % 251) })
        await cache.cache(packetHash: hash(0x22), raw: raw)
        let got = await cache.cached(packetHash: hash(0x22))
        XCTAssertEqual(got, raw)
    }

    // MARK: - Expiry

    /// A proof's useful life is the sender's retry window. Anything older
    /// cannot still be wanted, and holding it is holding traffic for no reason.
    func testAnExpiredPacketIsNotReturned() async {
        let cache = PacketCache()
        let start = Date()
        await cache.cache(packetHash: hash(0x33), raw: Data([0x01]), now: start)

        let fresh = await cache.cached(packetHash: hash(0x33),
                                       now: start.addingTimeInterval(PacketCache.lifetime - 1))
        XCTAssertNotNil(fresh)

        let stale = await cache.cached(packetHash: hash(0x33),
                                       now: start.addingTimeInterval(PacketCache.lifetime + 1))
        XCTAssertNil(stale)
    }

    func testReadingAnExpiredPacketDropsIt() async {
        let cache = PacketCache()
        let start = Date()
        await cache.cache(packetHash: hash(0x33), raw: Data([0x01]), now: start)
        _ = await cache.cached(packetHash: hash(0x33),
                               now: start.addingTimeInterval(PacketCache.lifetime + 1))
        let count = await cache.count
        XCTAssertEqual(count, 0)
    }

    // MARK: - Bounds

    /// A hub transferring constantly must not grow this without limit.
    func testTheCacheIsBounded() async {
        let cache = PacketCache()
        for i in 0..<(PacketCache.capacity + 50) {
            await cache.cache(packetHash: Data(repeating: UInt8(i % 256), count: 32) + Data([UInt8(i / 256)]),
                              raw: Data([UInt8(i % 256)]))
        }
        let count = await cache.count
        XCTAssertLessThanOrEqual(count, PacketCache.capacity)
    }

    /// Eviction is oldest-first, so a burst does not throw away the proof a
    /// sender is about to ask for.
    func testTheOldestEntryIsEvictedFirst() async {
        let cache = PacketCache()
        await cache.cache(packetHash: hash(0x01), raw: Data([0x01]))
        for i in 0..<PacketCache.capacity {
            await cache.cache(packetHash: Data(repeating: 0xF0, count: 31) + Data([UInt8(i % 256)]),
                              raw: Data([0x02]))
        }
        let evicted = await cache.cached(packetHash: hash(0x01))
        XCTAssertNil(evicted, "The first entry in should be the first out")
    }

    /// Re-caching the same hash refreshes rather than duplicating it — a
    /// resource whose proof is sent twice must not occupy two slots.
    func testRecachingOneHashKeepsOneEntry() async {
        let cache = PacketCache()
        await cache.cache(packetHash: hash(0x44), raw: Data([0x01]))
        await cache.cache(packetHash: hash(0x44), raw: Data([0x02]))
        let count = await cache.count
        XCTAssertEqual(count, 1)
        let got = await cache.cached(packetHash: hash(0x44))
        XCTAssertEqual(got, Data([0x02]), "The newer bytes win")
    }
}
