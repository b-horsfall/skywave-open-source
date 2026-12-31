// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Horsfall Labs LLC

import XCTest
import CryptoKit
@testable import ReticulumSwift

final class LinkRequestTests: XCTestCase {

    private func request() -> LinkRequest {
        LinkRequest(destination: Destination(identity: Identity(), appName: "test", aspects: ["link"], direction: .out))
    }

    func testBothEndsWorkOutTheSameLinkId() throws {
        let request = request()
        let packet = request.packet()
        XCTAssertEqual(packet.data, request.requestData)
        XCTAssertEqual(request.requestData.count, 67)
        XCTAssertEqual(request.requestData.prefix(32), request.ephemeralEncryptionPrivateKey.publicKey.rawRepresentation)
        XCTAssertEqual(request.requestData.dropFirst(32).prefix(32), request.ephemeralSigningPrivateKey.publicKey.rawRepresentation)
        XCTAssertEqual(try IncomingLinkRequest(data: request.requestData, packet: packet).linkId, request.linkId)
    }

    /// The side that opened a link reads its ID for every packet, so a
    /// read must cost next to nothing.
    func testTheLinkIdIsWorkedOutOnce() {
        let clock = ContinuousClock()
        let made = clock.measure { for _ in 0..<50 { _ = request() } }
        let one = request()
        var sizes = 0
        let read = clock.measure { for _ in 0..<10_000 { sizes += one.linkId.count } }
        XCTAssertEqual(sizes, 160_000)
        print("MEASURED \(read) to read, \(made) to make")
        XCTAssertLessThan(read, made, "10,000 reads take less than making 50")
    }
}
