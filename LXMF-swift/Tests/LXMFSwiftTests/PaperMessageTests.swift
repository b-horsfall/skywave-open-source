// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  PaperMessageTests.swift
//  LXMFSwiftTests
//
//  Paper messages against the reference. The vector below was produced by
//  Python LXMF 1.2.0 over RNS 1.5.5 on 1 Oct 2026: a fresh sender and recipient,
//  `LXMessage(..., desired_method=LXMessage.PAPER).as_uri()`. It is pinned here
//  so the reading half is checked against bytes this port did not write.
//

import XCTest
@testable import LXMFSwift
import ReticulumSwift

final class PaperMessageTests: XCTestCase {

    // The recipient's private keys, as `Identity.get_private_key()`.
    static let bobPrivate = "d0c8a15245dd5dcf328f40ba16d31e302a31332262b57f06d1ce21d5cb565e47c7d6cd899d474d8309a9df0b6c033d1b81e973b0f5c90e32c025bc41186c7302"
    static let bobDestination = "d31372d840de3cbb17d9eaa0cd3e7ea2"
    static let aliceDestination = "ef33b0f133503bcd2a78d0bb1fe752a1"
    static let pythonURI = "lxm://0xNy2EDePLsX2eqgzT5-oqfeDRXcILbvUdJtSw_LLAttUHF3Qq7ANPDjjoh_JaUzahy40g0GhQer5HtgMbmpPd_9LzzM2lCM5niIabYVEmlKS-mY5Qmi16RHR8-jPpgDwizhzxqo_PJwZZsi-6c0pB6EarghKoy6ZC8ff-iGriuSXmxDeNc_Z0Aao75R3D-IOyfSBPlilnEf4N75t8pB9sxEKUNoJm2WmoloCXWB1n0kk72gthNFbzClXyY9G36SwegYLp_WyKSD1QzidX8m83-03chi4N0w6sndEPec6QLXCvCKHiQWmpjUcGxu7ZlN53fXrNVmy9x5DN7_ijv3_Q"
    static let pythonContent = "Meet at the north gate at nine. Bring the spare antenna."
    static let pythonTitle = "On paper"

    private static func hex(_ string: String) -> Data {
        var data = Data(); var index = string.startIndex
        while index < string.endIndex {
            let next = string.index(index, offsetBy: 2)
            data.append(UInt8(string[index..<next], radix: 16)!)
            index = next
        }
        return data
    }

    /// A router for `identity` with its `lxmf.delivery` destination registered.
    private func makeRouter(_ identity: Identity) async throws -> (LXMRouter, ReticulumTransport, Destination) {
        let dbPath = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-paper-\(UUID().uuidString).db").path
        addTeardownBlock { try? FileManager.default.removeItem(atPath: dbPath) }
        let router = try await LXMRouter(identity: identity, databasePath: dbPath)
        let transport = ReticulumTransport()
        await router.setTransport(transport)
        let destination = Destination(identity: identity, appName: "lxmf", aspects: ["delivery"])
        try await router.registerDeliveryDestination(destination)
        return (router, transport, destination)
    }

    func testThePaperLimitIsPythons() {
        // ((2953 - len("lxm://")) * 6) // 8 — LXMessage.py:105-106.
        XCTAssertEqual(LXMRouter.PAPER_MDU, 2210)
    }

    func testAPaperMessageWrittenByPythonIsDelivered() async throws {
        let bob = try Identity(privateKeyBytes: Self.hex(Self.bobPrivate))
        let (router, _, destination) = try await makeRouter(bob)
        XCTAssertEqual(destination.hash, Self.hex(Self.bobDestination), "the premise: same recipient as Python's")

        let first = await router.ingestPaperURI(Self.pythonURI)
        XCTAssertEqual(first, .delivered(from: Self.hex(Self.aliceDestination)))

        let stored = try await router.database.getMessages(forConversation: Self.hex(Self.aliceDestination))
        XCTAssertEqual(stored.count, 1)
        XCTAssertEqual(String(data: stored.first?.content ?? Data(), encoding: .utf8), Self.pythonContent)
        XCTAssertEqual(String(data: stored.first?.title ?? Data(), encoding: .utf8), Self.pythonTitle)
        XCTAssertEqual(stored.first?.method, .paper)

        // Scanning the same sheet twice adds nothing.
        let second = await router.ingestPaperURI(Self.pythonURI)
        XCTAssertEqual(second, .duplicate)
        let after = try await router.database.getMessages(forConversation: Self.hex(Self.aliceDestination))
        XCTAssertEqual(after.count, 1)
    }

    func testAMessageForSomeoneElseIsLeftAlone() async throws {
        let (router, _, _) = try await makeRouter(Identity())
        let result = await router.ingestPaperURI(Self.pythonURI)
        XCTAssertEqual(result, .notForThisDevice)
    }

    func testWhatIsNotAPaperMessageIsRefused() async throws {
        let (router, _, _) = try await makeRouter(Identity())
        for junk in ["https://example.com", "lxm://", "lxm://!!!not-base64!!!", "", "lxm://QQ"] {
            let result = await router.ingestPaperURI(junk)
            XCTAssertEqual(result, .invalid, "\(junk) is not a paper message")
        }
    }

    /// The scheme is matched without regard to case, and a link wrapped in
    /// whitespace by whatever carried it still reads (LXMRouter.py:2613).
    func testTheSchemeIsCaseInsensitive() async throws {
        let bob = try Identity(privateKeyBytes: Self.hex(Self.bobPrivate))
        let (router, _, _) = try await makeRouter(bob)
        let shouted = "  LXM://" + Self.pythonURI.dropFirst("lxm://".count) + "\n"
        let result = await router.ingestPaperURI(shouted)
        XCTAssertEqual(result, .delivered(from: Self.hex(Self.aliceDestination)))
    }

    func testAPaperMessageRoundTripsAndFitsAQRCode() async throws {
        let alice = Identity()
        let bob = Identity()
        let (sender, senderTransport, _) = try await makeRouter(alice)
        let (receiver, _, bobDestination) = try await makeRouter(bob)

        // Alice has heard Bob announce, which is how she has his keys.
        await senderTransport.getPathTable().record(entry: PathEntry(
            destinationHash: bobDestination.hash, publicKeys: bob.publicKeys,
            interfaceId: "none", hopCount: 1,
            randomBlob: Data((0..<10).map { _ in UInt8.random(in: 0...255) })))

        var message = LXMessage(destinationHash: bobDestination.hash, sourceIdentity: alice,
                                content: Data("Left the key under the third stone.".utf8),
                                title: Data(), fields: nil, desiredMethod: .paper)
        let uri = try await sender.paperURI(for: &message)
        XCTAssertTrue(uri.hasPrefix("lxm://"))
        XCTAssertLessThanOrEqual(uri.utf8.count, LXMRouter.PAPER_QR_MAX_STORAGE)
        XCTAssertFalse(uri.contains("="), "padding is stripped, as Python strips it")
        if ProcessInfo.processInfo.environment["PRINT_PAPER_URI"] != nil { print("SWIFT_URI \(uri)") }

        let aliceDestination = Destination.hash(identity: alice, appName: "lxmf", aspects: ["delivery"])
        let result = await receiver.ingestPaperURI(uri)
        XCTAssertEqual(result, .delivered(from: aliceDestination))

        // And the writer keeps a copy, in the conversation it was written in.
        let kept = try await sender.database.getMessages(forConversation: bobDestination.hash)
        XCTAssertEqual(kept.count, 1)
        XCTAssertEqual(kept.first?.method, .paper)
        let stored = try await receiver.database.getMessages(forConversation: aliceDestination)
        XCTAssertEqual(String(data: stored.first?.content ?? Data(), encoding: .utf8),
                       "Left the key under the third stone.")
    }

    func testAMessageTooLargeForOneCodeIsRefused() async throws {
        let alice = Identity()
        let bob = Identity()
        let (sender, senderTransport, _) = try await makeRouter(alice)
        let bobDestination = Destination.hash(identity: bob, appName: "lxmf", aspects: ["delivery"])
        await senderTransport.getPathTable().record(entry: PathEntry(
            destinationHash: bobDestination, publicKeys: bob.publicKeys,
            interfaceId: "none", hopCount: 1,
            randomBlob: Data((0..<10).map { _ in UInt8.random(in: 0...255) })))

        var message = LXMessage(destinationHash: bobDestination, sourceIdentity: alice,
                                content: Data(repeating: 0x41, count: 3000),
                                title: Data(), fields: nil, desiredMethod: .paper)
        do {
            _ = try await sender.paperURI(for: &message)
            XCTFail("3000 bytes cannot fit a 2210-byte paper message")
        } catch LXMFError.messageTooLarge(let size, let limit) {
            XCTAssertGreaterThan(size, limit)
            XCTAssertEqual(limit, 2210)
        }
    }
}
