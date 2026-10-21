// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  RequestHandlerTests.swift
//  ReticulumSwiftTests
//
//  Answering requests — G15. `Destination.register_request_handler`
//  (Destination.py:381) and `Link.handle_request` (Link.py:804).
//
//  The request that arrives is built by this port's own `request()` packing —
//  `[requested_at, path_hash, data]` with `path_hash = truncatedHash(path)` —
//  so the decoder is checked against the encoder rather than against a
//  hand-written idea of the format. If the two ever drift, this fails.
//

import XCTest
@testable import ReticulumSwift

final class RequestHandlerTests: XCTestCase {

    /// Exactly what `Link+Request.request()` puts on the wire.
    private func packedRequest(path: String, data: Data,
                               at: Date = Date(timeIntervalSince1970: 1_800_000_000)) -> Data {
        packMsgPack(.array([
            .double(at.timeIntervalSince1970),
            .binary(Hashing.truncatedHash(Data(path.utf8))),
            .binary(data),
        ]))
    }

    // MARK: - The wire format

    func testARequestDecodesToItsThreeParts() throws {
        let when = Date(timeIntervalSince1970: 1_800_000_042)
        let packed = packedRequest(path: "/get", data: Data([0x01, 0x02]), at: when)
        let unpacked = try UnpackedRequest.decode(packed)

        XCTAssertEqual(unpacked.pathHash, RequestHandlerRegistry.pathHash("/get"))
        XCTAssertEqual(unpacked.data, Data([0x01, 0x02]))
        XCTAssertEqual(unpacked.requestedAt.timeIntervalSince1970, when.timeIntervalSince1970,
                       accuracy: 0.001)
    }

    /// The path travels as a hash, never in the clear — so a node cannot be
    /// probed for which paths it serves by sending likely names.
    func testThePathIsIdentifiedByHashNotByName() {
        let packed = packedRequest(path: "/get", data: Data())
        XCTAssertFalse(packed.contains(Data("/get".utf8)),
                       "The path name itself must not appear on the wire")
    }

    func testAnUnparseableRequestIsRefused() {
        XCTAssertThrowsError(try UnpackedRequest.decode(Data([0xFF, 0xFF, 0xFF])))
        // A two-element array is not a request, however well-formed as msgpack.
        let short = packMsgPack(.array([.double(1), .binary(Data())]))
        XCTAssertThrowsError(try UnpackedRequest.decode(short))
    }

    /// Python's `max_request_size` defaults to unbounded. A phone is not a
    /// server: an unbounded request lets a peer decide how much this process
    /// allocates, and the size is checked before unpacking so the work done is
    /// not proportional to what a stranger sent.
    func testAnOversizedRequestIsRefusedBeforeUnpacking() {
        let big = Data(repeating: 0xAB, count: RequestHandlerRegistry.maxRequestSize + 1)
        XCTAssertThrowsError(try UnpackedRequest.decode(big)) { error in
            guard case IncomingRequestError.tooLarge = error else {
                return XCTFail("expected a size refusal, got \(error)")
            }
        }
    }

    // MARK: - Registration

    func testARegisteredPathIsFound() async {
        let registry = RequestHandlerRegistry()
        await registry.register(path: "/get", policy: .all) { _ in .binary(Data([0x01])) }
        let found = await registry.handler(forPathHash: RequestHandlerRegistry.pathHash("/get"),
                                           remoteIdentityHash: nil)
        XCTAssertEqual(found?.path, "/get")
    }

    func testAnUnregisteredPathIsNotFound() async {
        let registry = RequestHandlerRegistry()
        await registry.register(path: "/get", policy: .all) { _ in .binary(Data()) }
        let found = await registry.handler(forPathHash: RequestHandlerRegistry.pathHash("/offer"),
                                           remoteIdentityHash: nil)
        XCTAssertNil(found)
    }

    func testDeregisteringStopsServingAPath() async {
        let registry = RequestHandlerRegistry()
        await registry.register(path: "/get", policy: .all) { _ in .binary(Data()) }
        let removed = await registry.deregister(path: "/get")
        XCTAssertTrue(removed)
        let found = await registry.handler(forPathHash: RequestHandlerRegistry.pathHash("/get"),
                                           remoteIdentityHash: nil)
        XCTAssertNil(found)
    }

    // MARK: - Who gets answered

    /// The default. A handler registered without a policy answers nobody —
    /// Python's `allow = ALLOW_NONE` — because a handler that serves everyone
    /// by omission is the kind of thing that gets added for a test and shipped.
    func testTheDefaultPolicyAnswersNobody() async {
        let registry = RequestHandlerRegistry()
        await registry.register(path: "/get") { _ in .binary(Data([0x01])) }

        let anonymous = await registry.handler(
            forPathHash: RequestHandlerRegistry.pathHash("/get"), remoteIdentityHash: nil)
        XCTAssertNil(anonymous)

        let identified = await registry.handler(
            forPathHash: RequestHandlerRegistry.pathHash("/get"),
            remoteIdentityHash: Data(repeating: 0xAA, count: 16))
        XCTAssertNil(identified, "Not even an identified peer, without a policy that says so")
    }

    /// The propagation paths are ALLOW_ALL in the reference, because a mailbox
    /// nobody can reach is not a mailbox.
    func testAllowAllAnswersAnonymousCallers() async {
        let registry = RequestHandlerRegistry()
        await registry.register(path: "/get", policy: .all) { _ in .binary(Data([0x01])) }
        let found = await registry.handler(forPathHash: RequestHandlerRegistry.pathHash("/get"),
                                           remoteIdentityHash: nil)
        XCTAssertNotNil(found)
    }

    func testAllowListAnswersOnlyItsList() async {
        let friend = Data(repeating: 0xAA, count: 16)
        let stranger = Data(repeating: 0xBB, count: 16)
        let registry = RequestHandlerRegistry()
        await registry.register(path: "/get", policy: .list([friend])) { _ in .binary(Data([0x01])) }

        let allowed = await registry.handler(
            forPathHash: RequestHandlerRegistry.pathHash("/get"), remoteIdentityHash: friend)
        XCTAssertNotNil(allowed)

        let refused = await registry.handler(
            forPathHash: RequestHandlerRegistry.pathHash("/get"), remoteIdentityHash: stranger)
        XCTAssertNil(refused)
    }

    /// An unidentified caller cannot be on a list, so a list policy refuses it.
    /// Otherwise `.list` would be weaker than it reads: anyone declining to
    /// identify would be treated as everyone.
    func testAllowListRefusesAnUnidentifiedCaller() async {
        let registry = RequestHandlerRegistry()
        await registry.register(path: "/get", policy: .list([Data(repeating: 0xAA, count: 16)])) { _ in
            .binary(Data([0x01]))
        }
        let found = await registry.handler(forPathHash: RequestHandlerRegistry.pathHash("/get"),
                                           remoteIdentityHash: nil)
        XCTAssertNil(found)
    }

    // MARK: - Running a handler

    func testAHandlerSeesThePathAndPayloadItWasSent() async throws {
        let registry = RequestHandlerRegistry()
        let seen = SeenRequest()
        await registry.register(path: "/offer", policy: .all) { request in
            await seen.record(request)
            return .binary(Data([0xEE]))
        }

        let unpacked = try UnpackedRequest.decode(
            packedRequest(path: "/offer", data: Data([0x10, 0x20])))
        let handler = await registry.handler(forPathHash: unpacked.pathHash,
                                             remoteIdentityHash: nil)
        let response = await handler?.responder(IncomingRequest(
            path: handler!.path, data: unpacked.data,
            requestID: Data(repeating: 0x01, count: 16),
            linkID: Data(repeating: 0x02, count: 16),
            remoteIdentityHash: nil, requestedAt: unpacked.requestedAt))

        XCTAssertEqual(response, .binary(Data([0xEE])))
        let recorded = await seen.request
        XCTAssertEqual(recorded?.path, "/offer")
        XCTAssertEqual(recorded?.data, Data([0x10, 0x20]))
    }

    /// "If the function returns `None`, no response will be sent" —
    /// Destination.py:386. How a handler declines without inventing an answer.
    func testAHandlerMayAnswerNothing() async {
        let registry = RequestHandlerRegistry()
        await registry.register(path: "/get", policy: .all) { _ in nil }
        let handler = await registry.handler(forPathHash: RequestHandlerRegistry.pathHash("/get"),
                                             remoteIdentityHash: nil)
        let response = await handler?.responder(IncomingRequest(
            path: "/get", data: Data(), requestID: Data(), linkID: Data(),
            remoteIdentityHash: nil, requestedAt: Date()))
        XCTAssertNil(response)
    }

    // MARK: - Where it hangs

    /// A destination carries the registry, so registering `/get` once serves
    /// every link rather than every link needing its own copy.
    func testADestinationCarriesItsOwnHandlers() async throws {
        let identity = try Identity()
        let destination = Destination(identity: identity, appName: "lxmf",
                                      aspects: ["propagation"])
        await destination.requestHandlers.register(path: "/get", policy: .all) { _ in .binary(Data([0x07])) }

        let paths = await destination.requestHandlers.registeredPaths
        XCTAssertEqual(paths, ["/get"])
    }

    func testTwoDestinationsDoNotShareHandlers() async throws {
        let a = Destination(identity: try Identity(), appName: "lxmf", aspects: ["propagation"])
        let b = Destination(identity: try Identity(), appName: "lxmf", aspects: ["delivery"])
        await a.requestHandlers.register(path: "/get", policy: .all) { _ in .binary(Data()) }

        let bPaths = await b.requestHandlers.registeredPaths
        XCTAssertTrue(bPaths.isEmpty, "A delivery destination must not inherit /get")
    }
}

/// Captures what a handler was handed, across the actor boundary.
private actor SeenRequest {
    private(set) var request: IncomingRequest?
    func record(_ request: IncomingRequest) { self.request = request }
}
