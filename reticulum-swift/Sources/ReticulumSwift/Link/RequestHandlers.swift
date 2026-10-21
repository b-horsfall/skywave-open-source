// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  RequestHandlers.swift
//  ReticulumSwift
//
//  Answering requests, rather than only making them — G15.
//
//  `Link.request()` has always been able to ask a remote destination for
//  something at a path, and `Link.respond(to:with:)` has always been able to
//  send an answer. What was missing is the middle: nothing matched an inbound
//  packet's REQUEST context, so a request arriving at this node was decrypted,
//  found to be for a context nobody handled, and dropped.
//
//  That is the whole reason this port could talk *to* a propagation node and
//  never be one. `register_request_handler` is how a destination says "I serve
//  /get", and Python dispatches to it from `Link.handle_request`
//  (Link.py:804-833, called from Link.py:994-1004).
//
//  Ported with the allow-policy intact. A handler that answers anyone is a
//  deliberate choice — the propagation paths are ALLOW_ALL in the reference
//  because a mailbox nobody can reach is not a mailbox — but it must remain a
//  choice, and the default is to answer no one.
//

import Foundation

/// Who a request handler will answer.
///
/// `Destination.ALLOW_NONE / ALLOW_ALL / ALLOW_LIST` — Destination.py:74-76.
public enum RequestPolicy: Sendable {
    /// Registered and answers nobody. The default in Python, and kept as the
    /// default here: a handler that serves everyone by omission is the kind of
    /// thing that gets added for a test and shipped.
    case none
    /// Answers any peer that can reach the destination.
    case all
    /// Answers only these identity hashes.
    case list(Set<Data>)

    func permits(remoteIdentityHash: Data?) -> Bool {
        switch self {
        case .none: return false
        case .all: return true
        case .list(let allowed):
            guard let remoteIdentityHash else { return false }
            return allowed.contains(remoteIdentityHash)
        }
    }
}

/// What a handler is given, and what it may answer with.
///
/// Mirrors the reference's six-parameter response generator
/// (`response_generator(path, data, request_id, link_id, remote_identity,
/// requested_at)`) as one value, because five positional arguments is how a
/// caller gets them in the wrong order.
public struct IncomingRequest: Sendable {
    public let path: String
    public let data: Data
    public let requestID: Data
    public let linkID: Data
    /// The identity of the peer, when it has identified itself on the link.
    /// `nil` for an anonymous link, which is what `.list` refuses on.
    public let remoteIdentityHash: Data?

    /// The peer's identity itself, when there is one.
    ///
    /// Carried rather than left to be looked up. A handler needing the keys —
    /// to derive the caller's own destination, say — would otherwise have to
    /// find them in some cache, and the obvious one in this stack
    /// (`LXMRouter.identityCache`) is keyed by *destination* hash rather than
    /// identity hash, so that lookup misses every time and silently turns every
    /// identified caller into an anonymous one.
    public let remoteIdentity: Identity?
    /// When the requester says it asked. Their clock, not this node's — useful
    /// for ordering, never for deciding freshness.
    public let requestedAt: Date

    public init(path: String, data: Data, requestID: Data, linkID: Data,
                remoteIdentityHash: Data?, remoteIdentity: Identity? = nil,
                requestedAt: Date) {
        self.path = path
        self.data = data
        self.requestID = requestID
        self.linkID = linkID
        self.remoteIdentityHash = remoteIdentityHash
        self.remoteIdentity = remoteIdentity
        self.requestedAt = requestedAt
    }
}

/// Answers a request, or returns `nil` to answer nothing.
///
/// Returning `nil` is a real case in the reference — "If the function returns
/// `None`, no response will be sent" (Destination.py:386) — and is how a
/// handler declines without lying about why.
///
/// **A value, not packed bytes.** Python returns a Python object and
/// `umsgpack.packb([request_id, response])` nests it, so a handler answering
/// with a list produces `[id, [...]]` on the wire. A handler here that packed
/// its own answer to `Data` would be wrapped as `.binary` instead, and the
/// requester — which re-packs element 1 and unpacks it as a structure — would
/// find an opaque blob where it expected a list. Every answer would decode as
/// empty, which on a propagation node reads as "no mail" rather than as a bug.
public typealias RequestResponder = @Sendable (IncomingRequest) async -> MessagePackValue?

/// What a handler may answer with, when a value is not the only possibility.
///
/// The reference tells the two apart by type: a handler returning
/// `[file_handle, metadata]` is answered as a Resource that *is* the file,
/// with the metadata beside it, and anything else is packed as
/// `[request_id, response]` (Link.py:835-852). The file form is how NomadNet
/// serves `/file/...` and `/media`, and what lets the requester write a
/// download straight to disk under the name it was given.
public enum RequestResponse: Sendable, Equatable {
    case value(MessagePackValue)
    case file(Data, metadata: MessagePackValue)
    /// A file answer whose bytes are read as they are sent.
    case payload(ResourcePayload, metadata: MessagePackValue)
}

/// Answers a request with a value or a file, or returns `nil` to answer
/// nothing.
public typealias RequestAnswerer = @Sendable (IncomingRequest) async -> RequestResponse?

/// One registered handler.
struct RegisteredRequestHandler: Sendable {
    let path: String
    let policy: RequestPolicy
    /// What the link runs.
    let answer: RequestAnswerer

    /// The answer as a value, for a handler that only ever gives one.
    var responder: RequestResponder {
        { [answer] request in
            if case .value(let value)? = await answer(request) { return value }
            return nil
        }
    }
}

/// The paths a destination serves.
///
/// Keyed by `truncatedHash(path.utf8)` because that is what travels on the
/// wire — a request names its path by hash, never in the clear, so a node
/// cannot be probed for which paths it serves by asking for likely names and
/// watching which ones it decrypts differently.
public actor RequestHandlerRegistry {

    private var handlers: [Data: RegisteredRequestHandler] = [:]

    /// A request larger than this is dropped unread.
    ///
    /// `Destination.max_request_size` is `None` by default in Python, meaning
    /// unbounded. A phone is not a server: an unbounded request is a peer
    /// deciding how much memory this process allocates, so there is a ceiling
    /// here and the reference's "no limit" is not offered.
    public static let maxRequestSize = 1 * 1024 * 1024

    public init() {}

    /// The wire key for a path.
    public static func pathHash(_ path: String) -> Data {
        Hashing.truncatedHash(Data(path.utf8))
    }

    public func register(path: String, policy: RequestPolicy = .none,
                         responder: @escaping RequestResponder) {
        guard !path.isEmpty else { return }
        handlers[Self.pathHash(path)] = RegisteredRequestHandler(
            path: path, policy: policy,
            answer: { request in await responder(request).map { .value($0) } })
    }

    /// Register a handler that may answer with a file.
    public func registerAnswerer(path: String, policy: RequestPolicy = .none,
                                 answer: @escaping RequestAnswerer) {
        guard !path.isEmpty else { return }
        handlers[Self.pathHash(path)] = RegisteredRequestHandler(
            path: path, policy: policy, answer: answer)
    }

    @discardableResult
    public func deregister(path: String) -> Bool {
        handlers.removeValue(forKey: Self.pathHash(path)) != nil
    }

    public func removeAll() { handlers.removeAll() }

    public var registeredPaths: [String] { handlers.values.map(\.path).sorted() }

    /// Look up a handler and check the caller is allowed it.
    ///
    /// Returns the handler only when both are true. Split from running it so
    /// the decision is testable without a link.
    func handler(forPathHash pathHash: Data, remoteIdentityHash: Data?)
    -> RegisteredRequestHandler? {
        guard let handler = handlers[pathHash] else { return nil }
        guard handler.policy.permits(remoteIdentityHash: remoteIdentityHash) else { return nil }
        return handler
    }

    /// Whether a path is served at all, regardless of who is asking.
    ///
    /// For diagnostics only. Deliberately not used to decide a reply: telling
    /// an unauthorised caller "that path exists but not for you" is a different
    /// answer from "no such path", and the reference gives neither.
    func serves(pathHash: Data) -> Bool { handlers[pathHash] != nil }
}

// MARK: - Decoding an inbound request

public enum IncomingRequestError: Error, Equatable, Sendable {
    case tooLarge(Int)
    case malformed(String)
}

/// The `[requested_at, path_hash, data]` a requester packs — Link.py:487.
public struct UnpackedRequest: Sendable, Equatable {
    public let requestedAt: Date
    public let pathHash: Data
    public let data: Data

    /// Decode the plaintext of a REQUEST-context packet.
    ///
    /// Size is checked before unpacking, not after: the point of a ceiling is
    /// to avoid doing work proportional to what a stranger sent.
    public static func decode(_ plaintext: Data,
                              maxSize: Int = RequestHandlerRegistry.maxRequestSize)
    throws -> UnpackedRequest {
        guard plaintext.count <= maxSize else {
            throw IncomingRequestError.tooLarge(plaintext.count)
        }
        guard case .array(let parts) = try unpackMsgPack(plaintext), parts.count >= 3 else {
            throw IncomingRequestError.malformed("request is not a three-element array")
        }

        let requestedAt: Double
        switch parts[0] {
        case .double(let d): requestedAt = d
        case .float(let f): requestedAt = Double(f)
        case .int(let i): requestedAt = Double(i)
        case .uint(let u): requestedAt = Double(u)
        default: throw IncomingRequestError.malformed("requested_at is not a number")
        }

        guard case .binary(let pathHash) = parts[1] else {
            throw IncomingRequestError.malformed("path hash is not binary")
        }

        // The payload is whatever the caller packed. Binary is the common case;
        // anything else is handed back re-packed rather than refused, so a
        // handler expecting msgpack sees what was sent.
        let data: Data
        switch parts[2] {
        case .binary(let d): data = d
        case .null: data = Data()
        default: data = packMsgPack(parts[2])
        }

        return UnpackedRequest(
            requestedAt: Date(timeIntervalSince1970: requestedAt),
            pathHash: pathHash,
            data: data)
    }
}
