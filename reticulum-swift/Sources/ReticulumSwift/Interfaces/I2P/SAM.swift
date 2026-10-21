//
//  SAM.swift
//  ReticulumSwift
//
//  A client for the SAM v3 bridge an I2P router exposes (i2pd, Java I2P).
//
//  Written from the SAM v3 specification (https://geti2p.net/en/docs/api/samv3)
//  with Python RNS's bundled i2plib as the behavioural reference for which
//  commands a Reticulum peer sends and in what order. No router is embedded:
//  this talks to one somebody runs elsewhere.
//

import CryptoKit
import Foundation
import Network

// MARK: - Router address

/// Where an I2P router's SAM bridge listens.
public struct I2PRouter: Codable, Sendable, Equatable, Hashable {
    /// The spec's "default SAM port".
    public static let defaultPort: UInt16 = 7656

    public var host: String
    public var port: UInt16

    public init(host: String, port: UInt16 = I2PRouter.defaultPort) {
        self.host = host.trimmingCharacters(in: .whitespacesAndNewlines)
        self.port = port
    }
}

// MARK: - Replies

/// One line from the bridge: `HELLO REPLY RESULT=OK VERSION=3.1`.
public struct SAMReply: Equatable, Sendable {
    public let command: String
    public let action: String
    public let options: [String: String]

    public var result: String? { options["RESULT"] }
    public var isOK: Bool { result == "OK" }

    /// Nil for anything that is not two words followed by `KEY=value` pairs.
    ///
    /// Values may be double-quoted and contain spaces (`MESSAGE="no such
    /// session"`), with `\"` for a quote inside one, per the spec's
    /// authorization section.
    public init?(_ line: String) {
        var tokens: [String] = []
        var current = ""
        var inQuotes = false
        var escaped = false
        for character in line.trimmingCharacters(in: .whitespacesAndNewlines) {
            if escaped { current.append(character); escaped = false; continue }
            if inQuotes, character == "\\" { escaped = true; continue }
            if character == "\"" { inQuotes.toggle(); continue }
            if character == " ", !inQuotes {
                if !current.isEmpty { tokens.append(current); current = "" }
                continue
            }
            current.append(character)
        }
        if !current.isEmpty { tokens.append(current) }

        guard tokens.count >= 2 else { return nil }
        command = tokens[0]
        action = tokens[1]
        var options: [String: String] = [:]
        for token in tokens.dropFirst(2) {
            guard let equals = token.firstIndex(of: "=") else { continue }
            options[String(token[..<equals])] = String(token[token.index(after: equals)...])
        }
        self.options = options
    }
}

// MARK: - Errors

/// Everything that can stop an I2P connection, as a sentence worth showing.
public enum SAMError: Error, Equatable, Sendable, LocalizedError {
    /// No TCP connection to the router. A router with SAM switched off looks
    /// exactly like this: nothing is listening on the port.
    case routerUnreachable(host: String, port: UInt16)
    /// Something answered, and it was not a SAM bridge.
    case notSAM(host: String, port: UInt16)
    /// `HELLO REPLY RESULT=NOVERSION`.
    case versionUnsupported
    case cantReachPeer
    case peerNotFound
    case invalidKey
    case timeout
    case duplicated
    case invalidSession
    /// `RESULT=I2P_ERROR`, with the router's own MESSAGE when it sent one.
    case routerError(message: String?)
    /// A RESULT this client has no wording for.
    case unknown(result: String)
    /// The router stopped answering.
    case noAnswer
    /// The router closed the connection mid-conversation.
    case closed
    case invalidDestination
    /// Nothing to connect through: no router has been entered.
    case noRouter

    /// The spec's RESULT values, mapped.
    public init(result: String, message: String? = nil) {
        switch result {
        case "CANT_REACH_PEER": self = .cantReachPeer
        case "PEER_NOT_FOUND", "KEY_NOT_FOUND", "LEASESET_NOT_FOUND": self = .peerNotFound
        case "INVALID_KEY": self = .invalidKey
        case "TIMEOUT": self = .timeout
        case "DUPLICATED_ID", "DUPLICATED_DEST": self = .duplicated
        case "INVALID_ID": self = .invalidSession
        case "NOVERSION": self = .versionUnsupported
        case "I2P_ERROR": self = .routerError(message: message.flatMap { $0.isEmpty ? nil : $0 })
        default: self = .unknown(result: result)
        }
    }

    public var errorDescription: String? {
        switch self {
        case .routerUnreachable(let host, let port):
            return "Couldn't reach an I2P router at \(host):\(port). Check the address, that the router is running, and that SAM is turned on in it."
        case .notSAM(let host, let port):
            return "\(host):\(port) answered, but not as an I2P router's SAM bridge. Check the port. SAM is usually 7656."
        case .versionUnsupported:
            return "That I2P router is too old for Skywave. It needs SAM 3.1 or later."
        case .cantReachPeer:
            return "The I2P router found that node but couldn't reach it. It may be offline."
        case .peerNotFound:
            return "The I2P router couldn't find that address. Check it's typed correctly. A router that has just started can need a few minutes first."
        case .invalidKey:
            return "The I2P router says that address isn't valid."
        case .timeout:
            return "The I2P router timed out reaching that node. Tunnels can take a few minutes to build."
        case .duplicated:
            return "The I2P router says this address is already in use. Another app or device may be using it."
        case .invalidSession:
            return "The I2P router dropped Skywave's session."
        case .routerError(let message):
            return message.map { "The I2P router reported a problem: \($0)" }
                ?? "The I2P router reported a problem and didn't say what."
        case .unknown(let result):
            return "The I2P router answered with something Skywave doesn't understand (\(result))."
        case .noAnswer:
            return "The I2P router stopped answering."
        case .closed:
            return "The I2P router closed the connection."
        case .invalidDestination:
            return "That isn't an I2P address. It should end in .b32.i2p."
        case .noRouter:
            return "I2P needs a router to connect through, and none is set. Add yours under Connections, in I2P."
        }
    }
}

// MARK: - Addresses

/// The two spellings of an I2P destination a Reticulum node is published under.
public enum I2PAddress {
    private static let base32Alphabet = Array("abcdefghijklmnopqrstuvwxyz234567")

    /// The address tidied for use, or nil if it is not one.
    ///
    /// - `<52 base32 characters>.b32.i2p` — the hash of a destination, which is
    ///   what directories and Python's own log line publish. 56 or more
    ///   characters is the extended form for blinded destinations, which the
    ///   spec says both routers resolve the same way.
    /// - 516 or more characters of I2P's base64 alphabet — a full destination.
    public static func normalized(_ text: String) -> String? {
        let trimmed = text.trimmingCharacters(in: .whitespacesAndNewlines)
        let lowered = trimmed.lowercased()
        if lowered.hasSuffix(".b32.i2p") {
            let hash = lowered.dropLast(".b32.i2p".count)
            guard hash.count == 52 || hash.count >= 56,
                  hash.allSatisfy({ base32Alphabet.contains($0) }) else { return nil }
            return lowered
        }
        // Case matters in base64, so the original is returned.
        guard trimmed.count >= 516, decode(trimmed) != nil else { return nil }
        return trimmed
    }

    public static func isB32(_ address: String) -> Bool { address.hasSuffix(".b32.i2p") }

    /// I2P's base64: the standard alphabet with `-` and `~` for `+` and `/`.
    static func decode(_ base64: String) -> Data? {
        guard base64.allSatisfy({ $0.isASCII && ($0.isLetter || $0.isNumber || "-~=".contains($0)) }) else { return nil }
        return Data(base64Encoded: base64
            .replacingOccurrences(of: "-", with: "+")
            .replacingOccurrences(of: "~", with: "/"))
    }

    /// The `.b32.i2p` address of a destination: the SHA-256 of its bytes, in
    /// lowercase base32 without padding.
    ///
    /// Takes either a public destination or the private key blob `DEST
    /// GENERATE` returns, which begins with the destination: 384 bytes of keys,
    /// then a certificate of 3 bytes plus the length in its last two.
    public static func b32(fromBase64 base64: String) -> String? {
        guard let data = decode(base64), data.count >= 387 else { return nil }
        let certificateLength = Int(data[data.startIndex + 385]) << 8 | Int(data[data.startIndex + 386])
        guard data.count >= 387 + certificateLength else { return nil }
        let digest = SHA256.hash(data: data.prefix(387 + certificateLength))

        var output = ""
        var buffer = 0, bits = 0
        for byte in digest {
            buffer = (buffer << 8) | Int(byte)
            bits += 8
            while bits >= 5 {
                output.append(base32Alphabet[(buffer >> (bits - 5)) & 0x1f])
                bits -= 5
            }
        }
        if bits > 0 { output.append(base32Alphabet[(buffer << (5 - bits)) & 0x1f]) }
        return output + ".b32.i2p"
    }
}

// MARK: - Socket

/// One TCP connection to the bridge, read a line at a time.
///
/// SAM v3 uses a socket per job: one holds the session open, and each stream
/// gets its own, which stops being a command channel and becomes the stream
/// once the bridge says `RESULT=OK`.
final class SAMSocket: @unchecked Sendable {
    let connection: NWConnection
    let queue = DispatchQueue(label: "net.reticulum.i2p.sam")
    private let router: I2PRouter
    private var buffer = Data()
    private var timedOut = false

    init(router: I2PRouter) {
        self.router = router
        connection = NWConnection(
            host: NWEndpoint.Host(router.host),
            port: NWEndpoint.Port(integerLiteral: router.port),
            using: .tcp)
    }

    func open(timeout: TimeInterval) async throws {
        let unreachable = SAMError.routerUnreachable(host: router.host, port: router.port)
        try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
            var finished = false
            let finish: (Error?) -> Void = { [connection] error in
                guard !finished else { return }
                finished = true
                connection.stateUpdateHandler = nil
                if let error { connection.cancel(); continuation.resume(throwing: error) }
                else { continuation.resume() }
            }
            connection.stateUpdateHandler = { state in
                switch state {
                case .ready: finish(nil)
                // A refused connection arrives as `.waiting`, not `.failed`.
                // Any other wait (no route yet, or iOS still asking for Local
                // Network access) is left to the timeout.
                case .waiting(let error):
                    if case .posix(.ECONNREFUSED) = error { finish(unreachable) }
                case .failed, .cancelled: finish(unreachable)
                default: break
                }
            }
            connection.start(queue: queue)
            queue.asyncAfter(deadline: .now() + timeout) { finish(unreachable) }
        }
    }

    func send(_ line: String) async throws {
        try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
            connection.send(content: Data(line.utf8), completion: .contentProcessed { error in
                if error == nil { continuation.resume() } else { continuation.resume(throwing: SAMError.closed) }
            })
        }
    }

    /// The next line, without its newline. Nil timeout waits indefinitely,
    /// which is what an accept does.
    func readLine(timeout: TimeInterval?) async throws -> String {
        let deadline = timeout.map { seconds -> DispatchWorkItem in
            let work = DispatchWorkItem { [weak self] in
                self?.timedOut = true
                self?.connection.cancel()
            }
            queue.asyncAfter(deadline: .now() + seconds, execute: work)
            return work
        }
        defer { deadline?.cancel() }

        while true {
            if let line = queue.sync(execute: takeLine) { return line }
            let chunk: Data? = try await withCheckedThrowingContinuation { continuation in
                connection.receive(minimumIncompleteLength: 1, maximumLength: 65536) { data, _, isComplete, error in
                    if let data, !data.isEmpty { continuation.resume(returning: data) }
                    else if isComplete || error != nil { continuation.resume(returning: nil) }
                    else { continuation.resume(returning: Data()) }
                }
            }
            guard let chunk else { throw queue.sync { timedOut } ? SAMError.noAnswer : SAMError.closed }
            // The longest real line is a private key, a few kilobytes.
            let size = queue.sync { buffer.append(chunk); return buffer.count }
            guard size <= 65536 else {
                connection.cancel()
                throw SAMError.notSAM(host: router.host, port: router.port)
            }
        }
    }

    private func takeLine() -> String? {
        guard let newline = buffer.firstIndex(of: 0x0A) else { return nil }
        let line = String(decoding: buffer[buffer.startIndex..<newline], as: UTF8.self)
        buffer.removeSubrange(buffer.startIndex...newline)
        return line
    }

    /// Send a command and parse the one line that answers it.
    func command(_ line: String, timeout: TimeInterval) async throws -> SAMReply {
        try await send(line + "\n")
        guard let reply = SAMReply(try await readLine(timeout: timeout)) else {
            throw SAMError.notSAM(host: router.host, port: router.port)
        }
        return reply
    }

    /// Bytes that arrived behind the last line. Stream data can share a
    /// segment with the status line in front of it.
    func takeBuffered() -> Data {
        queue.sync { defer { buffer = Data() }; return buffer }
    }

    func close() { connection.cancel() }
}

// MARK: - Client

/// The command sequences Skywave needs, and nothing else from the spec.
public enum SAM {

    /// How long each step may take.
    public struct Timeouts: Sendable {
        /// TCP connect to the router and its HELLO reply.
        public var router: TimeInterval = 15
        /// SESSION CREATE. The spec: "the router builds tunnels before
        /// responding … Do not set a short timeout waiting for the response."
        public var session: TimeInterval = 600
        /// NAMING LOOKUP and STREAM CONNECT. The spec puts the router's own
        /// stream connect timeout at "approximately one minute".
        public var stream: TimeInterval = 180
        public init() {}
    }

    /// Connect and shake hands. Returns the socket and the version agreed.
    static func hello(_ router: I2PRouter, maxVersion: String = "3.1", timeout: TimeInterval) async throws -> (SAMSocket, String) {
        let socket = SAMSocket(router: router)
        try await socket.open(timeout: timeout)
        do {
            let reply: SAMReply
            do {
                reply = try await socket.command("HELLO VERSION MIN=3.1 MAX=\(maxVersion)", timeout: timeout)
            } catch SAMError.closed, SAMError.noAnswer {
                // Connected, and then nothing a bridge would say.
                throw SAMError.notSAM(host: router.host, port: router.port)
            }
            guard reply.command == "HELLO" else { throw SAMError.notSAM(host: router.host, port: router.port) }
            guard reply.isOK else { throw SAMError(result: reply.result ?? "", message: reply.options["MESSAGE"]) }
            return (socket, reply.options["VERSION"] ?? "3.1")
        } catch {
            socket.close()
            throw error
        }
    }

    /// The Test button: is there a SAM bridge here, and which version?
    public static func routerVersion(_ router: I2PRouter, timeout: TimeInterval = 15) async throws -> String {
        let (socket, version) = try await hello(router, maxVersion: "3.3", timeout: timeout)
        socket.close()
        return version
    }

    /// Ask the router for a new destination. Returns the private key blob,
    /// base64, which is the only copy there will ever be: whoever holds it is
    /// that address.
    public static func generateDestination(_ router: I2PRouter, timeout: TimeInterval = 15) async throws -> String {
        let (socket, _) = try await hello(router, timeout: timeout)
        defer { socket.close() }
        // "The default is DSA_SHA1, which is NOT what you want. For most
        // applications, please specify SIGNATURE_TYPE=7."
        let reply = try await socket.command("DEST GENERATE SIGNATURE_TYPE=7", timeout: timeout)
        guard reply.command == "DEST", let key = reply.options["PRIV"],
              I2PAddress.b32(fromBase64: key) != nil else {
            throw SAMError.notSAM(host: router.host, port: router.port)
        }
        return key
    }

    static func check(_ reply: SAMReply) throws {
        guard reply.isOK else {
            throw SAMError(result: reply.result ?? "", message: reply.options["MESSAGE"])
        }
    }

    static func sessionID() -> String {
        let letters = Array("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ")
        return "skywave-" + String((0..<8).map { _ in letters.randomElement()! })
    }
}

/// A SAM session and the streams opened on it.
///
/// The session lives exactly as long as its control socket: "SAM sessions live
/// and die with the socket they are associated with." It is kept across stream
/// reconnects, because the spec asks for long-lived sessions and building a
/// tunnel is the slow part.
final class SAMSession: @unchecked Sendable {
    let router: I2PRouter
    let timeouts: SAM.Timeouts
    private let lock = NSLock()
    private var control: SAMSocket?
    private var pending: SAMSocket?
    private var id = ""
    private var cancelled = false
    /// The destination to be reachable at, or nil for a transient one, which
    /// is all an outbound connection needs.
    private let privateKey: String?

    init(router: I2PRouter, timeouts: SAM.Timeouts, privateKey: String? = nil) {
        self.router = router
        self.timeouts = timeouts
        self.privateKey = privateKey
    }

    /// Close everything and make any call in flight throw.
    func cancel() {
        lock.lock()
        cancelled = true
        let sockets = [control, pending]
        control = nil
        pending = nil
        lock.unlock()
        sockets.forEach { $0?.close() }
    }

    private func withLock<T>(_ body: () -> T) -> T {
        lock.lock()
        defer { lock.unlock() }
        return body()
    }

    /// Forget the session, so the next call builds a new one. For a caller
    /// that has learned the session is gone some other way.
    func invalidate() { dropSession() }

    private func dropSession() {
        lock.lock()
        let old = control
        control = nil
        lock.unlock()
        old?.close()
    }

    private func track(_ socket: SAMSocket, asControl: Bool) throws {
        lock.lock()
        defer { lock.unlock() }
        guard !cancelled else { socket.close(); throw SAMError.closed }
        if asControl { control = socket } else { pending = socket }
    }

    /// Create the session now rather than on first use. This is the slow
    /// step: the router builds tunnels before it answers.
    func open() async throws {
        _ = try await session()
    }

    /// Ask for one inbound connection. Returns once the router has agreed to
    /// listen; the socket then delivers a line naming the caller whenever
    /// somebody connects, which may be never.
    func beginAccept() async throws -> SAMSocket {
        _ = try await session()
        let (socket, _) = try await SAM.hello(router, timeout: timeouts.router)
        try track(socket, asControl: false)
        do {
            let status = try await socket.command(
                "STREAM ACCEPT ID=\(withLock { id }) SILENT=false", timeout: timeouts.stream)
            try SAM.check(status)
        } catch {
            socket.close()
            if (error as? SAMError) == .invalidSession { dropSession() }
            throw error
        }
        return socket
    }

    /// The control socket, creating the session on first use.
    private func session() async throws -> SAMSocket {
        if let existing = withLock({ control }) { return existing }

        let (socket, _) = try await SAM.hello(router, timeout: timeouts.router)
        try track(socket, asControl: true)
        let id = SAM.sessionID()
        do {
            // SIGNATURE_TYPE=7 because "the default is DSA_SHA1, which is NOT
            // what you want", and it applies to TRANSIENT only.
            let destination = privateKey ?? "TRANSIENT SIGNATURE_TYPE=7"
            let reply = try await socket.command(
                "SESSION CREATE STYLE=STREAM ID=\(id) DESTINATION=\(destination)",
                timeout: timeouts.session)
            try SAM.check(reply)
        } catch {
            dropSession()
            throw error
        }
        withLock { self.id = id }
        return socket
    }

    /// Open a stream to `address`. Returns the socket, now carrying the stream.
    func connect(to address: String) async throws -> SAMSocket {
        let control = try await session()

        // A .b32.i2p name is resolved to the full destination first, on the
        // session's own socket so the lookup has tunnels to ask through. It
        // doubles as the check that the session is still there.
        var destination = address
        if I2PAddress.isB32(address) {
            let lookup: SAMReply
            do {
                lookup = try await control.command("NAMING LOOKUP NAME=\(address)", timeout: timeouts.stream)
            } catch {
                // The control socket itself failed, so the session is gone.
                dropSession()
                throw error
            }
            // A name the router cannot find says nothing about the session.
            // i2pd 2.61 answers INVALID_KEY, not KEY_NOT_FOUND, for a
            // well-formed .b32 address it cannot resolve (seen against a real
            // router: a node that was offline, and one whose address was a few
            // seconds old). The address already passed `isB32`, so here that
            // reply means "not found", and saying "isn't valid" sends people
            // to retype an address that was right.
            do { try SAM.check(lookup) } catch SAMError.invalidKey { throw SAMError.peerNotFound }
            guard let value = lookup.options["VALUE"] else { throw SAMError.peerNotFound }
            destination = value
        }

        let (stream, _) = try await SAM.hello(router, timeout: timeouts.router)
        try track(stream, asControl: false)
        do {
            let status = try await stream.command(
                "STREAM CONNECT ID=\(withLock { id }) DESTINATION=\(destination) SILENT=false",
                timeout: timeouts.stream)
            try SAM.check(status)
        } catch {
            stream.close()
            // The session is kept through a peer that cannot be reached: the
            // spec asks for long-lived sessions, and its tunnels are the slow
            // part. Only the router saying the session is unknown ends it.
            if (error as? SAMError) == .invalidSession { dropSession() }
            throw error
        }
        return stream
    }
}
