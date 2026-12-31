// Copyright (c) 2026 Torlando Tech LLC.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  TicketBook.swift
//  LXMFSwift
//
//  Tickets: the pass that lets a trusted correspondent skip the stamp.
//
//  A recipient who charges a stamp cost can hand a sender sixteen random
//  bytes. A message whose stamp is truncated_hash(ticket + message_id) is then
//  accepted with no proof of work at all. Reference: LXMF/LXMRouter.py
//  `available_tickets`, `generate_ticket`, `remember_ticket`,
//  `get_outbound_ticket`, `get_inbound_tickets`, `clean_available_tickets`;
//  LXMF/LXMessage.py `validate_stamp`, `get_stamp`.
//

import CryptoKit
import Foundation
import os.log

private let ticketLogger = Logger(subsystem: "net.reticulum.lxmf", category: "TicketBook")

/// Every ticket this router holds, in both directions.
///
/// A value type with the clock passed in, so the rules can be tested without
/// waiting three weeks. Keys are hex strings so the whole book is plain JSON.
public struct TicketBook: Codable, Equatable, Sendable {

    public struct Outbound: Codable, Equatable, Sendable {
        public var expires: Double
        public var ticket: Data
    }

    /// Tickets other people gave us, to use when we write to them.
    /// destination -> the one current ticket (Python keeps one per destination).
    public private(set) var outbound: [String: Outbound] = [:]

    /// Tickets we issued, which make a message from that sender valid.
    /// sender -> ticket (hex) -> expiry.
    public private(set) var inbound: [String: [String: Double]] = [:]

    /// When a ticket last reached each destination, so one is not attached to
    /// every message.
    public private(set) var lastDeliveries: [String: Double] = [:]

    public init() {}

    static func key(_ data: Data) -> String {
        data.map { String(format: "%02x", $0) }.joined()
    }

    static func bytes(_ hex: String) -> Data? {
        guard hex.count % 2 == 0 else { return nil }
        var data = Data(capacity: hex.count / 2)
        var index = hex.startIndex
        while index < hex.endIndex {
            let next = hex.index(index, offsetBy: 2)
            guard let byte = UInt8(hex[index ..< next], radix: 16) else { return nil }
            data.append(byte)
            index = next
        }
        return data
    }

    /// A ticket to include in a message to `destination`, or nil when one was
    /// delivered too recently to send another.
    ///
    /// Python `generate_ticket`: nothing inside `TICKET_INTERVAL` of the last
    /// delivery; an issued ticket with more than `TICKET_RENEW` left is reused;
    /// otherwise a new one is made, good for `TICKET_EXPIRY`.
    public mutating func generate(for destination: Data, now: Double,
                                  random: () -> Data = TicketBook.randomTicket) -> Outbound? {
        let peer = Self.key(destination)
        if let last = lastDeliveries[peer], now - last < Double(LXMFConstants.TICKET_INTERVAL) {
            return nil
        }
        for (ticket, expires) in inbound[peer] ?? [:]
        where expires - now > Double(LXMFConstants.TICKET_RENEW) {
            if let bytes = Self.bytes(ticket) { return Outbound(expires: expires, ticket: bytes) }
        }
        let issued = Outbound(expires: now + Double(LXMFConstants.TICKET_EXPIRY), ticket: random())
        inbound[peer, default: [:]][Self.key(issued.ticket)] = issued.expires
        return issued
    }

    public static func randomTicket() -> Data {
        Data((0 ..< LXMFConstants.TICKET_LENGTH).map { _ in UInt8.random(in: .min ... .max) })
    }

    /// Keep a ticket somebody sent us. Python `remember_ticket`.
    public mutating func remember(_ ticket: Data, expires: Double, from source: Data) {
        outbound[Self.key(source)] = Outbound(expires: expires, ticket: ticket)
    }

    /// The ticket to stamp a message to `destination` with, if we hold a live one.
    public func outboundTicket(for destination: Data, now: Double) -> Data? {
        guard let entry = outbound[Self.key(destination)], entry.expires > now else { return nil }
        return entry.ticket
    }

    /// The tickets that make a message from `source` valid right now.
    public func inboundTickets(for source: Data, now: Double) -> [Data] {
        (inbound[Self.key(source)] ?? [:]).compactMap { ticket, expires in
            now < expires ? Self.bytes(ticket) : nil
        }
    }

    /// A message carrying a ticket reached `destination`.
    public mutating func noteDelivered(to destination: Data, now: Double) {
        lastDeliveries[Self.key(destination)] = now
    }

    /// Drop what has expired. Issued tickets get `TICKET_GRACE` beyond their
    /// expiry, for clocks that disagree. Python `clean_available_tickets`.
    public mutating func clean(now: Double) {
        outbound = outbound.filter { $0.value.expires > now }
        for (peer, issued) in inbound {
            let live = issued.filter { now <= $0.value + Double(LXMFConstants.TICKET_GRACE) }
            inbound[peer] = live.isEmpty ? nil : live
        }
    }

    /// The stamp a ticket stands in for: truncated_hash(ticket + message_id).
    public static func stamp(ticket: Data, messageID: Data) -> Data {
        Data(SHA256.hash(data: ticket + messageID).prefix(LXMFConstants.TICKET_LENGTH))
    }
}

// MARK: - The router's use of it

extension LXMRouter {

    /// Set, change or clear what a message must pay to reach this device.
    ///
    /// Python `set_inbound_stamp_cost` (LXMRouter.py:386-400): nil or anything
    /// below 1 clears it, 1 through 254 sets it, 255 and above is refused.
    @discardableResult
    public func setInboundStampCost(_ cost: Int?) -> Bool {
        if let cost, cost >= 255 { return false }
        let applied = cost.flatMap { $0 < 1 ? nil : $0 }
        for (hash, entry) in deliveryDestinations {
            deliveryDestinations[hash] = (entry.0, applied)
        }
        return true
    }

    /// Cross-actor setter for `enforceStamps`.
    public func setEnforceStamps(_ enforce: Bool) {
        enforceStamps = enforce
    }

    /// Whether `message` pays `cost`: by a ticket this device issued to its
    /// sender, or by proof of work. Python `LXMessage.validate_stamp`.
    static func stampMeets(cost: Int, message: LXMessage, tickets: [Data]) -> Bool {
        guard let stamp = message.stamp else { return false }
        if tickets.contains(where: { TicketBook.stamp(ticket: $0, messageID: message.hash) == stamp }) {
            return true
        }
        // Fixed-point bound, and the non-expanded workblock too (LXMF fbcb642).
        return LXStamper.receivedStampValid(stamp: stamp, cost: Double(cost), material: message.hash)
    }

    /// A msgpack number as seconds: Python packs `time.time()` as a float,
    /// and other clients may pack an integer.
    static func seconds(_ value: Any) -> Double? {
        switch value {
        case let value as Double: return value
        case let value as Int64: return Double(value)
        case let value as UInt64: return Double(value)
        case let value as Int: return Double(value)
        default: return nil
        }
    }

    func saveTickets() {
        guard let url = ticketBookURL else { return }
        do {
            try JSONEncoder().encode(tickets).write(to: url, options: .atomic)
        } catch {
            ticketLogger.error("Could not save the ticket book: \(error.localizedDescription, privacy: .public)")
        }
    }
}
