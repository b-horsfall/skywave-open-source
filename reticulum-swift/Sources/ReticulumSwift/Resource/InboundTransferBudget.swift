// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  InboundTransferBudget.swift
//  ReticulumSwift
//
//  How much incoming data a set of links may hold in memory between them.
//
//  Python spools a split transfer to a file as it arrives (Resource.py:712),
//  so only its size on disk matters there. This port holds it in memory until
//  the last segment, so the size of one transfer and the total across every
//  link both need a ceiling.
//

import Foundation
#if (os(iOS) && !targetEnvironment(macCatalyst)) || os(tvOS) || os(watchOS) || os(visionOS)
import os
#endif

/// Shared by every link it is given to. What it counts is what is held now,
/// not what has been advertised: an advertisement is one packet, so counting
/// it in full would let a sender that never sends a byte use up the room.
public final class InboundTransferBudget: @unchecked Sendable {

    public enum Decision: Sendable, Equatable {
        case accept
        /// Never acceptable: past the size limit, or an advertisement whose
        /// numbers don't agree. The sender is told no.
        case refuse
        /// Fine by itself, but there is no room now. The sender is told
        /// nothing, so it asks again and then retries later. A reject would
        /// make LXMF give the message up for good.
        case noRoom
    }

    /// The largest whole transfer, uncompressed.
    public let maxTransferBytes: Int
    /// The most held at once, across every link.
    public let maxTotalBytes: Int
    /// While in the background, a transfer starts only if it would fit in
    /// this. One already under way is left to finish.
    public let maxBackgroundBytes: Int

    /// Left free for everything else the app does.
    static let reserveBytes = 32_000_000

    /// What taking one byte costs at the peak, once a message is assembled,
    /// unpacked and stored. Measured on Linux with a 95 MB LXMF message from
    /// Python: 32 MB of memory in use before it, 591 MB at the peak.
    static let memoryPerByte = 6

    private let availableMemory: @Sendable () -> Int?
    private let lock = NSLock()
    private var held: [UUID: Int] = [:]
    private var foreground = true

    /// - Parameter availableMemory: how much more memory this process may use,
    ///   nil when the system doesn't say.
    public init(maxTransferBytes: Int, maxTotalBytes: Int, maxBackgroundBytes: Int? = nil,
                availableMemory: @escaping @Sendable () -> Int? = InboundTransferBudget.systemAvailableMemory) {
        self.maxTransferBytes = maxTransferBytes
        self.maxTotalBytes = maxTotalBytes
        self.maxBackgroundBytes = maxBackgroundBytes ?? maxTotalBytes
        self.availableMemory = availableMemory
    }

    /// What iOS will still let this process allocate. It answers 0 where there
    /// is no limit to report, which is "don't know" and not "none left".
    public static let systemAvailableMemory: @Sendable () -> Int? = {
        #if (os(iOS) && !targetEnvironment(macCatalyst)) || os(tvOS) || os(watchOS) || os(visionOS)
        let bytes = os_proc_available_memory()
        return bytes > 0 ? bytes : nil
        #else
        return nil
        #endif
    }

    /// Bytes held now, across every link.
    public var totalHeld: Int {
        lock.lock(); defer { lock.unlock() }
        return held.values.reduce(0, +)
    }

    public func setForeground(_ foreground: Bool) {
        lock.lock(); defer { lock.unlock() }
        self.foreground = foreground
    }

    /// The data an advertised segment carries: a full one, except for the last
    /// (Resource.py:301-318). `size` includes any metadata.
    static func segmentBytes(of advertisement: ResourceAdvertisement) -> Int {
        let full = ResourceConstants.MAX_EFFICIENT_SIZE
        guard advertisement.segmentIndex == advertisement.totalSegments else {
            return min(advertisement.dataSize, full)
        }
        return max(0, min(advertisement.dataSize - (advertisement.segmentIndex - 1) * full, full))
    }

    /// Decide on one advertised segment, and hold room for it if it's accepted.
    ///
    /// - Parameters:
    ///   - linkHolds: what the link holds already, without this segment.
    ///   - isContinuing: earlier segments of the same transfer are held.
    func decide(on advertisement: ResourceAdvertisement, link: UUID,
                linkHolds: Int, isContinuing: Bool) -> Decision {
        let size = advertisement.dataSize
        guard size >= 0, size <= maxTransferBytes else { return .refuse }
        // The link drops a transfer that grows past `size`, so with the count
        // held to what the size needs, `size` is the most that can arrive.
        guard advertisement.totalSegments >= 1,
              advertisement.totalSegments <= Resource.segmentCount(forTotalSize: size),
              advertisement.segmentIndex >= 1,
              advertisement.segmentIndex <= advertisement.totalSegments else { return .refuse }
        let segment = Self.segmentBytes(of: advertisement)
        // Encryption adds under 100 bytes, and a sender that compresses what
        // doesn't compress adds about 1%.
        guard advertisement.transferSize <= segment + segment / 50 + 1024 else { return .refuse }

        let free = availableMemory()
        lock.lock(); defer { lock.unlock() }
        let others = held.reduce(0) { $1.key == link ? $0 : $0 + $1.value }
        guard others + linkHolds + segment <= maxTotalBytes else { return .noRoom }
        if !isContinuing, !foreground, others + linkHolds + size > maxBackgroundBytes { return .noRoom }
        let needs = isContinuing ? segment : size * Self.memoryPerByte
        if let free, free < Self.reserveBytes + needs { return .noRoom }
        held[link] = linkHolds + segment
        return .accept
    }

    /// What a link holds now. Zero forgets it.
    func setHeld(_ bytes: Int, by link: UUID) {
        lock.lock(); defer { lock.unlock() }
        held[link] = bytes > 0 ? bytes : nil
    }
}
