//
//  ResourcePayload.swift
//  ReticulumSwift
//
//  What an outbound transfer sends: bytes already in memory, or a file read
//  one segment at a time.
//
//  Python's Resource takes either, and reads a file by seeking to each
//  segment as it comes up (Resource.py:302-313). `.file` is that. Holding a
//  file as mapped `Data` for the length of a transfer instead meant that a
//  file cut short underneath it took the process down on the next read, and
//  a transfer over LoRa can last hours.
//

import Foundation

public enum ResourcePayload: Sendable, Equatable {
    case data(Data)

    /// A file, as it was when the transfer was offered. A segment is read
    /// when it is about to be sent; if the file is no longer this size, or
    /// has been written to since, the read throws and the transfer fails.
    case file(URL, size: Int, modified: Date?)

    /// The file at `url` as it is now, or nil when it cannot be read.
    public static func file(at url: URL) -> ResourcePayload? {
        guard let (size, modified) = stat(url) else { return nil }
        return .file(url, size: size, modified: modified)
    }

    /// Asked of the filesystem each time. A `URL` keeps the resource values
    /// it has been asked for, and would go on reporting the old size.
    private static func stat(_ url: URL) -> (size: Int, modified: Date?)? {
        guard let attributes = try? FileManager.default.attributesOfItem(atPath: url.path),
              let size = (attributes[.size] as? NSNumber)?.intValue else { return nil }
        return (size, attributes[.modificationDate] as? Date)
    }

    public var count: Int {
        switch self {
        case .data(let data): return data.count
        case .file(_, let size, _): return size
        }
    }

    /// The bytes at `range`, counted from the start of the payload.
    public func read(_ range: Range<Int>) throws -> Data {
        switch self {
        case .data(let data):
            return data[data.startIndex + range.lowerBound ..< data.startIndex + range.upperBound]

        case .file(let url, let size, let modified):
            guard let now = Self.stat(url), now.size == size, now.modified == modified else {
                throw ResourceError.sourceChanged
            }
            let handle = try FileHandle(forReadingFrom: url)
            defer { try? handle.close() }
            try handle.seek(toOffset: UInt64(range.lowerBound))
            let bytes = try handle.read(upToCount: range.count) ?? Data()
            // Cut short between the check and the read.
            guard bytes.count == range.count else { throw ResourceError.sourceChanged }
            return bytes
        }
    }
}
