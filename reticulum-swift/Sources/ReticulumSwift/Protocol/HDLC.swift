// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  HDLC.swift
//  ReticulumSwift
//
//  HDLC-like framing for TCP transport.
//  Based on Python RNS TCPInterface.py implementation.
//

import Foundation

/// HDLC-like framing for Reticulum TCP transport.
///
/// Uses flag bytes (0x7E) to delimit frames and escape sequences for
/// special bytes in the payload. Unlike standard HDLC, does NOT use CRC
/// for TCP transport (TCP provides reliability).
public enum HDLC {

    /// Frame delimiter flag byte
    public static let FLAG = HDLCConstants.FLAG

    /// Escape byte
    public static let ESC = HDLCConstants.ESC

    /// XOR mask for escaped bytes
    public static let ESC_MASK = HDLCConstants.ESC_MASK

    // MARK: - Encoding

    /// Escape special bytes in data for HDLC framing.
    ///
    /// CRITICAL: Escape order matters!
    /// 1. Escape ESC bytes (0x7D) FIRST -> becomes [0x7D, 0x5D]
    /// 2. Then escape FLAG bytes (0x7E) -> becomes [0x7D, 0x5E]
    ///
    /// Reversing this order creates incorrect frames because escaping
    /// FLAG first would create new ESC bytes that wouldn't be handled.
    ///
    /// - Parameter data: Raw data to escape
    /// - Returns: Data with special bytes escaped
    public static func escape(_ data: Data) -> Data {
        encoded(data, flagged: false)
    }

    /// `data` with the special bytes escaped, between two flags if `flagged`.
    ///
    /// Counts first, so the result is one allocation of the right size, and
    /// writes through raw memory: this runs over every byte sent over TCP.
    private static func encoded(_ data: Data, flagged: Bool) -> Data {
        data.withUnsafeBytes { (source: UnsafeRawBufferPointer) -> Data in
            var special = 0
            for byte in source where byte == ESC || byte == FLAG { special += 1 }

            var result = Data(count: source.count + special + (flagged ? 2 : 0))
            result.withUnsafeMutableBytes { (target: UnsafeMutableRawBufferPointer) in
                var out = 0
                if flagged {
                    target[0] = FLAG
                    target[target.count - 1] = FLAG
                    out = 1
                }
                for byte in source {
                    if byte == ESC || byte == FLAG {
                        target[out] = ESC
                        target[out + 1] = byte ^ ESC_MASK
                        out += 2
                    } else {
                        target[out] = byte
                        out += 1
                    }
                }
            }
            return result
        }
    }

    /// Wrap data in HDLC frame with flag delimiters.
    ///
    /// Frame format: [FLAG] [escaped_data] [FLAG]
    ///
    /// - Parameter data: Raw data to frame
    /// - Returns: Complete HDLC frame
    public static func frame(_ data: Data) -> Data {
        encoded(data, flagged: true)
    }

    // MARK: - Decoding

    /// Unescape HDLC frame content (data between flag delimiters).
    ///
    /// Reverses the escape transformation:
    /// - [0x7D, 0x5D] -> 0x7D (ESC)
    /// - [0x7D, 0x5E] -> 0x7E (FLAG)
    ///
    /// - Parameter data: Escaped frame content (without flag bytes)
    /// - Returns: Unescaped original data
    /// - Throws: `HDLCError.truncatedEscape` if data ends mid-escape
    public static func unescape(_ data: Data) throws -> Data {
        try data.withUnsafeBytes { try unescape($0) }
    }

    private static func unescape(_ source: UnsafeRawBufferPointer) throws -> Data {
        var result = Data(count: source.count)
        var written = 0
        var escapeNext = false
        result.withUnsafeMutableBytes { (target: UnsafeMutableRawBufferPointer) in
            for byte in source {
                if escapeNext {
                    // XOR with mask to recover original byte
                    target[written] = byte ^ ESC_MASK
                    written += 1
                    escapeNext = false
                } else if byte == ESC {
                    // Next byte is escaped
                    escapeNext = true
                } else {
                    target[written] = byte
                    written += 1
                }
            }
        }

        // If we ended expecting an escaped byte, frame is truncated
        if escapeNext {
            throw HDLCError.truncatedEscape
        }

        result.removeLast(source.count - written)
        return result
    }

    /// Extract frames from a buffer of received data.
    ///
    /// Searches for FLAG-delimited frames and extracts them.
    /// Modifies the buffer in-place, removing extracted frames. The last
    /// frame's closing flag stays in the buffer, so a buffer that has given up
    /// a frame holds at least that one byte.
    ///
    /// - Parameter buffer: Mutable buffer of received data
    /// - Returns: Array of unescaped frame contents (may be empty)
    public static func extractFrames(from buffer: inout Data) -> [Data] {
        var frames: [Data] = []

        // Where the last flag read is. Everything before it is done with, but
        // that flag is not: a closing flag is also the next frame's opening
        // flag, as in Python (`frame_buffer = frame_buffer[frame_end:]`,
        // TCPInterface.py:404). Consuming it paired the flags off two by two,
        // so a stream that began mid-frame, or a sender that puts one flag
        // between frames, left every later frame read as the gap between two
        // frames.
        var consumed: Int?

        buffer.withUnsafeBytes { (bytes: UnsafeRawBufferPointer) in
            guard var opening = bytes.firstIndex(of: FLAG) else { return }
            while let closing = bytes[(opening + 1)...].firstIndex(of: FLAG) {
                // Two flags in a row hold nothing. A malformed frame (cut off
                // in an escape) is skipped.
                if closing > opening + 1,
                   let frame = try? unescape(UnsafeRawBufferPointer(rebasing: bytes[(opening + 1)..<closing])) {
                    frames.append(frame)
                }
                opening = closing
                consumed = closing
            }
        }

        // Once, after the last frame: a removal moves everything behind it.
        if let consumed {
            buffer.removeSubrange(buffer.startIndex..<(buffer.startIndex + consumed))
        }
        return frames
    }
}
