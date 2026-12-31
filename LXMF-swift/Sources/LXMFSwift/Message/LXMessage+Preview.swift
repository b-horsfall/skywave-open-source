//
//  LXMessage+Preview.swift
//  LXMFSwift
//

import Foundation

extension LXMessage {
    /// The one line a conversation list shows for a message: its text, or what
    /// it carries when it has no text. Nil when there is nothing to show, such
    /// as a message that only holds telemetry or a reaction.
    public static func preview(content: Data, fields: [UInt8: Any]?) -> String? {
        if let text = String(data: content, encoding: .utf8), !text.isEmpty {
            return String(text.prefix(100))
        }
        guard let fields else { return nil }
        // Shapes come from the network, so each is checked before it counts.
        if let image = fields[FIELD_IMAGE] as? [Any], image.count >= 2 { return "Photo" }
        if let audio = fields[FIELD_AUDIO] as? [Any], audio.count >= 2 { return "Voice Message" }
        if let files = fields[FIELD_FILE_ATTACHMENTS] as? [Any],
           let first = files.lazy.compactMap({ $0 as? [Any] }).first(where: { $0.count >= 2 }) {
            return filePreview(named: first[0] as? String)
        }
        return nil
    }

    /// What to call an attached file in one line. A picture or video says so,
    /// because a camera's own file name tells the reader nothing.
    public static func filePreview(named name: String?) -> String {
        // The sender chose the name. Control and format characters go, so it
        // can't break the line or reverse the text around it. A long gap
        // becomes one space, so it can't push the ending out of view.
        let readable = String(String.UnicodeScalarView((name ?? "").unicodeScalars.filter {
            $0.properties.generalCategory != .control && $0.properties.generalCategory != .format
        }))
        let shown = readable.split(whereSeparator: { character in
            character.unicodeScalars.allSatisfy { $0.properties.isWhitespace || blanks.contains($0) }
        }).joined(separator: " ")
        switch (shown as NSString).pathExtension.lowercased() {
        case "jpg", "jpeg", "png", "gif", "heic", "heif", "webp", "tiff", "bmp": return "Photo"
        case "mp4", "mov", "m4v": return "Video"
        default: return shown.isEmpty ? "File" : shortened(shown)
        }
    }

    /// Cut in the middle, to about the width of a list row, so the type at the
    /// end still shows.
    private static func shortened(_ name: String) -> String {
        name.count <= 40 ? name : name.prefix(26) + "\u{2026}" + name.suffix(13)
    }

    /// Letters and symbols that draw as empty space without counting as it.
    private static let blanks: Set<Unicode.Scalar> = [
        "\u{115F}", "\u{1160}", "\u{2800}", "\u{3164}", "\u{FFA0}",
    ]
}
