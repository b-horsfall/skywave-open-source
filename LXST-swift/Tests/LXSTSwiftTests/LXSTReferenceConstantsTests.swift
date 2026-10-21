// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  LXSTReferenceConstantsTests.swift
//  LXSTSwiftTests
//
//  Every constant in `LXSTConstants` that decides what goes on the wire, pinned
//  to the value in markqvist/LXST.
//
//  These were "documented entirely by unverifiable citation" — each carried a
//  `Python Telephony.py:25` style reference and nobody had checked one, so
//  calls had only ever been tested Skywave-to-Skywave, where both ends share
//  whatever this file says and any error cancels out. The first call to a
//  Sideband user would have been the first real test.
//
//  Checking them found one: `LATENCY_ULTRA_LOW` is 0x70 and `LATENCY_LOW` is
//  0x80 in the reference, and this port had them the other way round. On a call
//  to a non-Skywave peer the two profiles read as each other and the two ends
//  run different frame timings.
//
//  The values below are transcribed from LXST at the commit these were verified
//  against. When a constant here disagrees with the reference, the reference is
//  right — that is the whole point of the file.
//

import XCTest
@testable import LXSTSwift

final class LXSTReferenceConstantsTests: XCTestCase {

    // MARK: - Wire fields (Network.py:10-11)

    func testWireFieldKeys() {
        XCTAssertEqual(LXSTField.signalling, 0x00)
        XCTAssertEqual(LXSTField.frames, 0x01)
    }

    // MARK: - Codec headers (Codecs/__init__.py:8-11)

    func testCodecTypeHeaders() {
        XCTAssertEqual(LXSTCodecType.null.rawValue, 0xFF)
        XCTAssertEqual(LXSTCodecType.raw.rawValue, 0x00)
        XCTAssertEqual(LXSTCodecType.opus.rawValue, 0x01)
        XCTAssertEqual(LXSTCodecType.codec2.rawValue, 0x02)
    }

    // MARK: - Codec2 (Codecs/Codec2.py:25-31)

    func testCodec2ModeHeaders() {
        let expected: [Codec2Mode: UInt8] = [
            .codec2_700C: 0x00, .codec2_1200: 0x01, .codec2_1300: 0x02,
            .codec2_1400: 0x03, .codec2_1600: 0x04, .codec2_2400: 0x05,
            .codec2_3200: 0x06,
        ]
        for (mode, byte) in expected {
            XCTAssertEqual(mode.rawValue, byte, "\(mode) header")
        }
    }

    func testCodec2RunsAtEightKilohertz() {
        XCTAssertEqual(Codec2Mode.inputRate, 8000)
        XCTAssertEqual(Codec2Mode.outputRate, 8000)
    }

    // MARK: - Opus profiles (Codecs/Opus.py:15-23, 44-85)

    func testOpusProfileBytes() {
        let expected: [OpusProfile: UInt8] = [
            .voiceLow: 0x00, .voiceMedium: 0x01, .voiceHigh: 0x02, .voiceMax: 0x03,
            .audioMin: 0x04, .audioLow: 0x05, .audioMedium: 0x06,
            .audioHigh: 0x07, .audioMax: 0x08,
        ]
        for (profile, byte) in expected {
            XCTAssertEqual(profile.rawValue, byte, "\(profile) byte")
        }
    }

    func testOpusSampleRates() {
        let expected: [OpusProfile: Int] = [
            .voiceLow: 8000, .voiceMedium: 24000, .voiceHigh: 48000, .voiceMax: 48000,
            .audioMin: 8000, .audioLow: 12000, .audioMedium: 24000,
            .audioHigh: 48000, .audioMax: 48000,
        ]
        for (profile, rate) in expected {
            XCTAssertEqual(profile.sampleRate, rate, "\(profile) sample rate")
        }
    }

    func testOpusChannelCounts() {
        let expected: [OpusProfile: Int] = [
            .voiceLow: 1, .voiceMedium: 1, .voiceHigh: 1, .voiceMax: 2,
            .audioMin: 1, .audioLow: 1, .audioMedium: 2, .audioHigh: 2, .audioMax: 2,
        ]
        for (profile, channels) in expected {
            XCTAssertEqual(profile.channels, channels, "\(profile) channels")
        }
    }

    func testOpusBitrateCeilings() {
        let expected: [OpusProfile: Int] = [
            .voiceLow: 6000, .voiceMedium: 8000, .voiceHigh: 16000, .voiceMax: 32000,
            .audioMin: 8000, .audioLow: 14000, .audioMedium: 28000,
            .audioHigh: 56000, .audioMax: 128000,
        ]
        for (profile, ceiling) in expected {
            XCTAssertEqual(profile.bitrateCeiling, ceiling, "\(profile) ceiling")
        }
    }

    func testOpusApplications() {
        for profile in [OpusProfile.voiceLow, .voiceMedium, .voiceHigh, .voiceMax] {
            XCTAssertEqual(profile.application, "voip", "\(profile)")
        }
        for profile in [OpusProfile.audioMin, .audioLow, .audioMedium, .audioHigh, .audioMax] {
            XCTAssertEqual(profile.application, "audio", "\(profile)")
        }
    }

    /// `max_bytes_per_frame = ceil((bitrate_ceiling/8) * (frame_duration_ms/1000))`
    /// — Opus.py:96-97.
    func testMaxBytesPerFrameMatchesTheReferenceFormula() {
        for profile in OpusProfile.allCases {
            for ms in [2.5, 5, 10, 20, 40, 60] as [Double] {
                let expected = Int((Double(profile.bitrateCeiling) / 8.0 * ms / 1000.0).rounded(.up))
                XCTAssertEqual(profile.maxBytesPerFrame(frameDurationMs: ms), expected,
                               "\(profile) at \(ms)ms")
            }
        }
    }

    // MARK: - Signalling (Primitives/Telephony.py:102-110)

    func testSignallingCodes() {
        let expected: [LXSTSignal: UInt8] = [
            .busy: 0x00, .rejected: 0x01, .calling: 0x02, .available: 0x03,
            .ringing: 0x04, .connecting: 0x05, .established: 0x06,
        ]
        for (signal, byte) in expected {
            XCTAssertEqual(signal.rawValue, byte, "\(signal)")
        }
        XCTAssertEqual(LXSTSignal.preferredProfile, 0xFF)
        XCTAssertEqual(LXSTSignal.autoStatusCodes,
                       [.calling, .available, .ringing, .connecting, .established])
    }

    // MARK: - Telephony profiles (Primitives/Telephony.py:18-28)

    /// **The one that was wrong.**
    ///
    /// `LATENCY_ULTRA_LOW = 0x70` and `LATENCY_LOW = 0x80`. This port had them
    /// swapped, so a call to any non-Skywave LXST peer negotiated one profile
    /// and ran the other's frame timing.
    func testTelephonyProfileBytes() {
        let expected: [TelephonyProfile: UInt8] = [
            .bandwidthUltraLow: 0x10,
            .bandwidthVeryLow: 0x20,
            .bandwidthLow: 0x30,
            .qualityMedium: 0x40,
            .qualityHigh: 0x50,
            .qualityMax: 0x60,
            .latencyUltraLow: 0x70,
            .latencyLow: 0x80,
        ]
        for (profile, byte) in expected {
            XCTAssertEqual(profile.rawValue, byte, "\(profile) byte")
        }
    }

    func testTheDefaultProfileIsMediumQuality() {
        XCTAssertEqual(TelephonyProfile.defaultProfile, .qualityMedium)
        XCTAssertEqual(TelephonyProfile.defaultProfile.rawValue, 0x40)
    }

    func testFrameTimes() {
        let expected: [TelephonyProfile: Int] = [
            .bandwidthUltraLow: 400, .bandwidthVeryLow: 320, .bandwidthLow: 200,
            .qualityMedium: 60, .qualityHigh: 60, .qualityMax: 60,
            .latencyLow: 20, .latencyUltraLow: 10,
        ]
        for (profile, ms) in expected {
            XCTAssertEqual(profile.frameTimeMs, ms, "\(profile) frame time")
        }
    }

    /// A profile's frame time and its byte have to agree *across the wire*, and
    /// that is the property the swap broke. Stated as the pairing a peer sees:
    /// this byte means this many milliseconds.
    func testTheWireByteImpliesTheFrameTime() {
        XCTAssertEqual(TelephonyProfile(rawValue: 0x70)?.frameTimeMs, 10,
                       "0x70 is LATENCY_ULTRA_LOW, which is 10ms frames")
        XCTAssertEqual(TelephonyProfile(rawValue: 0x80)?.frameTimeMs, 20,
                       "0x80 is LATENCY_LOW, which is 20ms frames")
    }

    func testProfileCodecs() {
        for profile in [TelephonyProfile.bandwidthUltraLow, .bandwidthVeryLow, .bandwidthLow] {
            XCTAssertEqual(profile.codecType, .codec2, "\(profile)")
        }
        for profile in [TelephonyProfile.qualityMedium, .qualityHigh, .qualityMax,
                        .latencyLow, .latencyUltraLow] {
            XCTAssertEqual(profile.codecType, .opus, "\(profile)")
        }
    }

    func testCodec2ModesPerProfile() {
        XCTAssertEqual(TelephonyProfile.bandwidthUltraLow.codec2Mode, .codec2_700C)
        XCTAssertEqual(TelephonyProfile.bandwidthVeryLow.codec2Mode, .codec2_1600)
        XCTAssertEqual(TelephonyProfile.bandwidthLow.codec2Mode, .codec2_3200)
    }

    func testOpusProfilesPerTelephonyProfile() {
        XCTAssertEqual(TelephonyProfile.qualityMedium.opusProfile, .voiceMedium)
        XCTAssertEqual(TelephonyProfile.qualityHigh.opusProfile, .voiceHigh)
        XCTAssertEqual(TelephonyProfile.qualityMax.opusProfile, .voiceMax)
        XCTAssertEqual(TelephonyProfile.latencyLow.opusProfile, .voiceMedium)
        XCTAssertEqual(TelephonyProfile.latencyUltraLow.opusProfile, .voiceMedium)
    }

    func testAbbreviations() {
        let expected: [TelephonyProfile: String] = [
            .bandwidthUltraLow: "ULBW", .bandwidthVeryLow: "VLBW", .bandwidthLow: "LBW",
            .qualityMedium: "MQ", .qualityHigh: "HQ", .qualityMax: "SHQ",
            .latencyLow: "LL", .latencyUltraLow: "ULL",
        ]
        for (profile, abbreviation) in expected {
            XCTAssertEqual(profile.abbreviation, abbreviation, "\(profile)")
        }
    }

    /// Rotation follows `available_profiles()` (Telephony.py:32-40), which is
    /// ordered by *name* and not by byte — LATENCY_LOW (0x80) comes before
    /// LATENCY_ULTRA_LOW (0x70). `nextProfile` walks `allCases`, so the
    /// declaration order in the enum is load-bearing.
    func testProfileRotationFollowsTheReferenceOrder() {
        XCTAssertEqual(
            TelephonyProfile.allCases,
            [.bandwidthUltraLow, .bandwidthVeryLow, .bandwidthLow,
             .qualityMedium, .qualityHigh, .qualityMax,
             .latencyLow, .latencyUltraLow]
        )
        XCTAssertEqual(TelephonyProfile.qualityMax.nextProfile, .latencyLow)
        XCTAssertEqual(TelephonyProfile.latencyLow.nextProfile, .latencyUltraLow)
        XCTAssertEqual(TelephonyProfile.latencyUltraLow.nextProfile, .bandwidthUltraLow,
                       "The rotation wraps")
    }
}
