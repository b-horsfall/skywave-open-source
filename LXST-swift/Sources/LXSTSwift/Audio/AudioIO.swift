// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC
//
//
//  AudioIO.swift
//  LXSTSwift
//
//  Real-time audio I/O using AVAudioEngine for iOS/macOS.
//  Captures microphone input and plays back decoded audio.
//
//  Guarded by #if canImport(AVFoundation) for SPM compatibility.
//

#if canImport(AVFoundation)
import AVFoundation
import os.log

private let logger = Logger(subsystem: "com.lxst.swift", category: "AudioIO")

/// Real-time audio I/O using AVAudioEngine.
///
/// Captures microphone audio via input tap and plays decoded audio
/// via AVAudioPlayerNode. Uses a lock-free ring buffer between
/// the real-time audio callback and the async actor world.
///
/// Matches Python `LXST.Platforms.darwin.soundcard` but uses the
/// high-level AVAudioEngine API instead of raw CoreAudio.
public actor AudioIO {

    // MARK: - Configuration

    /// Audio session configuration for voice calls.
    public struct Config: Sendable {
        public let sampleRate: Double
        public let channels: Int
        public let frameTimeMs: Int
        public let ioBufferDuration: TimeInterval

        public init(
            sampleRate: Double = 48000,
            channels: Int = 1,
            frameTimeMs: Int = 20,
            ioBufferDuration: TimeInterval = 0.005
        ) {
            self.sampleRate = sampleRate
            self.channels = channels
            self.frameTimeMs = frameTimeMs
            self.ioBufferDuration = ioBufferDuration
        }

        /// Create from a TelephonyProfile.
        public init(profile: TelephonyProfile) {
            switch profile.codecType {
            case .opus:
                let opus = profile.opusProfile!
                self.sampleRate = Double(opus.sampleRate)
                self.channels = opus.channels
            case .codec2:
                self.sampleRate = 8000
                self.channels = 1
            default:
                self.sampleRate = 48000
                self.channels = 1
            }
            self.frameTimeMs = profile.frameTimeMs
            // Lower IO buffer for low-latency profiles
            self.ioBufferDuration = profile.frameTimeMs <= 20 ? 0.005 : 0.01
        }

        /// Samples per frame (per channel).
        public var samplesPerFrame: Int {
            Int(sampleRate) * frameTimeMs / 1000
        }
    }

    // MARK: - State

    private let config: Config
    private var engine: AVAudioEngine?
    private var playerNode: AVAudioPlayerNode?
    private var isCapturing = false
    private var isPlaying = false

    /// Ring buffer for captured audio (real-time thread → async world).
    private var captureBuffer: RingBuffer<Float>

    /// Callback for captured audio frames.
    private var captureCallback: (@Sendable ([Float]) async -> Void)?

    /// The device sample rate (may differ from config).
    private var deviceSampleRate: Double = 48000

    /// Diagnostics for the app. Everything in this file previously reported only
    /// into os_log, which is unreachable on a device in the field — so a capture
    /// path that silently produced nothing looked identical to one that was
    /// working.
    public var onDiagnostic: (@Sendable (String) -> Void)?

    public func setDiagnostic(_ callback: @escaping @Sendable (String) -> Void) {
        self.onDiagnostic = callback
    }

    public init(config: Config) {
        self.config = config
        // Sized from the *device* rate, not the codec rate, and with real
        // headroom.
        //
        // The tap fills this at the hardware sample rate, so sizing it from
        // `config.sampleRate` gives half the intended duration whenever the two
        // differ — on a 48 kHz device feeding a 24 kHz codec the "200 ms" buffer
        // was 100 ms of actual audio, under two 60 ms frames. With that little
        // slack the writer laps the reader on any ordinary scheduling hiccup.
        //
        // The device rate is not known until capture starts, so assume the
        // common maximum and buy half a second. A few hundred KB of headroom is
        // nothing next to a call that carries no sound.
        let assumedDeviceRate = 48_000
        let ringSize = assumedDeviceRate * config.channels / 2
        self.captureBuffer = RingBuffer(capacity: max(ringSize, 8192))
    }

    // MARK: - Capture

    /// Set the callback for captured microphone frames.
    ///
    /// Called with float samples at the configured sample rate and channel count.
    public func setCaptureCallback(
        _ callback: @escaping @Sendable ([Float]) async -> Void
    ) {
        self.captureCallback = callback
    }

    /// Start capturing audio from the microphone.
    public func startCapture() throws {
        try startCapture(startEngine: true)
    }

    /// - Parameter startEngine: false when the caller intends to wire more of
    ///   the graph before running it — see `start()`. The public entry point
    ///   keeps its original behaviour.
    private func startCapture(startEngine: Bool) throws {
        guard !isCapturing else { return }

        #if os(iOS)
        try configureAudioSession()
        #endif

        let engine = AVAudioEngine()
        self.engine = engine

        let inputNode = engine.inputNode
        let inputFormat = inputNode.outputFormat(forBus: 0)

        // `installTap` raises an **Objective-C exception** — the internal
        // `IsFormatSampleRateAndChannelCountValid(format)` assertion — when the
        // format is not valid, and an ObjC exception cannot be caught from
        // Swift, so it aborts the process instead of failing the call.
        //
        // A zero-rate format is exactly what the input node reports when the
        // audio session has no live input route. That is reachable in normal
        // use: under CallKit the session belongs to the system, and there is a
        // window during call setup where it is not yet usable. Crashing there
        // takes the whole app down mid-dial, with the system call banner left
        // orphaned on screen because CallKit outlives the process that
        // registered the call.
        guard inputFormat.sampleRate > 0, inputFormat.channelCount > 0 else {
            throw LXSTError.codecError(
                "Audio input is not ready (\(inputFormat.sampleRate)Hz \(inputFormat.channelCount)ch). The audio session has no input route yet."
            )
        }

        deviceSampleRate = inputFormat.sampleRate

        let samplesPerFrame = config.samplesPerFrame
        let channels = config.channels
        let captureBuffer = self.captureBuffer

        // Install tap on input node
        // The tap callback runs on a real-time thread — NO async/await here
        inputNode.installTap(
            onBus: 0,
            bufferSize: AVAudioFrameCount(samplesPerFrame),
            format: inputFormat
        ) { [weak captureBuffer] buffer, _ in
            guard let captureBuffer = captureBuffer,
                  let channelData = buffer.floatChannelData else { return }

            let frameCount = Int(buffer.frameLength)
            let channelCount = Int(buffer.format.channelCount)

            // Extract mono or interleaved samples
            if channels == 1 {
                // Take first channel only
                let ptr = channelData[0]
                for i in 0..<frameCount {
                    captureBuffer.write(ptr[i])
                }
            } else {
                // Interleave channels
                for i in 0..<frameCount {
                    for ch in 0..<min(channelCount, channels) {
                        captureBuffer.write(channelData[ch][i])
                    }
                }
            }
        }

        if startEngine {
            try engine.start()
        }
        isCapturing = true
        onDiagnostic?("[AUDIO] capture wired: device \(inputFormat.sampleRate)Hz \(inputFormat.channelCount)ch, codec \(config.sampleRate)Hz \(config.channels)ch, frame \(config.frameTimeMs)ms, engineStarted=\(startEngine)")
        logger.info("[AUDIO-IO] Capture started at \(inputFormat.sampleRate)Hz")

        // Start drain loop
        Task { [weak self] in
            await self?.drainCaptureBuffer()
        }
    }

    /// Stop capturing audio.
    public func stopCapture() {
        guard isCapturing else { return }
        engine?.inputNode.removeTap(onBus: 0)
        isCapturing = false
        logger.info("[AUDIO-IO] Capture stopped")
    }

    /// Drain captured samples from the ring buffer and deliver to callback.
    private func drainCaptureBuffer() async {
        // Size the read in **device-rate** samples, not codec-rate ones.
        //
        // The ring buffer is filled by the input tap at the hardware rate, so
        // reading `config.samplesPerFrame` takes the wrong *duration* of audio
        // whenever the two rates differ. On a phone that is always: the hardware
        // runs at 48 kHz and the medium profile's codec at 24 kHz, so reading
        // 1440 samples takes 30 ms and resamples to 720 — when Opus is expecting
        // a 60 ms frame of 1440 samples at 24 kHz.
        //
        // Opus only accepts frames of 2.5, 5, 10, 20, 40 or 60 ms. 30 ms is not
        // one of them, so every single frame was rejected with OPUS_BAD_ARG (-1)
        // and the call carried no audio in either direction while looking
        // completely healthy — connected, negotiated, capturing, transmitting.
        //
        // Reading a frame's worth of device-rate audio makes the resampler
        // produce exactly `config.samplesPerFrame`, which is what the codec was
        // configured for.
        let deviceRate = Int(deviceSampleRate) > 0 ? Int(deviceSampleRate) : Int(config.sampleRate)
        let samplesPerFrame = deviceRate * config.frameTimeMs / 1000 * config.channels
        let sleepNs = UInt64(config.frameTimeMs) * 500_000 // half frame time

        onDiagnostic?("[AUDIO] drain started: needs \(samplesPerFrame) device samples/frame, ring capacity \(captureBuffer.capacityCount)")

        var produced = 0
        var starvedTicks = 0
        var peakAvailable = 0

        while isCapturing {
            let available = captureBuffer.count
            peakAvailable = max(peakAvailable, available)

            if available < samplesPerFrame {
                starvedTicks += 1
                // Report once, early, with the numbers needed to tell "the
                // microphone is not delivering" from "the read size is larger
                // than the buffer can ever hold".
                if starvedTicks == 40 && produced == 0 {
                    onDiagnostic?("[AUDIO] capture starved: need \(samplesPerFrame), peak available \(peakAvailable), ring capacity \(captureBuffer.capacityCount)")
                }
            }

            if available >= samplesPerFrame {
                produced += 1
                if produced == 1 || produced % 50 == 0 {
                    onDiagnostic?("[AUDIO] drained frame #\(produced) (\(samplesPerFrame) samples)")
                }
                var frame = [Float](repeating: 0, count: samplesPerFrame)
                for i in 0..<samplesPerFrame {
                    frame[i] = captureBuffer.read() ?? 0
                }

                // Resample if device rate differs from config rate
                let finalFrame: [Float]
                if deviceSampleRate != config.sampleRate {
                    finalFrame = Resampler.resample(
                        frame,
                        fromRate: Int(deviceSampleRate),
                        toRate: Int(config.sampleRate)
                    )
                } else {
                    finalFrame = frame
                }

                await captureCallback?(finalFrame)
            } else {
                try? await Task.sleep(nanoseconds: sleepNs)
            }
        }
    }

    // MARK: - Playback

    /// Start the playback engine.
    public func startPlayback() throws {
        guard !isPlaying else { return }

        if engine == nil {
            #if os(iOS)
            try configureAudioSession()
            #endif
            let eng = AVAudioEngine()
            self.engine = eng
        }

        guard let engine = engine else { return }

        let playerNode = AVAudioPlayerNode()
        engine.attach(playerNode)

        // Connected at the *configured* rate rather than the hardware rate on
        // purpose: `play(_:)` schedules buffers in this format, so the two must
        // agree. AVAudioEngine resamples between here and the mixer.
        let format = AVAudioFormat(
            standardFormatWithSampleRate: config.sampleRate,
            channels: AVAudioChannelCount(config.channels)
        )!

        // Touch `mainMixerNode` before reading any format from the output side.
        //
        // It is created lazily, and merely accessing it instantiates it *and*
        // connects it to `outputNode`. Until something does that, the engine has
        // no output chain at all — so `outputNode.outputFormat(forBus: 0)`
        // reports 0 Hz even on an engine that is running and capturing happily,
        // which is exactly the state `start()` leaves things in, because
        // `startCapture()` only ever wires the input side.
        let mixer = engine.mainMixerNode

        // Wire the graph with the engine **stopped**, then start it.
        //
        // This is the crux of the bug. `start()` calls `startCapture()` first,
        // which starts the engine with only an input tap attached — so by the
        // time playback is set up, a player is being bolted onto a running
        // engine that has no output chain at all. AVAudioEngine does not
        // reliably rebuild its render graph for a node added mid-flight, and
        // the player ends up in the "disconnected" state that makes `play()`
        // abort the process.
        //
        // Connections must be made while the engine is *not* running.
        //
        // A running engine does not reliably adopt a node added mid-flight:
        // `connect` returns without error and the player is left with no output,
        // so `play()` raises "player started when in a disconnected state" and
        // aborts the process. Pausing is not enough either — a paused engine
        // keeps its render graph, so the new connection is still ignored on
        // resume.
        //
        // Stopping does rebuild the graph, but on iOS it can also drop the audio
        // session: with no other client keeping it alive the session goes
        // inactive, and the subsequent `start()` then fails with
        // `kAudioUnitErr_FormatNotSupported` (-10875) on
        // `IsFormatSampleRateAndChannelCountValid(outputHWFormat)`, because
        // there is no longer a valid output route to start into.
        //
        // So the engine is not stopped here at all in the normal path: `start()`
        // wires capture *without* running the engine, and this method starts it
        // once the whole graph exists. This branch only covers a caller using
        // `startPlayback()` standalone against an already-running engine, where
        // the session has to be put back afterwards.
        if engine.isRunning {
            engine.stop()
            #if os(iOS)
            try? AVAudioSession.sharedInstance().setActive(true)
            #endif
        }

        engine.connect(playerNode, to: mixer, format: format)

        // `prepare()` before `start()` so the graph is allocated and validated
        // while it is still safe to fail.
        engine.prepare()

        try engine.start()

        // Last gate before the line that can kill the process. `play()` raises
        // `'player started when in a disconnected state'` if the node is not
        // part of a live graph — an **Objective-C exception**, uncatchable from
        // Swift, so it aborts the process rather than failing the call. There is
        // no recovering from it after the fact, hence checking first.
        //
        // The mixer's format is the meaningful test: it is downstream of the
        // player and upstream of the hardware, so a real rate here means the
        // whole chain resolved.
        //
        // `playerNode.outputFormat(forBus: 0)` is the test that actually
        // matters: a node with no output connection reports a zero format, and
        // that is precisely the state `play()` refuses. Checking `engine != nil`
        // only proves the node was *attached*, which it is even when the
        // connection was silently dropped — that is how this crash got past an
        // earlier version of this guard.
        let mixerFormat = mixer.outputFormat(forBus: 0)
        let playerFormat = playerNode.outputFormat(forBus: 0)
        guard engine.isRunning,
              playerNode.engine != nil,
              playerFormat.sampleRate > 0,
              mixerFormat.sampleRate > 0 else {
            engine.detach(playerNode)
            #if os(iOS)
            let sessionRate = AVAudioSession.sharedInstance().sampleRate
            throw LXSTError.codecError(
                "Playback graph is not live: player \(playerFormat.sampleRate)Hz, mixer \(mixerFormat.sampleRate)Hz, session \(sessionRate)Hz, running \(engine.isRunning)."
            )
            #else
            throw LXSTError.codecError(
                "Playback graph is not live: mixer \(mixerFormat.sampleRate)Hz, running \(engine.isRunning)."
            )
            #endif
        }

        playerNode.play()
        self.playerNode = playerNode
        isPlaying = true
        logger.info("[AUDIO-IO] Playback started at \(self.config.sampleRate)Hz, mixer \(mixerFormat.sampleRate)Hz")
    }

    /// Play decoded float samples through the speaker.
    ///
    /// - Parameter samples: Float samples at the configured sample rate
    public func play(_ samples: [Float]) {
        guard isPlaying, let playerNode = playerNode else { return }

        let format = AVAudioFormat(
            standardFormatWithSampleRate: config.sampleRate,
            channels: AVAudioChannelCount(config.channels)
        )!

        let frameCount = samples.count / config.channels
        guard let buffer = AVAudioPCMBuffer(
            pcmFormat: format,
            frameCapacity: AVAudioFrameCount(frameCount)
        ) else { return }

        buffer.frameLength = AVAudioFrameCount(frameCount)

        if config.channels == 1 {
            // Mono: copy directly
            let dest = buffer.floatChannelData![0]
            samples.withUnsafeBufferPointer { src in
                dest.initialize(from: src.baseAddress!, count: frameCount)
            }
        } else {
            // Deinterleave into separate channel buffers
            for ch in 0..<config.channels {
                let dest = buffer.floatChannelData![ch]
                for i in 0..<frameCount {
                    dest[i] = samples[i * config.channels + ch]
                }
            }
        }

        playerNode.scheduleBuffer(buffer, completionHandler: nil)
    }

    /// Stop playback.
    public func stopPlayback() {
        guard isPlaying else { return }
        playerNode?.stop()
        isPlaying = false
        logger.info("[AUDIO-IO] Playback stopped")
    }

    // MARK: - Full Duplex

    /// Start both capture and playback.
    public func start() throws {
        // Capture is wired **without** running the engine, so `startPlayback`
        // can connect the player into a stopped graph and start it once, with
        // everything attached. Starting the engine here and adding the player
        // afterwards is what produced both of this file's crashes: a node added
        // to a running engine is not reliably adopted, and stopping a running
        // engine to fix that drops the audio session underneath it.
        try startCapture(startEngine: false)
        try startPlayback()
    }

    /// Stop both capture and playback.
    public func stop() {
        stopCapture()
        stopPlayback()
        engine?.stop()
        engine = nil
        playerNode = nil
    }

    /// Whether audio is currently active.
    public var isActive: Bool {
        isCapturing || isPlaying
    }

    // MARK: - Audio Session (iOS)

    #if os(iOS)
    private func configureAudioSession() throws {
        let session = AVAudioSession.sharedInstance()
        // No `.defaultToSpeaker`.
        //
        // It forces every call onto the loudspeaker and takes the choice away
        // from the user — you cannot put the phone to your ear. `.voiceChat`
        // already routes to the receiver by default and lets the system (and
        // CallKit's own speaker button) move it, which is the behaviour people
        // expect from a phone call. `.defaultToSpeaker` is for apps that have no
        // call UI of their own and want speakerphone unconditionally.
        try session.setCategory(
            .playAndRecord,
            mode: .voiceChat,
            options: [.allowBluetooth, .allowBluetoothA2DP]
        )
        try session.setPreferredIOBufferDuration(config.ioBufferDuration)
        try session.setPreferredSampleRate(config.sampleRate)
        try session.setActive(true)
        logger.info("[AUDIO-IO] Audio session configured for voice chat")
    }
    #endif
}

// MARK: - Lock-Free Ring Buffer

/// Simple lock-free SPSC (single-producer, single-consumer) ring buffer.
///
/// Used to transfer audio samples from the real-time audio thread
/// to the async actor world without locks or memory allocation.
final class RingBuffer<T>: @unchecked Sendable {
    private let buffer: UnsafeMutableBufferPointer<T>
    private let capacity: Int
    private var writeIndex: Int = 0
    private var readIndex: Int = 0

    init(capacity: Int) {
        self.capacity = capacity
        let ptr = UnsafeMutablePointer<T>.allocate(capacity: capacity)
        self.buffer = UnsafeMutableBufferPointer(start: ptr, count: capacity)
    }

    deinit {
        buffer.baseAddress?.deallocate()
    }

    /// Total capacity, for diagnostics — a read size larger than this can never
    /// be satisfied, which is a silent deadlock rather than an error.
    var capacityCount: Int { capacity }

    /// Number of available samples to read.
    var count: Int {
        let w = writeIndex
        let r = readIndex
        if w >= r {
            return w - r
        } else {
            return capacity - r + w
        }
    }

    /// Write a single value, discarding the oldest when full.
    ///
    /// The reader is pushed forward on overflow, which the previous version did
    /// not do. Without it the write index laps the read index and `count` —
    /// which infers how much is buffered from the distance between them —
    /// collapses from "full" to a small number. A consumer waiting for a frame's
    /// worth of samples then starves permanently: the buffer is overflowing with
    /// audio while reporting that it has almost none.
    ///
    /// That is what silenced calls. Capture drained exactly one frame and then
    /// effectively stopped, with no error anywhere, because the ring said it was
    /// nearly empty the whole time.
    func write(_ value: T) {
        buffer[writeIndex] = value
        writeIndex = (writeIndex + 1) % capacity
        if writeIndex == readIndex {
            readIndex = (readIndex + 1) % capacity
        }
    }

    /// Read a single value. Returns nil if empty.
    func read() -> T? {
        guard count > 0 else { return nil }
        let value = buffer[readIndex]
        readIndex = (readIndex + 1) % capacity
        return value
    }
}

#endif // canImport(AVFoundation)
