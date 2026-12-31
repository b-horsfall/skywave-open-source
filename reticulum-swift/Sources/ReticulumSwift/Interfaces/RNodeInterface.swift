// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  RNodeInterface.swift
//  ReticulumSwift
//
//  Actor-based RNode interface with firmware detection and radio configuration.
//  Wraps KISSFramedTransport with RNode device lifecycle management.
//  Reaches the radio over Nordic UART BLE or over WiFi/TCP.
//

import Foundation
import os

// MARK: - RNodeInterface

/// Actor-based RNode interface with firmware detection and radio configuration.
///
/// RNodeInterface manages the complete RNode device lifecycle:
/// - Firmware detect handshake (CMD_DETECT, CMD_FW_VERSION, CMD_PLATFORM, CMD_MCU)
/// - Radio configuration sequence (frequency, bandwidth, spreading factor, etc.)
/// - Configuration validation via echoed parameters
/// - Command parsing for all RNode responses
/// - Automatic reconnection with exponential backoff
///
/// Features:
/// - Automatic firmware version validation (requires 1.52+)
/// - Radio parameter echo validation with frequency tolerance
/// - Queue-based flow control with CMD_READY signaling
/// - Error handling matching Python severity levels
/// - Thread-safe statistics tracking (bytes sent/received, RSSI, SNR)
///
/// ## Bearer
///
/// `config.type` selects how the radio is reached, and nothing above the
/// transport changes with it: an RNode speaks the same KISS command stream over
/// BLE, WiFi and a serial cable. The reference makes the same choice, swapping
/// its `TCPConnection` in for the `serial` object and leaving the read loop
/// untouched (RNS 1.4.2 RNodeInterface.py:398-410).
///
/// - `.rnode` — Nordic UART over BLE. `config.host` is the advertised device
///   name; `config.port` is unused.
/// - `.rnodeTCP` — TCP. `config.host` is a hostname or IP address and
///   `config.port` is the port, conventionally
///   `RNodeConstants.DEFAULT_TCP_PORT` (7633).
///
/// Example usage:
/// ```swift
/// let config = InterfaceConfig(
///     id: "rnode1",
///     name: "RNode A9",
///     type: .rnode,
///     enabled: true,
///     mode: .full,
///     host: "RNode_A9",  // BLE device name
///     port: 0
/// )
/// let interface = try RNodeInterface(config: config)
///
/// var radioConfig = RadioConfig(
///     frequency: 915_000_000,
///     bandwidth: 125_000,
///     txPower: 17,
///     spreadingFactor: 7,
///     codingRate: 5
/// )
/// try await interface.configureRadio(radioConfig)
/// try await interface.connect()
/// try await interface.send(packetData)
/// ```
///
/// The same radio over WiFi:
/// ```swift
/// let config = InterfaceConfig(
///     id: "rnode1",
///     name: "RNode A9",
///     type: .rnodeTCP,
///     enabled: true,
///     mode: .full,
///     host: "192.168.1.42",
///     port: RNodeConstants.DEFAULT_TCP_PORT
/// )
/// ```
/// The radio's own readings, readable from outside the actor.
///
/// `RNodeInterface` is an actor, but `NetworkInterface.radioRssi` and friends
/// are synchronous requirements read from `ReticulumTransport` on the packet
/// path — there is nowhere to `await`. So the actor pushes each reading into
/// this box as it parses it, and the `nonisolated` accessors read it back
/// under the same lock.
///
/// `NSLock` + `@unchecked Sendable` rather than anything cleverer because that
/// is the idiom this port already uses for exactly this shape — see
/// `MessageFactory` and `FramedTransport.bufferLock`.
///
/// Everything the RNode reports lives here, not only the two the transport
/// currently reads: the radio sends the whole set roughly once a second, and
/// having it readable is what a monitoring view needs. Adding the view later is
/// then a UI change with no engine work behind it.
public final class RNodeRadioStats: @unchecked Sendable {
    private let lock = NSLock()

    /// How long a reading stays valid.
    ///
    /// The radio pushes stats roughly once a second while it is online, so
    /// anything appreciably older than that means the radio stopped talking —
    /// a drop, a reconnect, a powered-off unit. Expiring on read rather than
    /// relying on someone remembering to call `clear()` on every teardown path:
    /// there are several, and an unplanned drop takes none of them. A stale
    /// number presented as live is the same failure as a fabricated one.
    public static let freshness: TimeInterval = 6

    /// The battery and the board temperature come every fifth second (firmware
    /// `PMU_R_INTERVAL`), later when the radio is busy. This rides out a missed one.
    public static let slowFreshness: TimeInterval = 15

    private var signalAt: Date?
    private var batteryAt: Date?
    private var channelAt: Date?

    private func fresh<T>(_ value: T?, _ stamp: Date?, within limit: TimeInterval = RNodeRadioStats.freshness) -> T? {
        guard let value, let stamp, Date().timeIntervalSince(stamp) < limit else { return nil }
        return value
    }

    private var _rssi: Double?
    private var _snr: Double?
    private var _batteryPercent: Double?
    private var _batteryRawState: UInt8?
    private var _airtimeShort: Double?
    private var _airtimeLong: Double?
    private var _channelLoadShort: Double?
    private var _channelLoadLong: Double?
    private var _ambientRssi: Double?
    private var _noiseFloor: Double?
    private var _interference: Double?
    private var _bytesSent: UInt64 = 0
    private var _bytesReceived: UInt64 = 0
    private var _firmwareVersion: String?

    /// One received packet's own readings, as the radio reported them with it.
    public struct Sample: Equatable, Sendable {
        public let at: Date
        public let rssi: Double?
        public let snr: Double?
        public init(at: Date, rssi: Double?, snr: Double?) {
            self.at = at; self.rssi = rssi; self.snr = snr
        }
    }

    /// How many received packets' readings are kept. The LoRa page charts
    /// these; older ones are dropped.
    public static let historyLimit = 30
    private var _history: [Sample] = []

    public init() {}

    /// The last `historyLimit` packets' readings, oldest first. Stamped, so
    /// unlike `rssi` and `snr` they do not expire; `clear()` empties them.
    public var signalHistory: [Sample] { lock.withLock { _history } }

    /// Record one received packet's readings. A packet that arrived with
    /// neither is not a sample: nothing was measured.
    public func recordPacket(rssi: Double?, snr: Double?, at: Date = Date()) {
        guard rssi != nil || snr != nil else { return }
        lock.withLock {
            _history.append(Sample(at: at, rssi: rssi, snr: snr))
            if _history.count > Self.historyLimit {
                _history.removeFirst(_history.count - Self.historyLimit)
            }
        }
    }

    /// Signal strength of the last packet received, in dBm.
    public var rssi: Double? { lock.withLock { fresh(_rssi, signalAt) } }
    /// Signal-to-noise ratio of the last packet received, in dB.
    public var snr: Double? { lock.withLock { fresh(_snr, signalAt) } }
    /// Battery charge 0...100, or nil on a radio with no battery reporting.
    public var batteryPercent: Double? { lock.withLock { fresh(_batteryPercent, batteryAt, within: Self.slowFreshness) } }
    /// The radio's own battery state byte, unmapped.
    ///
    /// Deliberately not a `Bool`. The firmware reports four states and the
    /// mapping is unverified against it — see `handleCmdStatBat`. A charging
    /// indicator that is inverted is worse than no indicator, so this stays raw
    /// until somebody can confirm it with a radio on a cable.
    public var batteryRawState: UInt8? { lock.withLock { fresh(_batteryRawState, batteryAt, within: Self.slowFreshness) } }
    /// The radio has sent channel reports, one a second, for half a minute and
    /// no battery report among them. Firmware for some boards has none to send
    /// (`HAS_PMU false`: the T1000-E's, and any board without a battery meter).
    public var reportsNoBattery: Bool { lock.withLock { batteryAt == nil && channelReports >= 30 } }
    private var channelReports = 0
    /// Share of the last short window spent transmitting, 0...100.
    public var airtimeShort: Double? { lock.withLock { fresh(_airtimeShort, channelAt) } }
    /// Share of the last long window spent transmitting, 0...100.
    public var airtimeLong: Double? { lock.withLock { fresh(_airtimeLong, channelAt) } }
    /// Share of the last short window the channel was busy, 0...100.
    public var channelLoadShort: Double? { lock.withLock { fresh(_channelLoadShort, channelAt) } }
    /// Share of the last long window the channel was busy, 0...100.
    public var channelLoadLong: Double? { lock.withLock { fresh(_channelLoadLong, channelAt) } }
    /// Ambient RSSI on the channel right now, in dBm.
    public var ambientRssi: Double? { lock.withLock { fresh(_ambientRssi, channelAt) } }
    /// Measured noise floor, in dBm.
    public var noiseFloor: Double? { lock.withLock { fresh(_noiseFloor, channelAt) } }
    /// Interference level in dBm, or nil when the radio reports none.
    public var interference: Double? { lock.withLock { fresh(_interference, channelAt) } }

    /// When the radio last sent its channel report, and its battery report.
    /// A reader needs the first to tell "no interference" from "no report":
    /// `interference` is nil for both.
    public var channelReportAt: Date? { lock.withLock { channelAt } }
    public var batteryReportAt: Date? { lock.withLock { batteryAt } }

    /// Bytes carried since this interface came up.
    ///
    /// Not subject to the freshness window: a total is still true when the
    /// radio goes quiet, unlike a reading. It resets when the interface does.
    public var bytesSent: UInt64 { lock.withLock { _bytesSent } }
    public var bytesReceived: UInt64 { lock.withLock { _bytesReceived } }

    /// Firmware version as the radio reported it, e.g. "1.73". Also not
    /// expired — it does not change while the radio is attached.
    public var firmwareVersion: String? { lock.withLock { _firmwareVersion } }

    public func setCounters(sent: UInt64, received: UInt64) {
        lock.withLock { _bytesSent = sent; _bytesReceived = received }
    }

    public func setFirmwareVersion(_ version: String?) {
        lock.withLock { _firmwareVersion = version }
    }

    public func setSignal(rssi: Double?, snr: Double?) {
        lock.withLock {
            if let rssi { _rssi = rssi }
            if let snr { _snr = snr }
            signalAt = Date()
        }
    }

    // MARK: Temperature and channel access (kept since 17 Dec; dropped before)

    private var _temperature: Double?
    private var temperatureAt: Date?
    private var _contention: Contention?
    private var _contentionAt: Date?

    /// The radio's contention window, as its CSMA reports it: a band 1...4
    /// that rises with airtime, and the window of slots in that band.
    public struct Contention: Sendable, Equatable {
        public let band: Int
        public let windowMin: Int
        public let windowMax: Int
        public init(band: Int, windowMin: Int, windowMax: Int) {
            self.band = band
            self.windowMin = windowMin
            self.windowMax = windowMax
        }
    }

    /// The radio's board temperature in °C. Only boards with a power chip
    /// send it, alongside the battery; nil everywhere else.
    public var temperature: Double? { lock.withLock { fresh(_temperature, temperatureAt, within: Self.slowFreshness) } }

    /// Sent only when the band changes, so it isn't expired: the last one
    /// stands until the next, and `contentionAt` says how old it is.
    public var contention: Contention? { lock.withLock { _contention } }
    public var contentionAt: Date? { lock.withLock { _contentionAt } }

    public func setTemperature(_ celsius: Double?) {
        lock.withLock { _temperature = celsius; temperatureAt = Date() }
    }

    public func setContention(_ value: Contention?) {
        lock.withLock { _contention = value; _contentionAt = Date() }
    }

    /// CMD_STAT_TEMP: one byte, °C + 120 (firmware `PMU_TEMP_OFFSET`). The
    /// Python reference keeps -30...90 and treats the rest as no reading.
    public static func decodeTemperature(_ payload: Data) -> Double? {
        guard let byte = payload.first else { return nil }
        let celsius = Int(byte) - 120
        return (-30...90).contains(celsius) ? Double(celsius) : nil
    }

    /// CMD_STAT_CSMA: three bytes, band, window minimum, window maximum
    /// (firmware `kiss_indicate_csma_stats`, Python `r_csma_cw_*`).
    public static func decodeContention(_ payload: Data) -> Contention? {
        guard payload.count >= 3 else { return nil }
        let p = Array(payload.prefix(3))
        return Contention(band: Int(p[0]), windowMin: Int(p[1]), windowMax: Int(p[2]))
    }

    public func setBattery(percent: Double?, rawState: UInt8?) {
        lock.withLock { _batteryPercent = percent; _batteryRawState = rawState; batteryAt = Date() }
    }

    public func setChannel(airtimeShort: Double, airtimeLong: Double,
                    loadShort: Double, loadLong: Double,
                    ambientRssi: Double?, noiseFloor: Double?, interference: Double?) {
        lock.withLock {
            _airtimeShort = airtimeShort
            _airtimeLong = airtimeLong
            _channelLoadShort = loadShort
            _channelLoadLong = loadLong
            _ambientRssi = ambientRssi
            _noiseFloor = noiseFloor
            _interference = interference
            channelAt = Date()
            channelReports += 1
        }
    }

    /// Forget everything. The radio is gone, and a stale reading presented as
    /// live is the failure this whole change is about.
    public func clear() {
        lock.withLock {
            _rssi = nil; _snr = nil
            _batteryPercent = nil; _batteryRawState = nil
            _airtimeShort = nil; _airtimeLong = nil
            _channelLoadShort = nil; _channelLoadLong = nil
            _ambientRssi = nil; _noiseFloor = nil; _interference = nil
            _bytesSent = 0; _bytesReceived = 0; _firmwareVersion = nil
            _history = []
            signalAt = nil; batteryAt = nil; channelAt = nil
            channelReports = 0
        }
    }
}

public actor RNodeInterface: @preconcurrency NetworkInterface {

    // MARK: - Properties

    /// Unique identifier for this interface
    public let id: String

    /// Logger for RNode interface events
    private let logger = Logger(subsystem: "com.columba.core", category: "RNodeInterface")

    /// Configuration used to create this interface
    public let config: InterfaceConfig

    /// Interface mode controlling announce propagation
    public let mode: InterfaceMode

    /// Current connection state
    public private(set) var state: InterfaceState = .disconnected

    /// Hardware MTU — matches Python RNodeInterface.HW_MTU
    public var hwMtu: Int { 508 }
    public var isLowBandwidth: Bool { true }

    /// Live readings from the radio. See `RNodeRadioStats`.
    public nonisolated let radioStats = RNodeRadioStats()

    /// The three `NetworkInterface` radio requirements, answered from the
    /// snapshot rather than from actor state so the transport can read them on
    /// the packet path without an `await`.
    public nonisolated var radioRssi: Double? { radioStats.rssi }
    public nonisolated var radioSnr: Double? { radioStats.snr }

    /// Deliberately nil. The RNode reports no single "quality" figure, and
    /// synthesising one from SNR would be inventing a measurement — which is
    /// the thing this change exists to stop.
    public nonisolated var radioQuality: Double? { nil }

    /// Underlying KISS-framed transport (wraps BLETransport)
    private var transport: KISSFramedTransport?

    /// Everything the transport reports, in the order it reported it.
    ///
    /// The radio sends CMD_STAT_RSSI and CMD_STAT_SNR immediately before each
    /// CMD_DATA, and the data handler is what consumes them (Python reads all
    /// three in one loop, `RNodeInterface.py` 706 and 881-883). One `Task` per
    /// callback, which is what this replaced, reaches the actor in whatever
    /// order the executor picks, so a packet could be credited with the
    /// previous packet's signal.
    fileprivate enum TransportEvent: Sendable {
        case state(TransportState)
        case data(Data)
        case command(UInt8, Data)
    }

    /// Feed for the current transport's events. Finished when a new transport
    /// replaces it: a stream does not end on its own when its continuation is
    /// released, so without this each rebuilt transport would strand a
    /// suspended consumer.
    private var transportEvents: AsyncStream<TransportEvent>.Continuation?

    #if canImport(CoreBluetooth)
    /// The BLE transport underneath `transport`, when the bearer is Bluetooth.
    ///
    /// Held directly rather than reached through `KISSFramedTransport`, which
    /// deliberately exposes nothing about what it wraps. Both things needed
    /// here are BLE-specific and would mean nothing over TCP: the diagnostic
    /// sink, and whether a connection request is genuinely outstanding.
    ///
    /// Weak, so it cannot keep a transport alive past the `shutdown()` that is
    /// meant to end it — the failure that costs somebody else's connection.
    private weak var bleTransport: BLETransport?
    #endif

    /// Where the transport's own diagnostics go. Set by the host before
    /// `connect()`; see `setDiagnostic`.
    private var onDiagnostic: ((String) -> Void)?

    /// Where a newly-learned peripheral identifier goes. See
    /// `setPeripheralIdentified`.
    private var onPeripheralIdentified: ((String) -> Void)?

    /// When the supervisor last said in the *field* log that it is still
    /// waiting. See `superviseConnecting`.
    private var lastConnectingStallReport: Date?

    /// How rarely that line may repeat. A connect request left outstanding for
    /// a night would otherwise cost a line a minute; at this rate eight hours
    /// costs about a hundred, which the 512 KB diagnostic file does not notice.
    private static let connectingStallReportInterval: TimeInterval = 300.0

    /// When the transport last entered `.connecting`, and the supervisor
    /// watching it. See `superviseConnecting`.
    private var connectingSince: Date?
    private var connectingWatchdog: Task<Void, Never>?

    /// How long the transport may sit in `.connecting` with nothing
    /// outstanding before it is rebuilt. See `superviseConnecting`.
    private static let connectingSupervisionLimit: TimeInterval = 60.0

    /// Exponential backoff calculator for reconnection (BLE-specific: 2s-30s)
    private let backoff: ExponentialBackoff

    /// Current reconnection task
    private var reconnectTask: Task<Void, Never>?

    /// Whether automatic reconnection is enabled
    private var autoReconnect: Bool = true

    /// Current reconnection attempt (0 when not reconnecting)
    private var reconnectAttempt: Int = 0

    /// Encryption timeouts in a row, since the link was last usable.
    private var encryptionTimeouts = 0

    /// How many encryption timeouts in a row are retried before the radio is
    /// treated as needing re-pairing. Each retry goes through the ordinary
    /// reconnect loop and its backoff.
    ///
    /// Three is a judgement, not a measurement: enough that one bad exchange
    /// on a weak link no longer strands the radio until the app is next
    /// opened, few enough that a radio which really has lost the bond is
    /// parked within about a minute. A radio whose bond is gone outright
    /// reports `peerRemovedPairingInformation` instead and is parked at once,
    /// as before.
    static let encryptionTimeoutRetries = 3

    /// Whether a transport failure means "stop and ask for re-pairing".
    static func parksForRepairing(_ error: Error, encryptionTimeouts: Int) -> Bool {
        switch error as? BLEError {
        case .pairingRemoved?: return true
        case .encryptionTimedOut?: return encryptionTimeouts > encryptionTimeoutRetries
        default: return false
        }
    }

    /// True while configureDevice() is running on this actor.
    /// Used by the reconnect loop to wait for configure to complete before retrying,
    /// preventing a new BLETransport from being created mid-configure.
    private var isConfiguring: Bool = false

    /// Which `configureDevice()` is current. A configure sleeps for seconds at a
    /// time, so the link it belongs to can be dropped or replaced underneath it.
    /// One that finds this has moved on must not touch the newer connection.
    private var configureRun: UInt64 = 0

    /// Stands in for the real bearer in tests. See `useTransport(_:)`.
    private var transportFactory: (() -> Transport)?

    /// Total bytes sent through this interface
    public private(set) var bytesSent: UInt64 = 0

    /// Total bytes received through this interface
    public private(set) var bytesReceived: UInt64 = 0

    /// Description of the last connection error (for UI display)
    public private(set) var lastErrorDescription: String?

    /// Whether this interface stopped because iOS holds a bond the radio has
    /// forgotten, and is waiting for somebody to clear the iOS half by hand.
    ///
    /// Not a state — `.disconnected` is the state, and it is the same one a
    /// user-requested `disconnect()` leaves behind. This distinguishes the two,
    /// because only one of them is worth retrying and the retry is expensive:
    /// every attempt against a stale bond re-raises the system pairing dialog,
    /// which is what `handleTransportStateChange` stops the reconnect loop to
    /// avoid.
    ///
    /// Read by `NodeService.retryStaleBonds`, which is the whole recovery route
    /// and deliberately not a timer. Cleared by `connect()`, since a fresh
    /// attempt is by definition no longer parked.
    public private(set) var staleBond: Bool = false

    // MARK: - RNode-Specific State

    /// Radio configuration (set via configureRadio before connect)
    public private(set) var radioConfig: RadioConfig?

    /// Whether RNode was detected via handshake
    public private(set) var detected: Bool = false

    /// Whether firmware version is acceptable
    public private(set) var firmwareOk: Bool = false

    /// Firmware major version
    public private(set) var majVersion: UInt8 = 0

    /// Firmware minor version
    public private(set) var minVersion: UInt8 = 0

    /// Platform ID (AVR, ESP32, nRF52)
    public private(set) var platform: UInt8 = 0

    /// MCU type
    public private(set) var mcu: UInt8 = 0

    /// Whether interface is online (detected + configured + validated)
    public private(set) var online: Bool = false

    /// Whether interface is ready to send (all setup complete)
    private var interfaceReady: Bool = false

    /// Packet queue for flow control (max 32 packets)
    private var packetQueue: [Data] = []

    /// Maximum queue depth
    private let maxQueueDepth: Int = 32

    // MARK: - Radio Echo State (for validation)

    /// Echoed frequency from RNode
    private var rFrequency: UInt32?

    /// Echoed bandwidth from RNode
    private var rBandwidth: UInt32?

    /// Echoed TX power from RNode
    private var rTxPower: UInt8?

    /// Echoed spreading factor from RNode
    private var rSf: UInt8?

    /// Echoed coding rate from RNode
    private var rCr: UInt8?

    /// Echoed radio state from RNode
    private var rState: UInt8?

    /// Echoed radio lock from RNode
    private var rLock: UInt8?

    /// Last packet RSSI (dBm)
    private var rStatRssi: Int?

    /// Last packet SNR (dB, firmware reports in 0.25 dB increments)
    private var rStatSnr: Double?

    /// Battery state
    private var rBatteryState: UInt8?

    /// Battery percentage (0-100)
    private var rBatteryPercent: UInt8?

    // MARK: - Channel time / airtime stats (from CMD_STAT_CHTM)

    /// Short-term airtime usage (%), updated by CMD_STAT_CHTM
    private var rAirtimeShort: Double = 0.0

    /// Long-term airtime usage (%), updated by CMD_STAT_CHTM
    private var rAirtimeLong: Double = 0.0

    /// Short-term channel load (%), updated by CMD_STAT_CHTM
    private var rChannelLoadShort: Double = 0.0

    /// Long-term channel load (%), updated by CMD_STAT_CHTM
    private var rChannelLoadLong: Double = 0.0

    /// Current ambient RSSI reading (dBm), updated by CMD_STAT_CHTM
    private var rCurrentRssi: Int?

    /// Noise floor (dBm), updated by CMD_STAT_CHTM
    private var rNoiseFloor: Int?

    /// Interference level (dBm), nil if no interference, updated by CMD_STAT_CHTM
    private var rInterference: Int?

    /// Echoed short-term airtime limit (%), reported back by RNode after CMD_ST_ALOCK
    private var rStAlock: Double?

    /// Echoed long-term airtime limit (%), reported back by RNode after CMD_LT_ALOCK
    private var rLtAlock: Double?

    // MARK: - Delegate

    /// Weak reference wrapper for delegate to work within actor
    private var delegateRef: WeakDelegate?

    /// Delegate for interface events
    public var delegate: InterfaceDelegate? {
        get { delegateRef?.delegate }
        set { delegateRef = newValue.map { WeakDelegate($0) } }
    }

    /// Set the delegate for receiving interface events.
    ///
    /// This method satisfies the NetworkInterface protocol requirement
    /// and is equivalent to setting the delegate property directly.
    ///
    /// - Parameter delegate: Delegate to receive events
    public func setDelegate(_ delegate: InterfaceDelegate) async {
        self.delegate = delegate
    }

    // MARK: - Diagnostics

    /// Set the sink for this interface's Bluetooth diagnostics.
    ///
    /// Mirrors `UVProInterface.setDiagnostic`, and exists for the same reason:
    /// what the BLE stack reports goes to os_log, which cannot be read on a
    /// device in the field. Safe to call before or after `connect()` — the
    /// transport forwards through `emitDiagnostic`, which reads this each time.
    public func setDiagnostic(_ callback: @escaping (String) -> Void) {
        onDiagnostic = callback
    }

    /// Hop onto the actor before touching `onDiagnostic`.
    func emitDiagnostic(_ message: String) {
        onDiagnostic?(message)
    }

    /// Set the sink for the CoreBluetooth identifier of the radio this
    /// interface actually connects to.
    ///
    /// The host stores a peripheral identifier so the transport can reconnect
    /// without scanning, but a radio attached before that field existed has
    /// none, and no screen can supply one after the fact. This is how it heals
    /// itself: one ordinary foreground connect, and the host has the strong
    /// handle for every reconnect afterwards. Only called when what the radio
    /// answers on differs from what the config carried, so a pairing that is
    /// already correct costs nothing.
    public func setPeripheralIdentified(_ callback: @escaping (String) -> Void) {
        onPeripheralIdentified = callback
    }

    /// Hop onto the actor before touching `onPeripheralIdentified`.
    func notePeripheralIdentified(_ identifier: UUID) {
        let text = identifier.uuidString
        guard text.caseInsensitiveCompare(config.peripheralIdentifier ?? "") != .orderedSame else { return }
        onPeripheralIdentified?(text)
    }

    // MARK: - Initialization

    /// Create a new RNode interface.
    ///
    /// - Parameter config: Interface configuration (must be type .rnode or .rnodeTCP)
    /// - Throws: InterfaceError.invalidConfig if config.type is neither
    /// - Throws: InterfaceError.invalidConfig if a `.rnodeTCP` config has no port,
    ///   which would otherwise fail much later as an unexplained refused connection
    deinit {
        transportEvents?.finish()
    }

    public init(config: InterfaceConfig) throws {
        guard config.type == .rnode || config.type == .rnodeTCP || config.type == .rnodeSerial else {
            throw InterfaceError.invalidConfig(reason: "RNodeInterface requires config type .rnode, .rnodeTCP or .rnodeSerial, got \(config.type)")
        }

        if config.type == .rnodeSerial {
            guard !config.host.isEmpty else {
                throw InterfaceError.invalidConfig(reason: "RNodeInterface over serial requires a device path")
            }
        }

        if config.type == .rnodeTCP {
            guard config.port != 0 else {
                throw InterfaceError.invalidConfig(
                    reason: "RNodeInterface over TCP requires a port (RNode's default is \(RNodeConstants.DEFAULT_TCP_PORT))"
                )
            }
            guard !config.host.isEmpty else {
                throw InterfaceError.invalidConfig(reason: "RNodeInterface over TCP requires a host address")
            }
        }

        #if !canImport(CoreBluetooth)
        // Without CoreBluetooth there is no BLETransport to build, so a `.rnode`
        // config could only fail later with no transport and no explanation.
        // `.rnodeTCP` is unaffected and works on any platform.
        guard config.type != .rnode else {
            throw InterfaceError.invalidConfig(
                reason: "RNodeInterface over BLE requires CoreBluetooth, which is unavailable on this platform. Use .rnodeTCP."
            )
        }
        #endif

        self.id = config.id
        self.config = config
        self.mode = config.mode
        self.backoff = ExponentialBackoff(baseDelay: 2.0, maxDelay: 30.0)
    }

    /// Whether this interface reaches the radio over TCP rather than BLE.
    private var isTCP: Bool { config.type == .rnodeTCP }

    // MARK: - Public API

    /// Configure radio parameters.
    ///
    /// Must be called before connect() to set radio configuration.
    /// Configuration is validated immediately.
    ///
    /// - Parameter config: Radio configuration to apply
    /// - Throws: RNodeError.radioConfigFailed if configuration is invalid
    public func configureRadio(_ config: RadioConfig) async throws {
        try config.validate()
        self.radioConfig = config
    }

    /// Connect to the RNode device.
    ///
    /// Starts the connection process. State transitions from disconnected
    /// to connecting, then to connected on success. If connection fails,
    /// automatic reconnection begins.
    public func connect() async throws {
        guard state == .disconnected else {
            logger.error("[RNODE] connect() called but state=\(String(describing: self.state), privacy: .public), ignoring")
            return
        }

        logger.error("[RNODE] connect() starting, host='\(self.config.host, privacy: .public)'")
        autoReconnect = true
        // Whatever this attempt finds, it is no longer parked on the old
        // failure. If the bond is still stale the transport will say so again
        // within a second and `handleTransportStateChange` will set it back.
        staleBond = false
        await transitionState(to: .connecting)
        await setupTransport()
    }

    /// Disconnect from the RNode device.
    ///
    /// Stops any ongoing reconnection attempts, sends RNode shutdown commands,
    /// and disconnects the transport. Matches Python detach() (lines 1189-1202).
    /// State transitions to disconnected.
    public func disconnect() async {
        autoReconnect = false
        configureRun &+= 1
        isConfiguring = false

        // Cancel any ongoing reconnection
        reconnectTask?.cancel()
        reconnectTask = nil
        reconnectAttempt = 0
        stopKeepalive()
        clearConnectingSupervision()

        // If online, send radio OFF and LEAVE commands
        if online {
            do {
                try await setRadioState(RNodeConstants.RADIO_STATE_OFF)
            } catch {
                // Don't fail disconnect if RNode is already gone
                logger.warning("Failed to turn radio off during disconnect: \(error.localizedDescription, privacy: .public)")
            }
            do {
                try await sendKISSCommand(RNodeConstants.CMD_LEAVE, payload: Data([0xFF]))
            } catch {
                // Don't fail disconnect if RNode is already gone
                logger.warning("Failed to send LEAVE command during disconnect: \(error.localizedDescription, privacy: .public)")
            }
        }

        // Shut the transport down rather than merely disconnecting it: this is
        // the path that discards it, so its CoreBluetooth manager has to go
        // with it. Left alive, it drops the connection of whichever transport
        // owns the peripheral next.
        transport?.shutdown()
        transport = nil
        #if canImport(CoreBluetooth)
        bleTransport = nil
        #endif

        // Reset all state
        online = false
        detected = false
        firmwareOk = false
        interfaceReady = false
        packetQueue.removeAll()
        resetRadioState()

        state = .disconnected
        notifyStateChange()
    }

    /// Send data through the interface.
    ///
    /// - Parameter data: Raw packet data to send (will be KISS framed)
    /// - Throws: InterfaceError.notConnected if not in connected state
    /// - Throws: InterfaceError.sendFailed if transmission fails
    /// - Throws: RNodeError.interfaceQueueFull if queue is full
    public func send(_ data: Data) async throws {
        guard online else {
            throw InterfaceError.notConnected
        }

        logger.error("[RNODE] send() online=\(self.online, privacy: .public) interfaceReady=\(self.interfaceReady, privacy: .public) queueDepth=\(self.packetQueue.count, privacy: .public) bytes=\(data.count, privacy: .public)")

        if interfaceReady {
            // Lock flow control
            interfaceReady = false

            logger.error("[RNODE] Sending directly via transport (\(data.count, privacy: .public) bytes)")
            // KISS-frame and send through transport
            do {
                try await sendViaTransport(data)
            } catch {
                // Nothing else gives the send path back after a failure, so
                // without this every later packet queues until the radio is
                // reconnected. Only while the link is still up: if it has gone,
                // the queue is kept for the drain that follows the reconnect
                // rather than spent on writes that cannot succeed.
                if online, transport?.state == .connected { processQueue() }
                throw error
            }
            logger.error("[RNODE] sendViaTransport completed OK")
            bytesSent += UInt64(data.count)
            radioStats.setCounters(sent: bytesSent, received: bytesReceived)

            // BLE write-with-response provides flow control: the write completes only
            // when the firmware has received the data. The RNode BLE firmware does NOT
            // send CMD_READY (used for UART flow control) after TX. Re-enable here so
            // queued packets can be sent and subsequent sends aren't permanently blocked.
            //
            // On TCP the completion is weaker — `NWConnection` reports content
            // processed once the stack has taken it, not once the radio has —
            // but the behaviour here is the same either way, because this
            // re-enables unconditionally and so gates nothing. A CMD_READY that
            // does arrive is still honoured: `handleCmdReady` drains the same
            // queue. Whether an RNode's WiFi firmware sends one is untested.
            processQueue()
        } else {
            // Queue if not ready
            guard packetQueue.count < maxQueueDepth else {
                throw RNodeError.interfaceQueueFull
            }
            logger.error("[RNODE] Queuing packet (\(data.count, privacy: .public) bytes), interfaceReady=false, queueDepth=\(self.packetQueue.count, privacy: .public)")
            packetQueue.append(data)
        }
    }

    // MARK: - Private Methods - Transport Setup

    /// Send data via transport layer (KISS-framed).
    private func sendViaTransport(_ data: Data) async throws {
        guard let transport = transport else {
            throw InterfaceError.notConnected
        }
        noteTransportWrite()
        try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
            transport.send(data) { error in
                if let error = error {
                    continuation.resume(throwing: InterfaceError.sendFailed(underlying: error.localizedDescription))
                } else {
                    continuation.resume()
                }
            }
        }
    }

    /// Use this transport instead of the one `config.type` calls for. For tests,
    /// which cannot make a real radio fail on demand. Call before `connect()`.
    func useTransport(_ factory: @escaping () -> Transport) {
        transportFactory = factory
    }

    /// Build the raw byte transport this interface's `config.type` calls for.
    ///
    /// The only thing that differs between an RNode on BLE and one on WiFi:
    /// everything above this point sees the same KISS stream.
    ///
    /// - Returns: nil only when the configuration asks for a bearer this build
    ///   cannot provide. `init` already rejects that case, so it is unreachable
    ///   in practice and is handled rather than force-unwrapped.
    private func makeUnderlyingTransport() -> Transport? {
        if let transportFactory { return transportFactory() }
        if config.type == .rnodeSerial {
            #if canImport(Darwin)
            logger.error("[RNODE] setupTransport: opening \(self.config.host, privacy: .public)")
            // An iPad has no serial device nodes; its USB radio is reached
            // through the DriverKit driver, under a stand-in path.
            #if os(iOS) || os(macOS)
            if config.host == DriverSerialTransport.path { return DriverSerialTransport() }
            #endif
            return SerialTransport(path: config.host)
            #else
            return nil
            #endif
        }
        if isTCP {
            logger.error("[RNODE] setupTransport: connecting to \(self.config.host, privacy: .public):\(self.config.port, privacy: .public)")
            return TCPTransport(host: config.host, port: config.port)
        }

        #if canImport(CoreBluetooth)
        logger.error("[RNODE] setupTransport: targeting device '\(self.config.host, privacy: .public)'")
        // The identifier, where the host recorded one, is what lets the
        // transport reconnect without scanning — the only route to the radio
        // that does not depend on what it advertises. Absent, it falls back to
        // matching the advertised name exactly as before.
        let ble = BLETransport(
            deviceName: config.host,
            peripheralIdentifier: config.peripheralIdentifier.flatMap(UUID.init(uuidString:))
        )
        // Forwarded so the Bluetooth stack's own account of a connect attempt
        // reaches the app's on-device log. Without it every useful line goes to
        // os_log only, which needs a Mac and a cable, so a field log could not
        // say whether the radio had even been seen.
        ble.onDiagnostic = { [weak self] message in
            Task { [weak self] in await self?.emitDiagnostic(message) }
        }
        // Forwarded so a pairing recorded before identifiers existed can pick
        // one up from the connect it just completed — see
        // `setPeripheralIdentified`.
        ble.onPeripheralIdentified = { [weak self] identifier in
            Task { [weak self] in await self?.notePeripheralIdentified(identifier) }
        }
        bleTransport = ble
        return ble
        #else
        return nil
        #endif
    }

    /// Set up the KISS-framed transport and wire callbacks.
    private func setupTransport() async {
        guard let underlying = makeUnderlyingTransport() else {
            let error = InterfaceError.invalidConfig(reason: "No transport available for interface type \(config.type)")
            lastErrorDescription = error.localizedDescription
            notifyError(error)
            return
        }

        // Wrap in KISS framing layer
        let kissTransport = KISSFramedTransport(transport: underlying)

        // Every callback goes into one stream with one consumer, so frames reach
        // the actor in arrival order. See `TransportEvent`. Buffered events
        // still drain after `finish()`; only what the old transport says after
        // a new one exists is dropped, which previously landed on the new
        // connection's state.
        transportEvents?.finish()
        let (events, sink) = AsyncStream.makeStream(of: TransportEvent.self)
        transportEvents = sink
        kissTransport.onStateChange = { sink.yield(.state($0)) }
        kissTransport.onDataReceived = { sink.yield(.data($0)) }
        kissTransport.onCommandReceived = { sink.yield(.command($0, $1)) }
        Task { [weak self] in
            for await event in events {
                await self?.handleTransportEvent(event)
            }
        }

        self.transport = kissTransport

        // Start connection
        kissTransport.connect()
    }

    /// One event from the transport stream, taken in order.
    ///
    /// Frames are handled inline. A state change gets its own task, as before,
    /// because `.connected` awaits `configureDevice()`, which waits on command
    /// replies that sit behind it in this same stream; awaiting it here would
    /// stall the detect handshake until it timed out. It also keeps a
    /// `.disconnected` able to run while a configure is suspended, which the
    /// `isConfiguring` handling below relies on.
    private func handleTransportEvent(_ event: TransportEvent) {
        switch event {
        case .state(let transportState):
            Task { await handleTransportStateChange(transportState) }
        case .data(let data):
            handleDataReceived(data)
        case .command(let command, let payload):
            handleCommand(command, payload)
        }
    }

    /// Handle transport state changes.
    private func handleTransportStateChange(_ transportState: TransportState) async {
        logger.error("[RNODE] Transport state: \(String(describing: transportState), privacy: .public)")
        switch transportState {
        case .disconnected:
            // Transport disconnected - reset online/ready.
            online = false
            interfaceReady = false
            stopKeepalive()
            clearConnectingSupervision()
            // isConfiguring will be cleared by configureDevice()'s defer block if it was running.
            // The reconnect loop polls isConfiguring, so it will detect the change and retry.
            // If not in a reconnect loop (e.g. mid-session BLE drop), start one.
            if !isConfiguring && autoReconnect {
                await startReconnectLoop()
            }

        case .connecting:
            // On BLE this is also the state a *lost* link lands in, now that the
            // transport reissues its connection request rather than failing and
            // rescanning. The interface cannot carry anything until the
            // transport is back and the radio reconfigured, so it must stop
            // claiming it can — otherwise `send` would take the direct path
            // into a transport that rejects it, instead of queueing for the
            // drain that runs when the link returns.
            //
            // No reconnect loop is started here on purpose. On BLE the
            // transport owns reconnection, and a second one racing it is what
            // the pending-connect approach is meant to avoid. On TCP the state
            // is transient in a different way: `TCPTransport.connect()` arms a
            // 15 s timeout and resolves to `.connected` or `.failed`, and the
            // `.failed` branch below starts the loop.
            online = false
            interfaceReady = false
            stopKeepalive()
            startConnectingSupervision()

        case .connected:
            // Transport is up - now run firmware detect and config.
            // `reconnectAttempt` is left alone: a radio that accepts the link and
            // then fails its handshake has to keep backing off, and a loop that
            // succeeds clears the count itself.
            clearConnectingSupervision()
            encryptionTimeouts = 0
            lastErrorDescription = nil
            await configureDevice()
            // If configure didn't succeed (link dropped mid-configure, or detect failed),
            // start the reconnect loop now that isConfiguring has been cleared by defer.
            // Unless a newer configure has taken over, which will do the same.
            if !isConfiguring && state != .connected && autoReconnect {
                await startReconnectLoop()
            }

        case .failed(let error):
            // Capture error description for UI display
            lastErrorDescription = error.localizedDescription
            stopKeepalive()
            clearConnectingSupervision()
            notifyError(error)

            // A stale bond is terminal. Retrying cannot fix it, and each retry
            // re-raises the iOS pairing dialog.
            //
            // `attemptReconnect` reuses the existing transport now rather than
            // rebuilding it, so the transport's own stale-bond guard does
            // survive a cycle of this loop — but stopping here is still what
            // ends the prompt storm, because that guard only refuses to
            // *schedule* a retry and this layer's loop is a second scheduler
            // that outlives it. Recovery is the user clearing the iOS half by
            // hand, after which `connect()` sets autoReconnect back.
            //
            // Stopping quietly is what build 19 did, and it was its own defect.
            // The owner's log shows the whole story in four lines at 06:02:54
            // and then nothing about the radio for eight minutes, while every
            // status summary went on reading `rnode-RNode F7F6=connecting` and
            // the Connections row sat on CONNECTING for the rest of the
            // session. Returning from here left `state` on the `.connecting`
            // that `connect()` set, so:
            //
            //  * the row lied — `NodeService.transportState(for:)` maps
            //    `.connecting` to `.connecting`, and nothing else publishes;
            //  * `lastErrorDescription` was set and unreachable —
            //    `NodeService.dropDetail` only reads it for a state that is not
            //    connected, so the one sentence naming the remedy never showed;
            //  * and `connect()` could not be called again, because it guards on
            //    `state == .disconnected`. The only route back was killing the
            //    app.
            //
            // `.disconnected` is the honest state and the recovering one. There
            // is no `.failed` case on `InterfaceState`; `.disconnected` is what
            // `NodeService` already renders as a failed row, carrying the
            // detail below it.
            if case .encryptionTimedOut = (error as? BLEError) {
                encryptionTimeouts += 1
                emitDiagnostic("[RNODE] \(config.host) encryption timed out (\(encryptionTimeouts) in a row, parks after \(Self.encryptionTimeoutRetries))")
            }
            if Self.parksForRepairing(error, encryptionTimeouts: encryptionTimeouts) {
                // Said in the stale-bond sentence either way: after this many
                // timeouts in a row, re-pairing is the remedy.
                lastErrorDescription = BLEError.pairingRemoved.localizedDescription
                logger.error("RNode bond is stale — stopping reconnects until it is re-paired")
                // Into the field log as well as os_log, because this is the
                // moment the radio drops out of the session and build 19's
                // exportable log recorded nothing about it at all. The
                // transport's own line above it says the connect failed; this
                // one says why it will not be tried again, and what fixes it.
                emitDiagnostic("[RNODE] \(config.host) stopped: \(lastErrorDescription ?? error.localizedDescription)")
                autoReconnect = false
                // So a configure still running can't replace the sentence above
                // with its own failure.
                configureRun &+= 1
                isConfiguring = false
                staleBond = true
                online = false
                interfaceReady = false

                // Kill the loop, not just its permission to start.
                //
                // `autoReconnect = false` above only stops a *new* loop:
                // `startReconnectLoop` guards on it, but neither
                // `attemptReconnect` nor `incrementReconnectAttempt` did, and
                // this branch is reached from paths that have already started
                // one. The ordinary reflash sequence does exactly that — the
                // link drops during characteristic discovery and iOS reports it
                // as `peripheralDisconnected`, "an ordinary and genuinely
                // retryable error" in `BLETransport`'s own words, so a loop is
                // running by the time the *next* connect returns
                // `.pairingRemoved` and lands here.
                //
                // A surviving loop undoes every line above it. Its phase-1 wait
                // expires, `incrementReconnectAttempt` assigns
                // `.reconnecting` straight onto `state`, and the row flips off
                // `.disconnected` back to CONNECTING — build 19's exact
                // symptom, restored about twenty seconds after being fixed.
                // Its next `attemptReconnect` then finds the nil'd transport
                // and calls `setupTransport()`, minting the second
                // `CBCentralManager` on the shared restore identifier the
                // teardown below exists to prevent, and re-raising the iOS
                // pairing dialog every 2–30 s forever. It also strands
                // `NodeService.retryStaleBonds`: `connect()` guards on
                // `state == .disconnected` and returns *without throwing*, so
                // the recovery route logs an attempt it never made.
                //
                // Same three lines `disconnect()` uses, for the same reason.
                reconnectTask?.cancel()
                reconnectTask = nil
                reconnectAttempt = 0

                // Discard the transport, on the teardown order `superviseConnecting`
                // spells out: shut it down — manager and all — and nil it *before*
                // anything can build a replacement. This is new work on this path
                // and it is not tidiness. `connect()` is now reachable again from
                // `.disconnected`, and it goes straight to `setupTransport()`,
                // which overwrites `self.transport`. Leaving the old one in place
                // would mint a second `CBCentralManager` on the same restore
                // identifier for every retry — the duplicate-identifier misuse
                // this file has traced once already to a manager stuck at
                // `.unsupported`.
                //
                // Nothing is lost with it: the peripheral identifier lives in
                // `config`, so the rebuilt transport still reconnects directly
                // without scanning.
                transport?.shutdown()
                transport = nil
                #if canImport(CoreBluetooth)
                bleTransport = nil
                #endif

                await transitionState(to: .disconnected)
                return
            }

            // isConfiguring will be cleared by configureDevice()'s defer if it was running.
            // If not in a reconnect cycle, start one.
            if !isConfiguring && autoReconnect {
                await startReconnectLoop()
            }
        }
    }

    // MARK: - Device Configuration

    /// Configure the RNode device once the transport is up.
    ///
    /// Follows Python configure_device sequence (lines 424-467):
    /// 1. Reset radio state
    /// 2. Send detect handshake
    /// 3. Wait for detect response (5s timeout)
    /// 4. Validate firmware version (>= 1.52)
    /// 5. If radioConfig set: initialize radio and validate
    /// 6. Transition to connected state
    private func configureDevice() async {
        configureRun &+= 1
        let run = configureRun
        isConfiguring = true
        defer { if run == configureRun { isConfiguring = false } }
        logger.error("[RNODE] configureDevice() starting")

        // Wait for RNode firmware to initialize after the transport comes up.
        // Python RNodeInterface does time.sleep(2.0) after serial open, for
        // every bearer (configure_device, line 425).
        // The BLE probe (wizard) may have already set detected=true from its
        // own detect command during this delay. We reset AFTER the delay.
        logger.error("[RNODE] Waiting 2s for firmware init...")
        try? await Task.sleep(nanoseconds: 2_000_000_000)
        guard run == configureRun else { return }

        // Reset state AFTER the delay to clear any stale probe responses
        resetRadioState()

        // Send CMD_LEAVE to reset any stale host session from a previous connection.
        // If the app was force-killed (low memory, user force-quit), our disconnect()
        // never ran and the RNode stayed in "host mode." In host mode the display
        // shows the last framebuffer (not the waterfall) and TX may be blocked.
        // CMD_LEAVE with 0xFF tells the firmware to return to standalone mode.
        // Safe to send even if no previous host was connected — it's a no-op then.
        do {
            try await sendKISSCommand(RNodeConstants.CMD_LEAVE, payload: Data([0xFF]))
            logger.error("[RNODE] CMD_LEAVE sent to reset any stale host session")
        } catch {
            logger.error("[RNODE] CMD_LEAVE failed (OK if fresh connect): \(error.localizedDescription, privacy: .public)")
        }
        try? await Task.sleep(nanoseconds: 100_000_000) // 100ms for firmware to process

        // Send detect handshake (with retry)
        var detectAttempt = 0
        let maxDetectAttempts = 3
        while detectAttempt < maxDetectAttempts {
            detectAttempt += 1
            logger.error("[RNODE] Sending detect handshake (attempt \(detectAttempt, privacy: .public)/\(maxDetectAttempts, privacy: .public))...")

            do {
                try await detect()
                logger.error("[RNODE] Detect handshake sent OK")
            } catch {
                logger.error("[RNODE] Detect handshake FAILED: \(error.localizedDescription, privacy: .public)")
                guard run == configureRun else { return }
                if detectAttempt >= maxDetectAttempts {
                    lastErrorDescription = "Detect handshake failed: \(error.localizedDescription)"
                    notifyError(RNodeError.detectFailed)
                    await dropLinkAndRetry()
                    return
                }
                try? await Task.sleep(nanoseconds: 1_000_000_000)
                continue
            }

            // Wait up to 5 seconds for ALL handshake responses:
            // CMD_DETECT (sets detected=true), CMD_FW_VERSION (sets majVersion+minVersion),
            // CMD_PLATFORM (sets platform), CMD_MCU (sets mcu)
            let startTime = Date()
            while Date().timeIntervalSince(startTime) < 5.0 {
                if detected && majVersion > 0 {
                    // Got detect response AND firmware version
                    break
                }
                try? await Task.sleep(nanoseconds: 100_000_000) // 100ms
            }

            if detected && majVersion > 0 {
                break
            }

            logger.error("[RNODE] Detect attempt \(detectAttempt, privacy: .public): detected=\(self.detected, privacy: .public) fw=\(self.majVersion, privacy: .public).\(self.minVersion, privacy: .public), \(detectAttempt < maxDetectAttempts ? "retrying..." : "giving up", privacy: .public)")
            if detectAttempt < maxDetectAttempts {
                try? await Task.sleep(nanoseconds: 1_000_000_000)
            }
        }

        guard run == configureRun else { return }

        if !detected || majVersion == 0 {
            logger.error("[RNODE] Detect FAILED after \(maxDetectAttempts, privacy: .public) attempts: detected=\(self.detected, privacy: .public) fw=\(self.majVersion, privacy: .public).\(self.minVersion, privacy: .public)")
            lastErrorDescription = "RNode did not respond to detect handshake"
            notifyError(RNodeError.detectFailed)
            await dropLinkAndRetry()
            return
        }

        logger.error("[RNODE] Detected! FW \(self.majVersion, privacy: .public).\(self.minVersion, privacy: .public), platform=\(self.platform, privacy: .public), mcu=\(self.mcu, privacy: .public)")

        // Validate firmware version
        if majVersion < RNodeConstants.REQUIRED_FW_VER_MAJ ||
           (majVersion == RNodeConstants.REQUIRED_FW_VER_MAJ && minVersion < RNodeConstants.REQUIRED_FW_VER_MIN) {
            let error = RNodeError.firmwareVersionTooOld(major: majVersion, minor: minVersion)
            logger.error("[RNODE] Firmware too old: \(self.majVersion, privacy: .public).\(self.minVersion, privacy: .public)")
            lastErrorDescription = error.localizedDescription
            notifyError(error)
            await disconnect()
            return
        }

        firmwareOk = true

        // If radio config is set, initialize radio
        if let rc = radioConfig {
            logger.error("[RNODE] Initializing radio: freq=\(rc.frequency, privacy: .public) bw=\(rc.bandwidth, privacy: .public) sf=\(rc.spreadingFactor, privacy: .public) tx=\(rc.txPower, privacy: .public)")
            do {
                try await initRadio()
                logger.error("[RNODE] Radio init done, validating...")
                try await validateRadioState()
                logger.error("[RNODE] Radio validation passed")
            } catch {
                guard run == configureRun else { return }
                logger.error("[RNODE] Radio config FAILED: \(error.localizedDescription, privacy: .public)")
                lastErrorDescription = "Radio configuration failed: \(error.localizedDescription)"
                notifyError(error)
                await dropLinkAndRetry()
                return
            }
        } else {
            logger.error("[RNODE] No radioConfig set, skipping radio init")
        }

        // Send Columba logo to the RNode display BEFORE going online.
        // Must happen before interfaceReady=true to prevent data packets
        // from interleaving with framebuffer writes on the BLE queue.
        do {
            try await displayFramebufferLogo()
            logger.error("[RNODE] Framebuffer logo sent OK")
        } catch {
            // Non-fatal — RNode may not have a display, or display may not support framebuffer
            logger.error("[RNODE] Framebuffer logo failed (non-fatal): \(error.localizedDescription, privacy: .public)")
        }

        // The display write takes long enough for the link to go meanwhile.
        guard run == configureRun else { return }

        // Go online now that display is set up
        interfaceReady = true
        online = true

        // No-op on BLE. On TCP, keeps an idle socket to the radio from being
        // dropped unnoticed by something in the middle of it.
        startKeepaliveIfNeeded()

        // Success!
        logger.error("[RNODE] configureDevice() SUCCESS, transitioning to connected")
        await transitionState(to: .connected)

        // Drain anything queued while the interface was down.
        //
        // `processQueue()` is otherwise only reached from a successful `send`,
        // so packets queued during an outage waited for the *next* send to
        // arrive rather than going out when the link came back. On the
        // background-restore path there may be no next send for a long time —
        // the app was relaunched precisely because something arrived, not
        // because the user asked to transmit — so without this the queue sat
        // full until the app was next used.
        if !packetQueue.isEmpty {
            logger.error("[RNODE] Draining \(self.packetQueue.count, privacy: .public) queued packets after coming online")
            processQueue()
        }
    }

    // MARK: - Framebuffer Display

    /// Send the Columba logo to the RNode's OLED display via external framebuffer.
    ///
    /// Matches Python rnode_interface._display_logo() / display_image() / enable_external_framebuffer().
    ///
    /// Protocol:
    /// 1. Write 64 lines via CMD_FB_WRITE (0x43): payload = [line(1)] + [8 pixel bytes]
    /// 2. Enable external framebuffer via CMD_FB_EXT (0x41) with payload 0x01
    ///
    /// No sleep between writes: CoreBluetooth's internal FIFO queue guarantees delivery
    /// order regardless of write-without-response or write-with-response. We used to
    /// sleep 15ms between writes (matching Python's serial-port delay), but for async BLE
    /// the completion fires immediately (before ACK), so the sleeps never actually throttled
    /// anything — they just added unreliable delays. CMD_FB_EXT is queued last, so it
    /// arrives at the firmware after all 64 FB writes.
    private func displayFramebufferLogo() async throws {
        let imageData = columbaFramebufferData

        // 64 lines x 8 bytes/line = 512 bytes total
        let bytesPerLine = 8
        let lineCount = imageData.count / bytesPerLine

        logger.debug("[RNODE] FB: writing \(lineCount, privacy: .public) lines to framebuffer")

        for line in 0..<lineCount {
            let lineStart = line * bytesPerLine
            let lineEnd = lineStart + bytesPerLine
            let linePixels = imageData[lineStart..<lineEnd]
            // Payload: [line_number(1)] + [8 pixel bytes]
            let payload = Data([UInt8(line)]) + linePixels
            try await sendKISSCommand(RNodeConstants.CMD_FB_WRITE, payload: payload)
        }

        logger.debug("[RNODE] FB: all \(lineCount, privacy: .public) lines queued, sending CMD_FB_EXT")

        // Enable external framebuffer mode (shows our image instead of RNode's default UI).
        // CoreBluetooth FIFO ordering guarantees this arrives after all 64 CMD_FB_WRITE frames.
        try await sendKISSCommand(RNodeConstants.CMD_FB_EXT, payload: Data([0x01]))

        logger.debug("[RNODE] FB: CMD_FB_EXT sent OK")
    }

    /// Reset all radio echo state variables.
    private func resetRadioState() {
        rFrequency = nil
        rBandwidth = nil
        rTxPower = nil
        rSf = nil
        rCr = nil
        rState = nil
        rLock = nil
        rStatRssi = nil
        rStatSnr = nil
        rBatteryState = nil
        rBatteryPercent = nil
        radioStats.clear()
        rAirtimeShort = 0.0
        rAirtimeLong = 0.0
        rChannelLoadShort = 0.0
        rChannelLoadLong = 0.0
        rCurrentRssi = nil
        rNoiseFloor = nil
        rInterference = nil
        rStAlock = nil
        rLtAlock = nil
        detected = false
        firmwareOk = false
        online = false
        interfaceReady = false
    }

    /// Send detect handshake to RNode.
    ///
    /// Matches Python detect() (lines 483-487).
    /// Sends all four commands in one raw write:
    /// - CMD_DETECT with DETECT_REQ
    /// - CMD_FW_VERSION query
    /// - CMD_PLATFORM query
    /// - CMD_MCU query
    private func detect() async throws {
        // Build detect command sequence
        // Each command needs its own FEND..FEND pair (no shared FENDs).
        // Over BLE, shared FENDs cause the firmware to miss subsequent commands.
        let detectCommand = Data([
            KISS.FEND, RNodeConstants.CMD_DETECT, RNodeConstants.DETECT_REQ, KISS.FEND,
            KISS.FEND, RNodeConstants.CMD_FW_VERSION, 0x00, KISS.FEND,
            KISS.FEND, RNodeConstants.CMD_PLATFORM, 0x00, KISS.FEND,
            KISS.FEND, RNodeConstants.CMD_MCU, 0x00, KISS.FEND
        ])

        guard let transport = transport else {
            throw InterfaceError.notConnected
        }

        noteTransportWrite()

        // Use sendRaw since this is pre-built KISS frames
        try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
            transport.sendRaw(detectCommand) { error in
                if let error = error {
                    continuation.resume(throwing: error)
                } else {
                    continuation.resume()
                }
            }
        }
    }

    // MARK: - TCP Keepalive

    /// When the transport was last written to, for the TCP keepalive.
    private var lastTransportWrite: Date = .distantPast

    /// Keepalive task, non-nil only while a TCP interface is online.
    private var keepaliveTask: Task<Void, Never>?

    /// Record a write so the keepalive can tell an idle link from a busy one.
    private func noteTransportWrite() {
        lastTransportWrite = Date()
    }

    /// Keep an idle TCP link to the radio alive, and notice when it has died.
    ///
    /// BLE does not need this — the link layer has its own supervision timeout,
    /// and a dropped connection is reported through CoreBluetooth. A TCP socket
    /// gives neither: an idle one can be dropped by any NAT or firewall between
    /// here and the radio, and nothing surfaces until the next write, which for
    /// a receive-only interface may be hours away.
    ///
    /// Re-running the detect handshake is what the reference sends
    /// (RNodeInterface.py:1148-1151) and it needs no new firmware support. The
    /// responses land in the ordinary command handlers, where they re-assert
    /// state that is already true.
    ///
    /// **Not measured against hardware.** That an idle NAT binding expires, and
    /// that traffic prevents it, is general to TCP rather than anything
    /// established here; how long a socket to a vanished RNode takes to surface
    /// as a send error on Darwin has not been measured.
    private func startKeepaliveIfNeeded() {
        guard isTCP, keepaliveTask == nil else { return }

        keepaliveTask = Task { [weak self] in
            while !Task.isCancelled {
                // Tick well inside the interval rather than sleeping to the
                // deadline, since a write may land at any point during the wait.
                try? await Task.sleep(nanoseconds: 1_000_000_000)
                if Task.isCancelled { return }
                await self?.sendKeepaliveIfIdle()
            }
        }
    }

    /// Stop the keepalive. Safe to call when none is running.
    private func stopKeepalive() {
        keepaliveTask?.cancel()
        keepaliveTask = nil
    }

    /// Send a keepalive if the link has been idle long enough to need one.
    private func sendKeepaliveIfIdle() async {
        guard online, isTCP else { return }
        guard Date().timeIntervalSince(lastTransportWrite) >= RNodeConstants.TCP_KEEPALIVE_INTERVAL else { return }

        do {
            try await detect()
        } catch {
            // A failed write is the first hard evidence the socket is gone.
            // Reconnecting beats staying online against a link that cannot
            // carry anything, which is the state this exists to detect.
            logger.error("[RNODE] TCP keepalive failed, reconnecting: \(error.localizedDescription, privacy: .public)")
            lastErrorDescription = error.localizedDescription
            online = false
            interfaceReady = false
            stopKeepalive()
            if autoReconnect {
                await startReconnectLoop()
            }
        }
    }

    /// Delay between radio config commands (150ms, matches Python CONFIG_DELAY).
    private let configDelay: UInt64 = 150_000_000

    /// Initialize radio with configured parameters.
    ///
    /// Matches Python initRadio() (lines 470-481).
    /// Sends configuration commands in order with CONFIG_DELAY (150ms) between each:
    /// 1. Frequency (4 bytes big-endian)
    /// 2. Bandwidth (4 bytes big-endian)
    /// 3. TX Power (1 byte)
    /// 4. Spreading Factor (1 byte)
    /// 5. Coding Rate (1 byte)
    /// 6. Short-term airtime lock (optional, 2 bytes big-endian)
    /// 7. Long-term airtime lock (optional, 2 bytes big-endian)
    /// 8. Radio state ON (1 byte)
    private func initRadio() async throws {
        guard let config = radioConfig else {
            throw RNodeError.notConfigured
        }

        try await setFrequency(config.frequency)
        try await Task.sleep(nanoseconds: configDelay)

        try await setBandwidth(config.bandwidth)
        try await Task.sleep(nanoseconds: configDelay)

        try await setTXPower(config.txPower)
        try await Task.sleep(nanoseconds: configDelay)

        try await setSpreadingFactor(config.spreadingFactor)
        try await Task.sleep(nanoseconds: configDelay)

        try await setCodingRate(config.codingRate)
        try await Task.sleep(nanoseconds: configDelay)

        if let stAlock = config.stAlock {
            try await setSTALock(stAlock)
            try await Task.sleep(nanoseconds: configDelay)
        }
        if let ltAlock = config.ltAlock {
            try await setLTALock(ltAlock)
            try await Task.sleep(nanoseconds: configDelay)
        }

        try await setRadioState(RNodeConstants.RADIO_STATE_ON)
        try await Task.sleep(nanoseconds: configDelay)

        // Extra BLE settling time after radio ON.
        // Python Android RNodeInterface does time.sleep(1) here over BLE.
        // Without this, the LoRa radio can still be initialising its calibration
        // when we call validateRadioState(), leading to display artifacts (5 solid
        // vertical lines on the waterfall) and blocked TX.
        try await Task.sleep(nanoseconds: 1_000_000_000)
    }

    /// Validate radio state by comparing echoed values to requested values.
    ///
    /// Matches Python validateRadioState() (RNS 1.4.2 RNodeInterface.py:660-690),
    /// plus the coding-rate check that reference omits — see
    /// `validateRadioEcho` for why.
    private func validateRadioState() async throws {
        guard let config = radioConfig else {
            throw RNodeError.notConfigured
        }

        // Settling time before the echoes are read. The reference waits longer
        // on TCP than on BLE (RNodeInterface.py:663-664: `if self.use_ble:
        // sleep(1.00)` / `elif self.use_tcp: sleep(1.5)`).
        try await Task.sleep(nanoseconds: isTCP ? 1_500_000_000 : 1_000_000_000)

        try Self.validateRadioEcho(
            config: config,
            frequency: rFrequency,
            bandwidth: rBandwidth,
            txPower: rTxPower,
            spreadingFactor: rSf,
            codingRate: rCr,
            state: rState
        )
    }

    /// Compare the parameters an RNode echoed back against the ones pushed to it.
    ///
    /// Checks:
    /// - Frequency within 100 Hz tolerance
    /// - Bandwidth exact match
    /// - TX power exact match
    /// - Spreading factor exact match
    /// - Coding rate exact match
    /// - Radio state is ON
    ///
    /// **Coding rate is not checked by the Python reference.** RNS 1.4.2's
    /// `validateRadioState` (RNodeInterface.py:670-685) compares frequency,
    /// bandwidth, TX power, spreading factor and radio state, and nothing else;
    /// `r_cr` is parsed at line 821 and used only to compute the advertised
    /// bitrate. This port inherited that gap. It matters because coding rate is
    /// part of the LoRa PHY: two radios that agree on frequency, bandwidth and
    /// spreading factor but disagree on coding rate cannot decode each other,
    /// and every check above still passes, so both interfaces come online and
    /// report themselves connected. There is nothing in any log to contradict
    /// the conclusion that it is an RF or range problem.
    ///
    /// A missing echo is fatal here, exactly as it is for the other five
    /// parameters. Tolerating it would reintroduce the same silent mismatch on
    /// any firmware that does not answer CMD_CR. We have no RNode to confirm
    /// which firmwares echo it; what is on the record is that the Python
    /// reference calls `updateBitrate()` only from its CMD_CR branch
    /// (RNodeInterface.py:820-823), so an interface whose bitrate it reports at
    /// all is one that answered.
    ///
    /// Split out from `validateRadioState()` so the comparison can be exercised
    /// without hardware: the echo fields it reads are populated by transport
    /// callbacks, and the caller sleeps a second before reading them.
    ///
    /// - Throws: `RNodeError.radioConfigFailed` naming the parameter and both values.
    internal static func validateRadioEcho(
        config: RadioConfig,
        frequency: UInt32?,
        bandwidth: UInt32?,
        txPower: UInt8?,
        spreadingFactor: UInt8?,
        codingRate: UInt8?,
        state: UInt8?
    ) throws {
        // Validate frequency (100 Hz tolerance)
        if let rFreq = frequency {
            let freqDiff = abs(Int64(config.frequency) - Int64(rFreq))
            if freqDiff > 100 {
                throw RNodeError.radioConfigFailed("Frequency mismatch: expected \(config.frequency) Hz, got \(rFreq) Hz (diff: \(freqDiff) Hz)")
            }
        } else {
            throw RNodeError.radioConfigFailed("No frequency echo received from RNode")
        }

        // Validate bandwidth (exact match)
        if let rBw = bandwidth {
            if config.bandwidth != rBw {
                throw RNodeError.radioConfigFailed("Bandwidth mismatch: expected \(config.bandwidth) Hz, got \(rBw) Hz")
            }
        } else {
            throw RNodeError.radioConfigFailed("No bandwidth echo received from RNode")
        }

        // Validate TX power (exact match)
        if let rTx = txPower {
            if config.txPower != rTx {
                throw RNodeError.radioConfigFailed("TX power mismatch: expected \(config.txPower) dBm, got \(rTx) dBm")
            }
        } else {
            throw RNodeError.radioConfigFailed("No TX power echo received from RNode")
        }

        // Validate spreading factor (exact match)
        if let rSpread = spreadingFactor {
            if config.spreadingFactor != rSpread {
                throw RNodeError.radioConfigFailed("Spreading factor mismatch: expected \(config.spreadingFactor), got \(rSpread)")
            }
        } else {
            throw RNodeError.radioConfigFailed("No spreading factor echo received from RNode")
        }

        // Validate coding rate (exact match).
        // Reported as 4/N because that is how the parameter is written
        // everywhere a user meets it, and N is literally the echoed byte:
        // `setCodingRate` sends the denominator (5-8 for 4/5-4/8) and the
        // reference divides by it directly (`4.0/self.r_cr`, line 695).
        if let rCoding = codingRate {
            if config.codingRate != rCoding {
                throw RNodeError.radioConfigFailed("Coding rate mismatch: expected 4/\(config.codingRate), got 4/\(rCoding)")
            }
        } else {
            throw RNodeError.radioConfigFailed("No coding rate echo received from RNode")
        }

        // Validate radio state is ON
        if let rSt = state {
            if rSt != RNodeConstants.RADIO_STATE_ON {
                throw RNodeError.radioConfigFailed("Radio state is not ON: got state \(rSt)")
            }
        } else {
            throw RNodeError.radioConfigFailed("No radio state echo received from RNode")
        }

        // All validation passed
    }

    // MARK: - Radio Configuration Setters

    /// Send KISS command and wait for completion.
    private func sendKISSCommand(_ command: UInt8, payload: Data) async throws {
        guard let transport = transport else {
            throw InterfaceError.notConnected
        }

        noteTransportWrite()

        try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
            transport.sendCommand(command, payload: payload) { error in
                if let error = error {
                    continuation.resume(throwing: error)
                } else {
                    continuation.resume()
                }
            }
        }
    }

    /// Set radio frequency (4 bytes big-endian).
    private func setFrequency(_ freq: UInt32) async throws {
        let payload = Data([
            UInt8(freq >> 24),
            UInt8((freq >> 16) & 0xFF),
            UInt8((freq >> 8) & 0xFF),
            UInt8(freq & 0xFF)
        ])
        try await sendKISSCommand(RNodeConstants.CMD_FREQUENCY, payload: payload)
    }

    /// Set radio bandwidth (4 bytes big-endian).
    private func setBandwidth(_ bw: UInt32) async throws {
        let payload = Data([
            UInt8(bw >> 24),
            UInt8((bw >> 16) & 0xFF),
            UInt8((bw >> 8) & 0xFF),
            UInt8(bw & 0xFF)
        ])
        try await sendKISSCommand(RNodeConstants.CMD_BANDWIDTH, payload: payload)
    }

    /// Set transmit power (1 byte).
    private func setTXPower(_ power: UInt8) async throws {
        let payload = Data([power])
        try await sendKISSCommand(RNodeConstants.CMD_TXPOWER, payload: payload)
    }

    /// Set spreading factor (1 byte).
    private func setSpreadingFactor(_ sf: UInt8) async throws {
        let payload = Data([sf])
        try await sendKISSCommand(RNodeConstants.CMD_SF, payload: payload)
    }

    /// Set coding rate (1 byte).
    private func setCodingRate(_ cr: UInt8) async throws {
        let payload = Data([cr])
        try await sendKISSCommand(RNodeConstants.CMD_CR, payload: payload)
    }

    /// Set short-term airtime lock (2 bytes big-endian, percentage * 100).
    private func setSTALock(_ percentage: Float) async throws {
        let value = UInt16(percentage * 100)
        let payload = Data([
            UInt8(value >> 8),
            UInt8(value & 0xFF)
        ])
        try await sendKISSCommand(RNodeConstants.CMD_ST_ALOCK, payload: payload)
    }

    /// Set long-term airtime lock (2 bytes big-endian, percentage * 100).
    private func setLTALock(_ percentage: Float) async throws {
        let value = UInt16(percentage * 100)
        let payload = Data([
            UInt8(value >> 8),
            UInt8(value & 0xFF)
        ])
        try await sendKISSCommand(RNodeConstants.CMD_LT_ALOCK, payload: payload)
    }

    /// Set radio state (1 byte).
    private func setRadioState(_ state: UInt8) async throws {
        let payload = Data([state])
        try await sendKISSCommand(RNodeConstants.CMD_RADIO_STATE, payload: payload)
    }

    // MARK: - Data & Command Handling

    /// Handle received data frame (CMD_DATA).
    private func handleDataReceived(_ data: Data) {
        // Only deliver data when online (Python line 1063)
        guard online else { return }

        bytesReceived += UInt64(data.count)
        radioStats.setCounters(sent: bytesSent, received: bytesReceived)

        // The radio sends this packet's RSSI and SNR just before the data
        // frame; keep them before they are cleared.
        radioStats.recordPacket(rssi: rStatRssi.map(Double.init), snr: rStatSnr)

        // Clear per-packet stats (Python process_incoming line 704)
        rStatRssi = nil
        rStatSnr = nil

        notifyPacketReceived(data)
    }

    /// Handle received KISS command.
    ///
    /// Dispatches based on command byte to appropriate handler.
    /// Matches Python readLoop command dispatch (lines 781-1131).
    private func handleCommand(_ command: UInt8, _ payload: Data) {
        logger.error("[RNODE] CMD 0x\(String(format: "%02X", command), privacy: .public) payload=\(payload.map { String(format: "%02x", $0) }.joined(separator: " "), privacy: .public)")
        // Guard all payload access with bounds checks
        switch command {
        case RNodeConstants.CMD_DETECT:
            handleCmdDetect(payload)

        case RNodeConstants.CMD_FW_VERSION:
            handleCmdFwVersion(payload)

        case RNodeConstants.CMD_PLATFORM:
            handleCmdPlatform(payload)

        case RNodeConstants.CMD_MCU:
            handleCmdMcu(payload)

        case RNodeConstants.CMD_FREQUENCY:
            handleCmdFrequency(payload)

        case RNodeConstants.CMD_BANDWIDTH:
            handleCmdBandwidth(payload)

        case RNodeConstants.CMD_TXPOWER:
            handleCmdTxPower(payload)

        case RNodeConstants.CMD_SF:
            handleCmdSf(payload)

        case RNodeConstants.CMD_CR:
            handleCmdCr(payload)

        case RNodeConstants.CMD_RADIO_STATE:
            handleCmdRadioState(payload)

        case RNodeConstants.CMD_RADIO_LOCK:
            handleCmdRadioLock(payload)

        case RNodeConstants.CMD_ST_ALOCK:
            handleCmdStAlock(payload)

        case RNodeConstants.CMD_LT_ALOCK:
            handleCmdLtAlock(payload)

        case RNodeConstants.CMD_STAT_CHTM:
            handleCmdStatChtm(payload)

        case RNodeConstants.CMD_STAT_RSSI:
            handleCmdStatRssi(payload)

        case RNodeConstants.CMD_STAT_SNR:
            handleCmdStatSnr(payload)

        case RNodeConstants.CMD_STAT_BAT:
            handleCmdStatBat(payload)

        case RNodeConstants.CMD_READY:
            handleCmdReady()

        case RNodeConstants.CMD_ERROR:
            handleCmdError(payload)

        case RNodeConstants.CMD_RESET:
            handleCmdReset(payload)

        // Sent by the radio on its own; Hail asks for neither. Kept for
        // Instruments, read-only.
        case RNodeConstants.CMD_STAT_TEMP:
            radioStats.setTemperature(RNodeRadioStats.decodeTemperature(payload))

        case RNodeConstants.CMD_STAT_CSMA:
            if let contention = RNodeRadioStats.decodeContention(payload) {
                radioStats.setContention(contention)
            }

        // Commands not relevant to v1.1 (log and ignore). PHYPRM (symbol
        // time, preamble, CSMA slot, DIFS) is config the radio echoes; not
        // kept until something shows it.
        case RNodeConstants.CMD_STAT_PHYPRM,
             RNodeConstants.CMD_FB_READ,
             RNodeConstants.CMD_DISP_READ,
             RNodeConstants.CMD_RANDOM:
            break

        default:
            // Unknown command
            logger.debug("Unknown command: 0x\(String(format: "%02X", command), privacy: .public)")
        }
    }

    // MARK: - Command Handlers

    private func handleCmdDetect(_ payload: Data) {
        guard !payload.isEmpty else {
            logger.error("[RNODE] CMD_DETECT with empty payload")
            return
        }
        if payload[0] == RNodeConstants.DETECT_RESP {
            logger.error("[RNODE] CMD_DETECT: DETECTED (0x46 received)")
            detected = true
        } else {
            logger.error("[RNODE] CMD_DETECT: unexpected response 0x\(String(format: "%02X", payload[0]), privacy: .public)")
            detected = false
        }
    }

    private func handleCmdFwVersion(_ payload: Data) {
        guard payload.count >= 2 else { return }
        majVersion = payload[0]
        minVersion = payload[1]
        radioStats.setFirmwareVersion("\(majVersion).\(minVersion)")
        logger.info("Firmware version: \(self.majVersion, privacy: .public).\(self.minVersion, privacy: .public)")
    }

    private func handleCmdPlatform(_ payload: Data) {
        guard !payload.isEmpty else { return }
        platform = payload[0]
    }

    private func handleCmdMcu(_ payload: Data) {
        guard !payload.isEmpty else { return }
        mcu = payload[0]
    }

    private func handleCmdFrequency(_ payload: Data) {
        guard payload.count >= 4 else { return }
        rFrequency = UInt32(payload[0]) << 24 |
                     UInt32(payload[1]) << 16 |
                     UInt32(payload[2]) << 8 |
                     UInt32(payload[3])
    }

    private func handleCmdBandwidth(_ payload: Data) {
        guard payload.count >= 4 else { return }
        rBandwidth = UInt32(payload[0]) << 24 |
                     UInt32(payload[1]) << 16 |
                     UInt32(payload[2]) << 8 |
                     UInt32(payload[3])
    }

    private func handleCmdTxPower(_ payload: Data) {
        guard !payload.isEmpty else { return }
        rTxPower = payload[0]
    }

    private func handleCmdSf(_ payload: Data) {
        guard !payload.isEmpty else { return }
        rSf = payload[0]
    }

    private func handleCmdCr(_ payload: Data) {
        guard !payload.isEmpty else { return }
        rCr = payload[0]
    }

    private func handleCmdRadioState(_ payload: Data) {
        guard !payload.isEmpty else { return }
        rState = payload[0]
    }

    private func handleCmdRadioLock(_ payload: Data) {
        guard !payload.isEmpty else { return }
        rLock = payload[0]
    }

    /// CMD_ST_ALOCK (0x0B): RNode echoes back the configured short-term airtime limit.
    /// Python: r_st_alock = (data[0]<<8 | data[1]) / 100.0
    private func handleCmdStAlock(_ payload: Data) {
        guard payload.count >= 2 else { return }
        let raw = UInt16(payload[0]) << 8 | UInt16(payload[1])
        rStAlock = Double(raw) / 100.0
    }

    /// CMD_LT_ALOCK (0x0C): RNode echoes back the configured long-term airtime limit.
    /// Python: r_lt_alock = (data[0]<<8 | data[1]) / 100.0
    private func handleCmdLtAlock(_ payload: Data) {
        guard payload.count >= 2 else { return }
        let raw = UInt16(payload[0]) << 8 | UInt16(payload[1])
        rLtAlock = Double(raw) / 100.0
    }

    /// CMD_STAT_CHTM (0x25): Channel time monitoring stats, sent ~every 1s when radio is online.
    ///
    /// Python field mapping (11 bytes):
    ///   [0-1] ats: short-term airtime usage (per 100 = %)
    ///   [2-3] atl: long-term airtime usage (per 100 = %)
    ///   [4-5] cus: short-term channel load (per 100 = %)
    ///   [6-7] cul: long-term channel load (per 100 = %)
    ///   [8]   crs: current RSSI (crs - RSSI_OFFSET)
    ///   [9]   nfl: noise floor (nfl - RSSI_OFFSET)
    ///   [10]  ntf: interference (0xFF = none, else ntf - RSSI_OFFSET)
    private func handleCmdStatChtm(_ payload: Data) {
        guard payload.count >= 11 else { return }
        rAirtimeShort     = Double(UInt16(payload[0]) << 8 | UInt16(payload[1])) / 100.0
        rAirtimeLong      = Double(UInt16(payload[2]) << 8 | UInt16(payload[3])) / 100.0
        rChannelLoadShort = Double(UInt16(payload[4]) << 8 | UInt16(payload[5])) / 100.0
        rChannelLoadLong  = Double(UInt16(payload[6]) << 8 | UInt16(payload[7])) / 100.0
        rCurrentRssi      = Int(payload[8]) - 157
        rNoiseFloor       = Int(payload[9]) - 157
        rInterference     = payload[10] == 0xFF ? nil : Int(payload[10]) - 157

        radioStats.setChannel(airtimeShort: rAirtimeShort,
                              airtimeLong: rAirtimeLong,
                              loadShort: rChannelLoadShort,
                              loadLong: rChannelLoadLong,
                              ambientRssi: rCurrentRssi.map(Double.init),
                              noiseFloor: rNoiseFloor.map(Double.init),
                              interference: rInterference.map(Double.init))
    }

    private func handleCmdStatRssi(_ payload: Data) {
        guard !payload.isEmpty else { return }
        // RSSI_OFFSET = 157 (Python line 115)
        rStatRssi = Int(payload[0]) - 157
        radioStats.setSignal(rssi: rStatRssi.map(Double.init), snr: nil)
    }

    private func handleCmdStatSnr(_ payload: Data) {
        guard !payload.isEmpty else { return }
        // SNR is signed byte in 0.25 dB increments — divide by 4 (Python line 870)
        rStatSnr = Double(Int8(bitPattern: payload[0])) / 4.0
        radioStats.setSignal(rssi: nil, snr: rStatSnr)
    }

    private func handleCmdStatBat(_ payload: Data) {
        guard payload.count >= 2 else { return }
        rBatteryState = payload[0]
        rBatteryPercent = min(payload[1], 100)
        // The state byte is carried through as the radio sent it rather than
        // collapsed into a Bool here.
        //
        // It was `charging: state == 0x01`, which is very likely backwards —
        // the RNode firmware's battery report conventionally uses 0x01 for
        // *discharging*, 0x02 for charging and 0x03 for charged. That could not
        // be confirmed against the firmware from here, and a charging indicator
        // that is inverted is worse than none, so the raw value is passed on
        // and the interpretation is left to whoever can check it against a
        // radio on a cable.
        radioStats.setBattery(percent: rBatteryPercent.map(Double.init),
                              rawState: rBatteryState)
    }

    private func handleCmdReady() {
        // Flow control - Plan 03 implements processQueue()
        processQueue()
    }

    private func handleCmdError(_ payload: Data) {
        guard !payload.isEmpty else { return }
        let errorCode = payload[0]

        switch errorCode {
        case RNodeConstants.ERROR_INITRADIO:
            // Start over, as the reference does (`IOError("Radio initialisation
            // failure")` ends its read loop and reopens the port).
            lastErrorDescription = "Radio initialization failed"
            notifyError(RNodeError.radioInitFailed)
            Task { await dropLinkAndRetry() }

        case RNodeConstants.ERROR_TXFAILED:
            // Log but stay connected
            notifyError(RNodeError.transmitFailed)

        case RNodeConstants.ERROR_QUEUE_FULL:
            // Log but stay connected
            notifyError(RNodeError.queueFull)

        case RNodeConstants.ERROR_MEMORY_LOW:
            // Log only
            logger.warning("RNode memory low")

        case RNodeConstants.ERROR_MODEM_TIMEOUT:
            // Log only
            logger.warning("RNode modem timeout")

        case RNodeConstants.ERROR_INVALID_CONFIG:
            lastErrorDescription = "Invalid configuration — TX power may exceed device limits"
            notifyError(RNodeError.invalidConfig)
            Task { await disconnect() }

        default:
            // Unknown error
            notifyError(RNodeError.unknownHardwareError(errorCode))
        }
    }

    private func handleCmdReset(_ payload: Data) {
        guard !payload.isEmpty else { return }
        // ESP32 reset detection (Python line 1127-1131)
        if payload[0] == 0xF8 && platform == RNodeConstants.PLATFORM_ESP32 && online {
            // Dropping the link matters here. A serial port survives the reset,
            // and `connect()` on a transport that is still up does nothing, so
            // the radio would never be configured again.
            logger.warning("ESP32 reset detected, triggering reconnection")
            Task { await dropLinkAndRetry() }
        }
    }

    /// Process packet queue when CMD_READY received.
    ///
    /// Drains one packet from queue and re-sends it.
    /// If queue is empty, unlocks interfaceReady.
    private func processQueue() {
        if !packetQueue.isEmpty {
            let data = packetQueue.removeFirst()
            interfaceReady = true
            // Re-enter send path for queued packet
            Task { [weak self] in
                do {
                    try await self?.send(data)
                } catch {
                    // Log send failure for queued packet
                    self?.logger.error("Failed to send queued packet: \(error.localizedDescription, privacy: .public)")
                }
            }
        } else {
            interfaceReady = true
        }
    }

    // MARK: - Reconnection Logic

    /// Give up on this connection, but not on the radio.
    ///
    /// For a radio that accepts the link and then doesn't come up: it didn't
    /// answer the handshake, or didn't take its settings. Those used to call
    /// `disconnect()`, which turns `autoReconnect` off, so one bad start left the
    /// radio dead until somebody reconnected it by hand. The reference treats
    /// all of them as reasons to reopen the port and try again
    /// (`RNodeInterface.py` `reconnect_port`).
    ///
    /// Two failures stay with `disconnect()` or its equivalent, because trying
    /// again cannot fix them: firmware that is too old, and settings the radio
    /// refuses outright. A stale pairing has its own stop in
    /// `handleTransportStateChange`.
    ///
    /// The link has to be dropped first, since `connect()` does nothing on a
    /// transport that is already up. The transport itself is kept, for the
    /// reasons in `attemptReconnect`. One that is not up is left alone: it is
    /// already finding its own way back. Queued packets are kept too.
    private func dropLinkAndRetry() async {
        guard autoReconnect else { return }

        configureRun &+= 1
        isConfiguring = false
        stopKeepalive()
        resetRadioState()

        if let transport, transport.state == .connected {
            transport.disconnect()
        }

        // Said here as well as in `startReconnectLoop`, which does nothing when
        // a loop is already running. That loop takes `.connected` to mean it is
        // finished.
        if reconnectTask != nil {
            reconnectAttempt = max(reconnectAttempt, 1)
            await transitionState(to: .reconnecting(attempt: reconnectAttempt))
        }
        await startReconnectLoop()
    }

    /// Start the reconnection loop.
    ///
    /// This runs until reconnection succeeds or disconnect() is called.
    /// Never gives up - unlimited retries.
    private func startReconnectLoop() async {
        guard autoReconnect else { return }
        guard reconnectTask == nil else { return } // Already reconnecting

        reconnectAttempt = 1
        await transitionState(to: .reconnecting(attempt: reconnectAttempt))

        reconnectTask = Task { [weak self] in
            guard let self = self else { return }

            while !Task.isCancelled {
                let attempt = await self.getReconnectAttempt()
                let delay = await self.calculateDelay(forAttempt: attempt)

                // Wait before attempting
                do {
                    try await Task.sleep(nanoseconds: UInt64(delay * 1_000_000_000))
                } catch {
                    // Task cancelled
                    return
                }

                // Check if cancelled during sleep
                if Task.isCancelled { return }

                // Attempt reconnection (starts BLE scan, returns immediately)
                await self.attemptReconnect()

                // Wait for the full connect+configure cycle to finish before retrying.
                // configureDevice() takes ~12s; without this wait we would create a new
                // BLETransport while the old one is still running configureDevice(), orphaning
                // the active BLE connection and preventing the framebuffer logo from being sent.
                //
                // Phase 1: Wait for BLE to connect and configure to start (isConfiguring=true).
                // This has a max timeout matching the BLE scan timeout (~20s).
                var scanWait = 0
                while !Task.isCancelled && scanWait < 200 { // 200 × 100ms = 20s
                    if await self.isConfiguring { break }
                    if await self.state == .connected { break }
                    try? await Task.sleep(nanoseconds: 100_000_000) // 100ms
                    scanWait += 1
                }
                if Task.isCancelled { return }

                // Phase 2: Wait for configure to complete (isConfiguring → false).
                while !Task.isCancelled {
                    if !(await self.isConfiguring) { break }
                    try? await Task.sleep(nanoseconds: 200_000_000) // 200ms
                }
                if Task.isCancelled { return }

                // Check if configure succeeded
                if await self.finishReconnecting() { return } // Success!
                if Task.isCancelled { return }

                // Configure failed or timed out — retry
                await self.incrementReconnectAttempt()
            }
        }
    }

    /// Get current reconnection attempt number.
    private func getReconnectAttempt() -> Int {
        return reconnectAttempt
    }

    /// Calculate delay for a given attempt.
    private func calculateDelay(forAttempt attempt: Int) -> TimeInterval {
        return backoff.nextDelay(attempt: attempt - 1) // Backoff uses 0-based attempts
    }

    /// Attempt a single reconnection.
    private func attemptReconnect() async {
        // Reconnection was called off while this cycle was between its sleep
        // and here. `startReconnectLoop` checks `autoReconnect` once, on the
        // way in, which is no help to a loop that was already running when
        // something cleared it — and the two callers that clear it,
        // `disconnect()` and the stale-bond branch of
        // `handleTransportStateChange`, both mean "stop", not "stop next time".
        // Below this line the transport is rebuilt and connected, so a stale
        // bond would raise the pairing dialog again from here.
        guard autoReconnect else { return }

        // The keepalive belongs to the connection being retried, and its own
        // failure path is one of the things that gets us here.
        stopKeepalive()

        // Retry on the transport we already have, rather than replacing it.
        //
        // Rebuilding was actively causing the failure it was trying to recover
        // from. `BLETransport.disconnect()` dispatches its work onto the
        // transport's own serial queue and returns immediately, so the old
        // transport's `cancelPeripheralConnection` ran *after* the replacement
        // had already scanned, matched and connected to the same RNode — and it
        // cancels against the same peripheral, tearing down the physical link
        // the new transport was in the middle of using. Worse, `BLETransport`
        // has no `deinit`, so the discarded `CBCentralManager` was invalidated
        // only whenever ARC got round to it, and a deallocating central manager
        // drops its connections too. Both land as
        //
        //     Lost connection to RNode ...: The specified device has
        //     disconnected from us.
        //
        // arriving a moment after "Found NUS service, discovering
        // characteristics" — at any signal strength, which is why moving the
        // radio closer never helped.
        //
        // Every rebuild also minted another `CBCentralManager` carrying the one
        // shared `RESTORE_IDENTIFIER_KEY`. Apple requires that key to be unique
        // per manager; several live managers sharing it is what the repeated
        // `XPC connection invalid` in the logs was reporting, and it makes
        // `willRestoreState` ambiguous about which instance owns the peripheral.
        //
        // Reusing the transport also lets its backoff mean something: the
        // attempt counter lives on the instance, so a fresh one restarted the
        // schedule at ~2s every single cycle and the delay never grew.
        //
        // `connect()` is safe to reissue — it early-returns unless the state is
        // `.disconnected` or `.failed`, and reuses the existing manager.
        if let transport {
            transport.connect()
            return
        }

        // Nothing to reuse (first attempt, or a teardown removed it).
        await setupTransport()
    }

    // MARK: - Connecting Supervision

    /// Start watching a `.connecting` that nothing else can end.
    ///
    /// `.connecting` is absorbing from every direction. `BLETransport.connect()`
    /// early-returns while it is set, so `attemptReconnect` — which reuses the
    /// transport rather than rebuilding it — cannot restart anything; this
    /// interface deliberately starts no reconnect loop on `.connecting`; and the
    /// node's interface watch only republishes state, so a stuck one produces
    /// silence rather than an error. The transport arms deadlines wherever it
    /// can, but three of its paths deliberately leave a connection request
    /// outstanding and untimed, and the supervision of those belongs here.
    ///
    /// The timestamp is taken once per stretch of `.connecting`, not per
    /// publish: a post-drop reissue republishes `.connecting` each time it
    /// retries, and letting that reset the clock would make this never fire.
    ///
    /// **A stale bond is outside this, deliberately, and could never have been
    /// inside it.** Build 19 sat on CONNECTING for eight minutes with this
    /// supervisor armed and it never fired, which looks like a hole and is not
    /// one. What this watches is the *transport*: `superviseConnecting` guards
    /// on `transport.state == .connecting` and clears itself otherwise. On the
    /// stale-bond path the transport is not stuck at all — it reports
    /// `.failed(.pairingRemoved)` about 800 ms in, correctly and once, and the
    /// `.failed` branch calls `clearConnectingSupervision()` before it does
    /// anything else. The watchdog was cancelled long before its 60 s, and had
    /// it survived it would have hit that guard and cancelled itself.
    ///
    /// The thing that was stuck on `.connecting` was this interface's own
    /// published `state`, which no supervisor reads. Widening this one to cover
    /// it would be the wrong repair twice over: it would wait a minute to say
    /// something the transport already knew in under a second, and its remedy —
    /// rebuild the transport and reconnect — is exactly the retry that a stale
    /// bond turns into a pairing-prompt storm. The fix belongs where the
    /// failure is classified, and it is there: see the `.pairingRemoved` branch
    /// of `handleTransportStateChange`.
    private func startConnectingSupervision() {
        if connectingSince == nil { connectingSince = Date() }
        guard connectingWatchdog == nil else { return }

        connectingWatchdog = Task { [weak self] in
            try? await Task.sleep(nanoseconds: UInt64(Self.connectingSupervisionLimit * 1_000_000_000))
            guard !Task.isCancelled else { return }
            await self?.superviseConnecting()
        }
    }

    private func clearConnectingSupervision() {
        connectingSince = nil
        lastConnectingStallReport = nil
        connectingWatchdog?.cancel()
        connectingWatchdog = nil
    }

    /// Decide whether a long `.connecting` is a stall or ordinary waiting, and
    /// rebuild the transport only for the first.
    ///
    /// **Never fires while a connect is legitimately pending.** A CoreBluetooth
    /// connect request has no timeout by design: iOS holds it until the
    /// peripheral is reachable and honours it while this app is suspended, which
    /// is the whole reason `BLETransport` reissues one instead of rescanning on
    /// a timer. A radio that is off, out of range or asleep is *expected* to sit
    /// there for hours, and tearing that down would restore exactly the scan
    /// churn that costs an app its background Bluetooth privileges.
    ///
    /// What is left is a `.connecting` with nothing outstanding at all — no
    /// link, no request — which no callback can ever resolve.
    ///
    /// The teardown order is not stylistic. Rebuilding transports is a
    /// documented regression in this file (see `attemptReconnect`): the old
    /// transport's `cancelPeripheralConnection` ran *after* the replacement had
    /// connected to the same radio and tore its link down, and every rebuild
    /// minted another `CBCentralManager` sharing one restore identifier. So the
    /// old transport is shut down — synchronously, manager and all — and niled
    /// *before* anything can build a replacement, and the replacement is left to
    /// `attemptReconnect`, which handles the nil-transport case by calling
    /// `setupTransport()`.
    private func superviseConnecting() async {
        connectingWatchdog = nil

        guard autoReconnect else {
            clearConnectingSupervision()
            return
        }

        guard let since = connectingSince, let transport, transport.state == .connecting else {
            clearConnectingSupervision()
            return
        }

        let stuckFor = Date().timeIntervalSince(since)
        guard stuckFor >= Self.connectingSupervisionLimit else {
            startConnectingSupervision()
            return
        }

        #if canImport(CoreBluetooth)
        if let ble = bleTransport, ble.hasOutstandingConnect {
            logger.error("[RNODE] still connecting after \(stuckFor, privacy: .public)s, but a connect request is outstanding — waiting")
            // And into the field log, rarely. This is the branch that actually
            // fires — all three untimed `.connecting` sites leave a peripheral
            // in hand — so os_log alone meant an overnight wait produced ~480
            // lines nobody without a Mac and a cable could read, and a file log
            // that said nothing at all about it. Whether the 60 s threshold
            // needs tightening is a question only this line can answer.
            let now = Date()
            if lastConnectingStallReport.map({ now.timeIntervalSince($0) >= Self.connectingStallReportInterval }) ?? true {
                lastConnectingStallReport = now
                emitDiagnostic("[RNODE] still connecting after \(Int(stuckFor))s — a Bluetooth connect request is outstanding, waiting for the radio")
            }
            startConnectingSupervision()
            return
        }
        #endif

        logger.error("[RNODE] stuck in .connecting for \(stuckFor, privacy: .public)s with nothing outstanding — discarding the transport")
        emitDiagnostic("[RNODE] connection stalled for \(Int(stuckFor))s with nothing outstanding — rebuilding the Bluetooth transport")

        transport.shutdown()
        self.transport = nil
        #if canImport(CoreBluetooth)
        bleTransport = nil
        #endif
        online = false
        interfaceReady = false
        clearConnectingSupervision()

        // `startReconnectLoop` is a no-op when a loop is already running, and
        // that loop's next `attemptReconnect` finds no transport and builds one.
        await startReconnectLoop()
    }

    /// Increment reconnection attempt counter.
    private func incrementReconnectAttempt() {
        // Nothing to count once reconnection has been called off, and this is
        // the line that used to undo the stale-bond branch: it writes `state`
        // directly rather than through `transitionState`, so a loop that
        // outlived the branch dragged the interface off the honest
        // `.disconnected` and back onto `.reconnecting` — which
        // `NodeService` renders as CONNECTING, the symptom the branch was
        // written to end.
        guard autoReconnect else { return }
        reconnectAttempt += 1
        state = .reconnecting(attempt: reconnectAttempt)
        notifyStateChange()
    }

    /// End the reconnection loop if the interface is up. The check and the
    /// clearing are one step, so a link that drops in between cannot be left
    /// with a finished loop that still looks like a running one.
    private func finishReconnecting() -> Bool {
        guard !Task.isCancelled, state == .connected else { return false }
        reconnectTask = nil
        reconnectAttempt = 0
        return true
    }

    // MARK: - State Transition

    /// Transition to a new state and notify delegate.
    private func transitionState(to newState: InterfaceState) async {
        guard state != newState else { return }
        state = newState
        notifyStateChange()
    }

    // MARK: - Delegate Notifications

    /// Notify delegate of state change.
    private func notifyStateChange() {
        let currentState = state
        let interfaceId = id
        guard let delegate = delegateRef?.delegate else { return }
        delegate.interface(id: interfaceId, didChangeState: currentState)
    }

    /// Notify delegate of received packet.
    private func notifyPacketReceived(_ data: Data) {
        let interfaceId = id
        guard let delegate = delegateRef?.delegate else { return }
        delegate.interface(id: interfaceId, didReceivePacket: data)
    }

    /// Notify delegate of error.
    private func notifyError(_ error: Error) {
        let interfaceId = id
        guard let delegate = delegateRef?.delegate else { return }
        delegate.interface(id: interfaceId, didFailWithError: error)
    }
}

// MARK: - WeakDelegate

/// Wrapper for weak delegate reference within actor.
///
/// Uses @unchecked Sendable because weak references are inherently thread-safe
/// (they become nil atomically when the referent is deallocated).
private final class WeakDelegate: @unchecked Sendable {
    weak var delegate: InterfaceDelegate?

    init(_ delegate: InterfaceDelegate) {
        self.delegate = delegate
    }
}

// MARK: - CustomStringConvertible

extension RNodeInterface: CustomStringConvertible {
    nonisolated public var description: String {
        "RNodeInterface<\(id)>"
    }
}

// MARK: - Columba Framebuffer Logo Data

/// Columba logo for RNode external framebuffer display.
///
/// Format: 64×64 monochrome bitmap, 512 bytes.
///         8 pixels per byte, MSB first, row-major order.
///
/// Generated by columba/scripts/convert_icon_to_framebuffer.py from
/// the constellation icon (ic_launcher_foreground.xml).
private let columbaFramebufferData: Data = Data([
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x0c, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x1e, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x1e, 0x00, 0x00, 0x00, 0x00, 0x00, 0x60, 0x00, 0x0f, 0x00, 0x00, 0x00, 0x00, 0x00, 0xf0, 0x00,
    0x01, 0xe0, 0x00, 0x00, 0x00, 0x00, 0xf0, 0x00, 0x00, 0x38, 0x00, 0x00, 0x00, 0x03, 0xf8, 0x00,
    0x00, 0x0f, 0x00, 0x00, 0x00, 0x07, 0x1c, 0x00, 0x00, 0x01, 0xe0, 0x00, 0x00, 0x1e, 0x0e, 0x00,
    0x00, 0x00, 0x3c, 0x00, 0x00, 0x38, 0x07, 0x00, 0x00, 0x00, 0x07, 0x98, 0x00, 0xf0, 0x03, 0xc0,
    0x00, 0x00, 0x00, 0xfc, 0x01, 0xc0, 0x00, 0xe0, 0x00, 0x00, 0x00, 0x3c, 0x37, 0x80, 0x00, 0xf0,
    0x00, 0x00, 0x00, 0x1f, 0xfe, 0x00, 0x00, 0xf0, 0x00, 0x00, 0x00, 0x00, 0xfc, 0x00, 0x00, 0x60,
    0x00, 0x00, 0x00, 0x00, 0x38, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x30, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x30, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x30, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x30, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x60, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x60, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x60, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x40, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xc0, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0xc0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xc0, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x01, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x80, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x01, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x80, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x06, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x06, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x06, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x06, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x0c, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x0c, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x0c, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x18, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x18, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x18, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x30, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x30, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x30, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x70, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0xf0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xf0, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x60, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
])
