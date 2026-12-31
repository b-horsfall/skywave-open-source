// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  BLETransport.swift
//  ReticulumSwift
//
//  CoreBluetooth transport implementing the Transport protocol.
//  Provides BLE connectivity to RNode devices via Nordic UART Service.
//

#if canImport(CoreBluetooth)
import Foundation
import CoreBluetooth
import OSLog

/// Bluetooth Low Energy transport for RNode devices.
///
/// Scans for RNode peripherals advertising Nordic UART Service (NUS),
/// connects, discovers TX/RX characteristics, and enables bidirectional
/// data transfer. Implements connection timeout, exponential backoff,
/// MTU chunking, and state preservation for background mode.
///
/// Usage:
/// ```swift
/// let ble = BLETransport(deviceName: "RNode_A9")
/// ble.onStateChange = { state in print("BLE state: \(state)") }
/// ble.onDataReceived = { data in print("Received: \(data)") }
/// ble.connect()
/// ```
public final class BLETransport: Transport {

    // MARK: - Properties

    /// CoreBluetooth central manager for scanning and connections.
    private var centralManager: CBCentralManager?

    /// Currently connected peripheral (RNode device).
    private var peripheral: CBPeripheral?

    /// TX characteristic (RNode -> iOS, notifications enabled).
    private var txCharacteristic: CBCharacteristic?

    /// RX characteristic (iOS -> RNode, write without response).
    private var rxCharacteristic: CBCharacteristic?

    /// Optional target device name for filtered connection.
    ///
    /// If nil, connects to first RNode discovered with NUS service.
    /// If set, only connects to peripherals matching this name.
    private let targetDeviceName: String?

    /// The CoreBluetooth identifier of the radio the user actually chose.
    ///
    /// The strong handle, and the one route to the radio that does not depend
    /// on what it puts in its advertisement: `retrievePeripherals` reconnects
    /// to it without a scan at all. Optional because every transport saved
    /// before this existed has only a name, and those must keep working — the
    /// scan below is the fallback, not a nicety.
    ///
    /// Per host, never a MAC address: the same radio has a different identifier
    /// on the user's iPhone and their iPad, so one carried between devices
    /// matches nothing and legitimately retrieves empty.
    private let peripheralIdentifier: UUID?

    /// Logger for BLE transport events.
    fileprivate let logger: Logger

    /// Queue for BLE operations (scanning, connection, discovery).
    private let bleQueue = DispatchQueue(label: "com.columba.bletransport", qos: .userInitiated)

    /// Current connection state.
    public private(set) var state: TransportState = .disconnected

    /// Callback invoked when connection state changes.
    public var onStateChange: ((TransportState) -> Void)?

    /// Callback invoked when data is received from the peripheral.
    public var onDataReceived: ((Data) -> Void)?

    /// Callback invoked when a write to the RX characteristic fails.
    ///
    /// `send(_:completion:)` reports success once the write is queued, which is
    /// all CoreBluetooth can tell it synchronously. A `.withResponse` write that
    /// the peripheral then rejects fails here and nowhere else, so without this
    /// callback a frame can be lost with no error visible to any caller.
    public var onWriteError: ((Error) -> Void)?

    /// Callback invoked when a peripheral is discovered during scanning.
    ///
    /// Useful for UI to display available RNode devices.
    /// Parameters: (peripheral, RSSI)
    public var onPeripheralDiscovered: ((CBPeripheral, NSNumber) -> Void)?

    /// Diagnostics for the app's on-device log.
    ///
    /// Everything else this file reports goes to os_log, which needs a Mac and
    /// a cable — the one thing field testing never has. Three hours of logs
    /// from a failing overnight run could not say whether the radio had been
    /// seen at all, because none of the lines that would have said so were in
    /// the file. The mesh driver and the UV-Pro transport both already reach
    /// `DiagnosticLog`; this is the RNode's route to the same place.
    ///
    /// Invoked on the Bluetooth queue, like every other callback here.
    /// Deliberately not one line per sighting — see `summariseScanWindow`.
    public var onDiagnostic: ((String) -> Void)?

    /// The identifier of the radio a link was just established to.
    ///
    /// How a pairing that predates identifiers acquires one: from the connect
    /// the app already completes, with no UI and nothing for the user to do.
    /// Without it, a radio attached under an earlier build stays name-only for
    /// good — nothing in the tree carried `peripheral.identifier` back to the
    /// host, and re-saving from the RNode sheet cannot supply one either, since
    /// all that screen has for an already-attached radio is the transport id
    /// ("rnode-RNode F7F6"), which is not a UUID. Those radios would get none of
    /// the scan-free reconnect above, leaving their backgrounded reconnect to
    /// rest entirely on a service filter the radio may not advertise.
    ///
    /// Also fires when the identifier *changed* — a reflashed RNode found again
    /// by name is a new peripheral — so the host records the one that answers
    /// rather than the one it remembered.
    ///
    /// Invoked on the Bluetooth queue, like every other callback here.
    public var onPeripheralIdentified: ((UUID) -> Void)?

    /// Peripherals seen since the current scan window opened, and when that
    /// window opened. An unfiltered scan sees every device in the room, and
    /// `DiagnosticLog` fsyncs each line into a 512 KB file, so sightings are
    /// counted and reported once when the scan ends — see `summariseScanWindow`.
    private var scanSightings: Set<UUID> = []
    private var scanWindowOpenedAt: Date?

    /// Connection timeout work item (cancelled on success or disconnect).
    private var connectionTimeoutWork: DispatchWorkItem?

    /// Exponential backoff calculator for reconnection delays.
    private let backoff = ExponentialBackoff(baseDelay: 2.0, maxDelay: 30.0)

    /// Consecutive failed attempts before the transport stops retrying on its
    /// own. See `scheduleReconnect`.
    private static let maximumReconnectAttempts = 5

    /// Current reconnection attempt number (reset to 0 on successful connect).
    private var reconnectAttempt: Int = 0

    /// True while a scan-free reconnect to `peripheralIdentifier` is awaiting
    /// its callback, and how many of those have failed *since the scan last had
    /// a turn*.
    ///
    /// The direct route is preferred but must not become a dead end. A
    /// CoreBluetooth identifier is stable for a given radio on a given host —
    /// until the radio's own identity changes, which reflashing RNode firmware
    /// can do. `retrievePeripherals` then keeps handing back a peripheral that
    /// no longer answers, and without this counter the transport would retry it
    /// forever and never once scan for the radio sitting in front of it under
    /// the same advertised name.
    ///
    /// **It yields the turn; it never gives the route up.** Counting only up
    /// made this a latch, and the thing it latched on was ordinary: a radio
    /// that is asleep or out of range produces a plain connect timeout, so two
    /// of those — about thirty seconds — permanently demoted the transport to
    /// scan-only for the life of the process, because the one reset was a
    /// successful link and `RNodeInterface.attemptReconnect` reuses this
    /// instance rather than rebuilding it. That threw away the strong handle in
    /// exactly the case it exists for: backgrounded, where the scan can only
    /// name a service the radio may not advertise. So a failure that was *not*
    /// the direct route's clears the count instead of raising it, and the two
    /// routes alternate — direct, direct, scan, direct — for as long as neither
    /// works. `UVProBLETransport.beginConnecting`, which this mirrors, retries
    /// its identifier on every attempt and has no counter at all.
    private var directConnectInFlight: Bool = false
    private var directConnectFailures: Int = 0

    /// How many consecutive direct reconnects may fail before the scan gets a
    /// turn. Two, because one failure is ordinarily just a sleeping radio.
    private static let maximumDirectConnectFailures = 2

    /// True when connect() was called before Bluetooth was ready.
    /// Deferred until centralManagerDidUpdateState(.poweredOn).
    private var pendingConnect: Bool = false

    /// True while a teardown this class asked for is in flight.
    ///
    /// `didDisconnectPeripheral` cannot otherwise tell "the radio went out of
    /// range" from "we called `cancelPeripheralConnection` ourselves" — iOS
    /// reports a nil error for both when the cancel came from us. Without the
    /// distinction, reconnecting on disconnect would fight every deliberate
    /// `disconnect()`.
    private var intentionalDisconnect: Bool = false

    /// Delegate wrapper for CoreBluetooth callbacks.
    private lazy var delegateWrapper = BLEDelegateWrapper(transport: self)

    // MARK: - Initialization

    /// Initialize a new BLE transport.
    ///
    /// - Parameters:
    ///   - deviceName: Optional target device name for filtered connection.
    ///   - peripheralIdentifier: Optional CoreBluetooth identifier of the chosen
    ///     radio, which lets `connect()` skip the scan entirely.
    ///   - subsystem: Logger subsystem (default: "com.columba.core").
    public init(
        deviceName: String? = nil,
        peripheralIdentifier: UUID? = nil,
        subsystem: String = "com.columba.core"
    ) {
        self.targetDeviceName = deviceName
        self.peripheralIdentifier = peripheralIdentifier
        self.logger = Logger(subsystem: subsystem, category: "BLETransport")

        if let name = deviceName {
            logger.info("BLETransport initialized for device: \(name, privacy: .public)")
        } else {
            logger.info("BLETransport initialized (no device filter)")
        }

        // Initialize CBCentralManager with state preservation
        let restoreIdentifier = Self.restoreIdentifier(for: deviceName)
        bleQueue.async { [weak self] in
            guard let self = self else { return }
            self.centralManager = CBCentralManager(
                delegate: self.delegateWrapper,
                queue: self.bleQueue,
                options: [CBCentralManagerOptionRestoreIdentifierKey: restoreIdentifier]
            )
        }
    }

    /// A restoration identifier unique to the radio this transport targets.
    ///
    /// **Apple requires this to be unique per manager**, and every BLETransport
    /// used to pass the same constant. One radio hid that; two do not. With an
    /// F7F6 interface and a 939A interface configured together, both managers
    /// claimed one identifier and CoreBluetooth came apart — a field log shows
    /// `CBManagerState(rawValue: 2)`, `.unsupported`, reported on an iPhone 17
    /// Pro, alongside `XPC connection invalid` and `API MISUSE`. A transport
    /// whose manager reports `.unsupported` can never scan, so the radio is
    /// unreachable for the life of the process, and restoration cannot say which
    /// manager owns a restored peripheral either.
    ///
    /// Keyed on the target device name because that is both unique between
    /// radios and stable across launches — restoration matches identifiers
    /// between runs, so a value that changed per launch would silently disable
    /// the background wake this option exists to provide.
    static func restoreIdentifier(for deviceName: String?) -> String {
        let name = (deviceName ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
        // Scan-only transports (the device picker) never restore anything, but
        // they still need an identifier that collides with no radio's.
        guard !name.isEmpty else { return BLEConstants.RESTORE_IDENTIFIER_KEY + ".scanner" }
        return BLEConstants.RESTORE_IDENTIFIER_KEY + "." + name
    }

    // MARK: - Transport Protocol

    /// Establish BLE connection to an RNode device.
    ///
    /// Two routes, in order. If the chosen radio's peripheral identifier is
    /// known, it is reconnected to directly and nothing is scanned. Otherwise a
    /// scan runs and matches on the advertised name — filtered by the Nordic
    /// UART service UUID while the app is backgrounded, where an unfiltered scan
    /// is not permitted to discover anything.
    ///
    /// Times out after 15 seconds if no peripheral is found, and again after 15
    /// if one is found and the link does not come up.
    public func connect() {
        bleQueue.async { [weak self] in
            guard let self = self else { return }

            // Prevent re-connection while already connecting or connected
            switch self.state {
            case .disconnected, .failed:
                break // OK to connect
            case .connecting, .connected:
                self.logger.warning("Connect called but already connecting/connected")
                return
            }

            // Check if Bluetooth is ready
            guard let manager = self.centralManager, manager.state == .poweredOn else {
                // Bluetooth not ready yet — defer scan until poweredOn callback
                self.logger.info("Bluetooth not ready yet, deferring scan until powered on")
                self.diagnostic("waiting for Bluetooth to become ready")
                self.pendingConnect = true
                self.updateState(.connecting)

                // Bound the wait. `.connecting` is absorbing — `connect()`
                // early-returns on it, the interface above starts no reconnect
                // loop for it, and the node's interface watch only republishes
                // it — so a `.poweredOn` callback that never arrives used to
                // mean this transport stayed "connecting" for the life of the
                // process. A field log has it doing exactly that for five and a
                // half minutes in the foreground, with no state change at all.
                //
                // A distinct error, and a longer budget, because this is not
                // "no RNode found": the radio was never looked for.
                //
                // Targeted transports only, like every other deadline here. A
                // scan-only transport is a picker with a person watching it and
                // has never had a timeout; giving it one would end its scan
                // sixty seconds in, on a screen where that is plainly wrong.
                if self.targetDeviceName != nil {
                    self.startConnectionTimeout(seconds: BLEConstants.BLUETOOTH_READY_TIMEOUT,
                                                failWith: .bluetoothReadyTimedOut)
                }
                return
            }

            // This attempt is the deferred one. Bluetooth can be on before the
            // callback saying so has run, and that callback would otherwise
            // start a second attempt on top of this one.
            self.pendingConnect = false
            self.updateState(.connecting)

            let isScanOnly = (self.targetDeviceName == nil)

            if isScanOnly {
                // Scan-only mode (device picker): scan ALL devices so RNodes that
                // don't advertise NUS service UUID still appear. User selects by name.
                //
                // Left unfiltered unconditionally, unlike the targeted scan
                // below: the picker is a foreground screen with a person
                // watching it, where the unfiltered scan is both legal and the
                // point — a radio that does not advertise NUS still has to be
                // listable so it can be chosen.
                self.logger.error("[BLETRANS] Scanning all peripherals (discovery mode)")
                manager.scanForPeripherals(
                    withServices: nil,
                    options: [CBCentralManagerScanOptionAllowDuplicatesKey: true]
                )
            } else {
                // Preferred path, and the reason this transport is no longer
                // scan-or-nothing: reconnect straight to the radio the user
                // chose. It works regardless of what that radio advertises, and
                // it is what makes the UV-Pro more reliable than the RNode in
                // the owner's own report — see `UVProBLETransport.beginConnecting`,
                // which this mirrors including the empty-result fallback.
                if self.connectToKnownPeripheral(manager) { return }

                self.beginTargetedScan(manager)
                self.startConnectionTimeout()
            }
        }
    }

    /// Reconnect to the remembered peripheral without scanning, if the system
    /// still knows it.
    ///
    /// - Returns: true when a connection request was issued, so the caller must
    ///   not also scan.
    ///
    /// Returning false is ordinary, not an error. `retrievePeripherals` is
    /// documented as *attempting* to retrieve, and legitimately returns empty
    /// for a radio this device has never seen — including one whose identifier
    /// arrived from another phone, since CoreBluetooth identifiers are per host
    /// and never match across devices. The scan fallback is mandatory for the
    /// same reason every transport saved before this field existed has no
    /// identifier at all.
    private func connectToKnownPeripheral(_ manager: CBCentralManager) -> Bool {
        guard let identifier = peripheralIdentifier else { return false }

        guard directConnectFailures < Self.maximumDirectConnectFailures else {
            logger.error("[BLETRANS] Direct reconnect has failed \(self.directConnectFailures, privacy: .public)× — giving the scan a turn")
            diagnostic("remembered peripheral has not answered \(directConnectFailures)× — giving the scan this turn")
            return false
        }

        guard let known = manager.retrievePeripherals(withIdentifiers: [identifier]).first else {
            logger.info("Peripheral \(identifier, privacy: .public) is unknown to this device; scanning for it")
            diagnostic("no remembered peripheral for \(identifier.uuidString) — scanning instead")
            return false
        }

        logger.error("[BLETRANS] Reconnecting directly to known peripheral \(identifier, privacy: .public)")
        diagnostic("reconnecting directly to \(known.name ?? targetDeviceName ?? "RNode") — no scan needed")

        manager.stopScan()
        peripheral = known
        known.delegate = delegateWrapper
        directConnectInFlight = true
        // The connect budget, not the scan budget: there is no scan on this
        // path, so a timeout here can only mean the link never came up.
        //
        // Its own error, though, and not `peripheralConnectTimedOut`. That case
        // means "the radio was seen on air and the link then failed", which a
        // `didDiscover` callback proves and `retrievePeripherals` does not:
        // iOS hands back a peripheral it merely *remembers*, whether or not the
        // radio is powered on. Since this is now the first route tried for
        // every radio that has an identifier, reporting it as "Found the RNode"
        // would make a switched-off radio — the ordinary case — read as a
        // pairing fault, both in the field log and in the message the user sees.
        startConnectionTimeout(failWith: .rememberedPeripheralUnreachable)
        manager.connect(known, options: nil)
        return true
    }

    /// Start the scan that looks for `targetDeviceName`.
    ///
    /// The service filter is chosen by application state, and that is the whole
    /// of the difference between a background run that works and one that
    /// cannot: see `BLEApplicationState`. Foreground behaviour is deliberately
    /// left exactly as it was — unfiltered, name-matched — because it is legal
    /// there and is known to work today, and because the claim that RNodes omit
    /// NUS from their advertisement is still unmeasured on this hardware. In the
    /// background an unfiltered scan provably returns nothing at all, so a
    /// filtered one is either an improvement or equally useless.
    private func beginTargetedScan(_ manager: CBCentralManager) {
        let services = targetedScanServices
        logger.error("[BLETRANS] Scanning for peripheral named '\(self.targetDeviceName ?? "", privacy: .public)' (filter: \(services == nil ? "none" : "NUS", privacy: .public))")
        diagnostic("scanning for \"\(targetDeviceName ?? "")\" — "
                   + (services == nil ? "no service filter (foreground)" : "NUS service filter (background)"))

        openScanWindow()
        manager.scanForPeripherals(
            withServices: services,
            options: [CBCentralManagerScanOptionAllowDuplicatesKey: false]
        )
    }

    /// The service filter for a targeted scan: none in the foreground, NUS when
    /// backgrounded. See `beginTargetedScan`.
    private var targetedScanServices: [CBUUID]? {
        BLEApplicationState.isBackgrounded ? [CBUUID(string: BLEConstants.NUS_SERVICE_UUID)] : nil
    }

    /// Send data to the connected RNode peripheral.
    ///
    /// Data is chunked to respect the peripheral's MTU. The write type is
    /// determined by the RX characteristic's supported properties:
    /// - `.writeWithoutResponse` preferred for lowest latency
    /// - `.write` (with response) used as fallback
    ///
    /// - Parameters:
    ///   - data: Data to send.
    ///   - completion: Optional callback with nil on success, Error on failure.
    public func send(_ data: Data, completion: ((Error?) -> Void)? = nil) {
        bleQueue.async { [weak self] in
            guard let self = self else {
                completion?(BLEError.notConnected)
                return
            }

            // Check if connected
            guard self.state == .connected else {
                self.logger.error("Send failed: not connected")
                completion?(BLEError.notConnected)
                return
            }

            // Check if peripheral and RX characteristic exist
            guard let peripheral = self.peripheral,
                  let rxChar = self.rxCharacteristic else {
                self.logger.error("Send failed: peripheral or RX characteristic missing")
                completion?(BLEError.notConnected)
                return
            }

            // Determine write type based on characteristic properties
            let writeType: CBCharacteristicWriteType
            if rxChar.properties.contains(.writeWithoutResponse) {
                // Check if buffer is available for write-without-response
                guard peripheral.canSendWriteWithoutResponse else {
                    self.logger.warning("Write buffer full, falling back to writeWithResponse")
                    // Fall back to write-with-response instead of failing
                    if rxChar.properties.contains(.write) {
                        self.doWrite(data, to: peripheral, char: rxChar, type: .withResponse, completion: completion)
                    } else {
                        completion?(BLEError.bufferFull)
                    }
                    return
                }
                writeType = .withoutResponse
            } else if rxChar.properties.contains(.write) {
                writeType = .withResponse
            } else {
                self.logger.error("[BLETRANS] RX characteristic supports neither write nor writeWithoutResponse! props=\(rxChar.properties.rawValue, privacy: .public)")
                completion?(BLEError.notConnected)
                return
            }

            self.doWrite(data, to: peripheral, char: rxChar, type: writeType, completion: completion)
        }
    }

    /// Perform the actual BLE write with chunking.
    private func doWrite(_ data: Data, to peripheral: CBPeripheral, char rxChar: CBCharacteristic, type writeType: CBCharacteristicWriteType, completion: ((Error?) -> Void)?) {
        // Chunk to the ATT MTU, never to the selected write type's advertised
        // maximum.
        //
        // `maximumWriteValueLength(for: .withResponse)` reports 512 — the largest
        // attribute value CoreBluetooth will *accept*, not what fits in one ATT
        // packet. Handing it more than ATT_MTU-3 for a `.withResponse` write makes
        // CoreBluetooth silently escalate to an ATT long write (Prepare Write +
        // Execute Write). A GATT server that does not implement that procedure
        // rejects the sequence, and the rejection is reported only through
        // `didWriteValueFor` — so without that delegate method the frame is
        // destroyed inside CoreBluetooth and no layer above ever learns of it.
        //
        // `.withoutResponse` reports ATT_MTU-3, which is the true single-packet
        // capacity for *both* write types, so it is the honest source for the
        // chunk size even when writing with response.
        let mtu = peripheral.maximumWriteValueLength(for: .withoutResponse)
        let safeMtu = max(mtu, BLEConstants.DEFAULT_MTU)

        self.logger.error("[BLETRANS] TX \(data.count, privacy: .public) bytes (MTU: \(safeMtu, privacy: .public), type: \(writeType == .withResponse ? "withResp" : "noResp", privacy: .public)): \(data.prefix(20).map { String(format: "%02x", $0) }.joined(separator: " "), privacy: .public)")

        // Send data (chunk if necessary)
        if data.count <= safeMtu {
            peripheral.writeValue(data, for: rxChar, type: writeType)
            completion?(nil)
        } else {
            let chunks = data.chunked(into: safeMtu)
            for chunk in chunks {
                peripheral.writeValue(chunk, for: rxChar, type: writeType)
            }
            completion?(nil)
        }
    }

    /// Resume scanning after a connection attempt (successful or failed).
    ///
    /// Cancels any pending reconnect, disconnects any peripheral, clears
    /// connection state, and restarts the BLE scan. Used by wizard/picker UI
    /// to go back to discovery mode without creating a new CBCentralManager.
    public func resumeScan() {
        bleQueue.async { [weak self] in
            guard let self = self else { return }

            // Cancel connection timeout
            self.connectionTimeoutWork?.cancel()
            self.connectionTimeoutWork = nil

            // Disconnect peripheral if any. Flagged so the disconnect handler
            // does not reconnect us straight back out of discovery mode.
            if let peripheral = self.peripheral {
                self.intentionalDisconnect = true
                self.centralManager?.cancelPeripheralConnection(peripheral)
            }
            self.peripheral = nil
            self.txCharacteristic = nil
            self.rxCharacteristic = nil
            self.reconnectAttempt = 0

            // Restart scanning
            guard let manager = self.centralManager, manager.state == .poweredOn else {
                self.updateState(.disconnected)
                return
            }

            manager.stopScan()

            let isScanOnly = (self.targetDeviceName == nil)
            if isScanOnly {
                manager.scanForPeripherals(
                    withServices: nil,
                    options: [CBCentralManagerScanOptionAllowDuplicatesKey: true]
                )
            } else {
                // Was the one place in this file that scanned filtered, and it
                // had no callers anywhere in the tree — so the only correct
                // scan was also the only dead one. It now goes through the same
                // helper as the live paths rather than being a third spelling
                // of the same call that can drift from them.
                self.beginTargetedScan(manager)
            }
            self.updateState(.connecting)
        }
    }

    /// Connect to a specific already-discovered peripheral.
    ///
    /// Used to trigger BLE pairing by connecting to a peripheral that was
    /// discovered during a scan-only session (targetDeviceName == nil).
    /// Stops scanning before connecting.
    ///
    /// - Parameter peripheral: The peripheral to connect to (must have been
    ///   discovered by THIS transport's CBCentralManager).
    public func connectToPeripheral(_ peripheral: CBPeripheral) {
        bleQueue.async { [weak self] in
            guard let self = self else {
                Logger(subsystem: "com.columba.core", category: "BLETransport")
                    .error("[PROBE] connectToPeripheral: self is nil")
                return
            }
            let name = peripheral.name ?? "Unknown"
            self.logger.error("[PROBE] connectToPeripheral called for \(name, privacy: .public), peripheral.state=\(String(describing: peripheral.state.rawValue), privacy: .public)")
            guard let manager = self.centralManager, manager.state == .poweredOn else {
                self.logger.error("[PROBE] manager not powered on, state=\(String(describing: self.centralManager?.state.rawValue ?? -1), privacy: .public)")
                self.updateState(.failed(BLEError.bluetoothNotReady))
                return
            }

            // Stop scanning
            manager.stopScan()

            // Store peripheral and connect
            self.peripheral = peripheral
            self.updateState(.connecting)
            self.startConnectionTimeout()
            self.logger.error("[PROBE] calling manager.connect for \(name, privacy: .public)")
            manager.connect(peripheral, options: nil)
        }
    }

    /// Disconnect and clean up the BLE connection.
    /// Release CoreBluetooth resources for good.
    ///
    /// `disconnect()` leaves the transport reusable — the central manager stays
    /// alive so `connect()` can be reissued. `shutdown()` is the other case:
    /// this transport is being discarded, and its manager must stop existing
    /// *now* rather than whenever ARC frees it.
    ///
    /// That distinction matters because a deallocating `CBCentralManager` drops
    /// the connections it holds. A discarded transport whose manager outlived it
    /// would therefore reach out and tear down a link some *other* transport had
    /// since established to the same peripheral — which is exactly the
    /// mid-discovery disconnect this fixes, together with `RNodeInterface` no
    /// longer replacing transports in the first place.
    public func shutdown() {
        bleQueue.sync {
            connectionTimeoutWork?.cancel()
            connectionTimeoutWork = nil

            centralManager?.stopScan()
            closeScanWindow()
            if let peripheral {
                intentionalDisconnect = true
                peripheral.delegate = nil
                centralManager?.cancelPeripheralConnection(peripheral)
            }

            peripheral = nil
            txCharacteristic = nil
            rxCharacteristic = nil
            pendingConnect = false

            // Last, and the point of the method: drop the manager while its
            // delegate is still wired, so CoreBluetooth tears the connection
            // down here instead of at an unpredictable later moment.
            centralManager?.delegate = nil
            centralManager = nil
        }
    }

    deinit {
        // A backstop, not the intended path — callers should use `shutdown()`.
        // Without it a transport released while still holding a live manager
        // takes somebody else's connection down with it.
        centralManager?.stopScan()
        centralManager?.delegate = nil
    }

    /// Whether CoreBluetooth is holding a connection request, or a live link,
    /// for this transport.
    ///
    /// Read from outside the Bluetooth queue — by `RNodeInterface`'s supervisor
    /// — which is why it goes *through* the queue rather than reading
    /// `peripheral` directly. The queue is the only thing serialising that
    /// property, and `shutdown()` already takes it synchronously from an actor,
    /// so the pattern is established and cannot deadlock: nothing on the
    /// Bluetooth queue ever blocks on the interface.
    ///
    /// The distinction it exists to draw: a transport sitting in `.connecting`
    /// with a request outstanding is *waiting*, correctly, for a radio that is
    /// out of range or asleep — iOS holds such a request indefinitely and that
    /// is deliberate (see `handleDisconnectedPeripheral`). One sitting in
    /// `.connecting` with nothing outstanding is stuck, and is what the
    /// supervisor is for.
    ///
    /// An attempt waiting for Bluetooth to be switched on counts as waiting
    /// too. A replacement transport could do nothing sooner, and the
    /// supervisor's limit is as long as `BLUETOOTH_READY_TIMEOUT`: after a
    /// suspension both run out together, just as Bluetooth comes back, and
    /// discarding the transport then discards the attempt that was starting.
    /// `.poweredOn` is included because the callback that starts the attempt may
    /// still be queued. In the other states nothing promises a callback, so
    /// those stay the supervisor's.
    public var hasOutstandingConnect: Bool {
        bleQueue.sync {
            peripheral != nil
                || Self.isWaitingForBluetooth(pendingConnect: pendingConnect, bluetooth: centralManager?.state)
        }
    }

    /// The rule for the wait described above, apart from CoreBluetooth objects
    /// so that a test can reach it.
    static func isWaitingForBluetooth(pendingConnect: Bool, bluetooth: CBManagerState?) -> Bool {
        pendingConnect && (bluetooth == .poweredOff || bluetooth == .poweredOn)
    }

    public func disconnect() {
        bleQueue.async { [weak self] in
            guard let self = self else { return }

            self.logger.info("Disconnecting BLE connection")

            // Cancel timeout
            self.connectionTimeoutWork?.cancel()
            self.connectionTimeoutWork = nil

            // Stop scanning if active
            self.centralManager?.stopScan()
            self.closeScanWindow()

            // Disconnect peripheral if connected. Flagged so the disconnect
            // handler treats this as requested and does not reconnect.
            if let peripheral = self.peripheral {
                self.intentionalDisconnect = true
                self.centralManager?.cancelPeripheralConnection(peripheral)
            }

            // Clear references
            self.peripheral = nil
            self.txCharacteristic = nil
            self.rxCharacteristic = nil

            // Reset reconnect attempt counter
            self.reconnectAttempt = 0
            self.pendingConnect = false

            self.updateState(.disconnected)
        }
    }

    // MARK: - Internal Handler Methods

    /// Handle CBCentralManager state changes.
    ///
    /// Called by BLEDelegateWrapper when Bluetooth state changes.
    func handleCentralStateChange(_ cbState: CBManagerState) {
        logger.debug("CBCentralManager state: \(String(describing: cbState), privacy: .public)")

        switch cbState {
        case .poweredOn:
            logger.info("Bluetooth powered on")
            // If connect() was called before Bluetooth was ready, start scanning now
            if pendingConnect {
                pendingConnect = false
                logger.info("Starting deferred BLE scan")
                let isScanOnly = (targetDeviceName == nil)
                if isScanOnly {
                    centralManager?.scanForPeripherals(
                        withServices: nil,
                        options: [CBCentralManagerScanOptionAllowDuplicatesKey: true]
                    )
                } else if let manager = centralManager {
                    // The wait for Bluetooth may have run out and published
                    // `.failed` just before this. The attempt starting here is
                    // live again, and only `.connecting` gives it a deadline
                    // and stops a retry from starting another beside it.
                    if state != .connecting { updateState(.connecting) }
                    // Same two routes as `connect()`, in the same order and for
                    // the same reasons: the remembered peripheral first because
                    // it needs no advertisement, then the scan whose service
                    // filter follows application state. This branch is the one
                    // a background relaunch actually takes — the manager reaches
                    // `.poweredOn` after `connect()` has already been called —
                    // so leaving it unfiltered left the background case broken
                    // however the foreground one was fixed.
                    if !connectToKnownPeripheral(manager) {
                        beginTargetedScan(manager)
                        startConnectionTimeout()
                    }
                }
            }

        case .poweredOff:
            logger.warning("Bluetooth powered off")
            diagnostic("Bluetooth is switched off")
            if state == .connecting || state == .connected {
                updateState(.failed(BLEError.bluetoothNotReady))
            }

        case .unauthorized:
            logger.error("Bluetooth unauthorized")
            diagnostic("Bluetooth permission denied for this app")
            updateState(.failed(BLEError.bluetoothUnauthorized))

        case .unsupported:
            logger.error("Bluetooth unsupported")
            updateState(.failed(BLEError.bluetoothUnsupported))

        case .resetting, .unknown:
            // Not silent no-ops any more. Both are states the stack can sit in
            // while something above is waiting on `.connecting`, and
            // `.connecting` is absorbing: nothing published here meant nothing
            // could ever leave it.
            logger.warning("Bluetooth \(cbState == .resetting ? "resetting" : "state unknown", privacy: .public)")
            diagnostic("Bluetooth \(cbState == .resetting ? "is resetting" : "state is unknown")")

            if case .connected = state {
                // A link cannot outlive the stack that carries it.
                updateState(.failed(BLEError.bluetoothNotReady))
            } else if targetDeviceName != nil, pendingConnect || state == .connecting {
                // Still wanted, so re-arm the ready deadline rather than failing
                // now: `.resetting` usually returns to `.poweredOn` within
                // seconds, and `pendingConnect` is what picks the attempt back
                // up when it does. Failing immediately would throw away an
                // attempt that is about to succeed.
                //
                // Targeted transports only, for the same reason as `connect()`:
                // a picker's scan has never had a deadline and must not gain one.
                pendingConnect = true
                startConnectionTimeout(seconds: BLEConstants.BLUETOOTH_READY_TIMEOUT,
                                       failWith: .bluetoothReadyTimedOut)
            }

        @unknown default:
            logger.warning("Unknown Bluetooth state")
        }
    }

    /// Handle discovered peripheral during scan.
    ///
    /// Called by BLEDelegateWrapper when a peripheral is discovered.
    func handleDiscoveredPeripheral(_ peripheral: CBPeripheral, advertisementData: [String: Any], rssi: NSNumber) {
        // The advertised local name as well as the cached GAP name, the way
        // `CoreBluetoothBLEDriver` already does it. `peripheral.name` can be nil
        // on a first sighting and can be stale afterwards — iOS caches it from a
        // previous connection, so a radio renamed on its own keypad answers to
        // the old name and not the new one. The local name in the advertisement
        // is what is actually on air right now.
        let advertisedName = advertisementData[CBAdvertisementDataLocalNameKey] as? String
        let name = peripheral.name ?? advertisedName ?? "Unknown"
        logger.error("[BLETRANS] Discovered: '\(name, privacy: .public)' RSSI=\(rssi, privacy: .public)")

        // Notify UI callback (if set)
        DispatchQueue.main.async { [weak self] in
            self?.onPeripheralDiscovered?(peripheral, rssi)
        }

        // If no target device name, we're in scan-only mode — don't auto-connect
        guard let targetName = targetDeviceName else {
            return
        }

        // Identity first, name second. A remembered identifier is the strong
        // handle and cannot be duplicated or renamed; the two name forms are
        // what is left when there is no identifier, which is every transport
        // saved before one was recorded.
        let isTarget = (peripheralIdentifier != nil && peripheral.identifier == peripheralIdentifier)
            || peripheral.name == targetName
            || advertisedName == targetName

        guard isTarget else {
            // Counted, not logged. An unfiltered scan sees every device in the
            // room and the diagnostic log has a 512 KB ceiling it fsyncs into.
            noteScanSighting(peripheral)
            return
        }

        // Stop scanning and connect
        logger.error("[BLETRANS] Match! Connecting to '\(name, privacy: .public)'")
        diagnostic("matched \"\(name)\" at \(rssi) dBm — connecting")
        centralManager?.stopScan()
        closeScanWindow()
        self.peripheral = peripheral

        // Re-arm for the phase that is now beginning, exactly as
        // `handleConnectedPeripheral` does for discovery.
        //
        // The 15 s budget covered scan *and* connect and was never re-armed
        // when discovery succeeded, so `no RNode found within 15.0s` could not
        // distinguish "never saw the radio" from "saw it and the connect
        // stalled" — and a scan that used most of the budget left the connect
        // almost none. A fresh deadline with its own error makes the log say
        // which happened.
        //
        // Worst case is now one scan budget plus one connect budget (15 + 15),
        // then the discovery budget on top. `RNodeInterface`'s reconnect loop
        // waits 20 s for configure to start and then loops back into
        // `attemptReconnect`, which reuses this transport — and `connect()`
        // early-returns while the state is `.connecting` — so the longer cycle
        // cannot start a competing attempt against the same radio.
        startConnectionTimeout(failWith: .peripheralConnectTimedOut)
        centralManager?.connect(peripheral, options: nil)
    }

    // MARK: - Diagnostics

    /// Send one line to the app's on-device log, if anybody is listening.
    private func diagnostic(_ message: String) {
        onDiagnostic?("[RNODE-BLE] " + message)
    }

    private func openScanWindow() {
        scanSightings.removeAll()
        scanWindowOpenedAt = Date()
    }

    private func closeScanWindow() {
        scanSightings.removeAll()
        scanWindowOpenedAt = nil
    }

    /// Say what the scan that is ending had been seeing, before the count goes.
    ///
    /// The one line in this file that separates "the scan ran and this radio
    /// was not among the fourteen devices it saw" from "the scan discovered
    /// nothing whatsoever" — and the second is the reported symptom, so a
    /// summary that only a *sighting* could trigger stayed silent in exactly
    /// the case it was written for. `0 devices seen` is the highest-value
    /// output here: it is the measurement that says whether a background scan
    /// is running at all, which three hours of field log could not answer.
    ///
    /// Emitted at teardown rather than on a timer because a targeted scan is
    /// bounded by `CONNECTION_TIMEOUT`, so no window lives long enough for a
    /// periodic summary to be reachable. One line per attempt, not per sighting
    /// — the log is a 512 KB file that fsyncs every line, an unfiltered scan
    /// sees every phone, watch and pair of earbuds in range, and a previous bug
    /// already proved how fast that fills.
    private func summariseScanWindow() {
        guard let opened = scanWindowOpenedAt else { return }
        let elapsed = Date().timeIntervalSince(opened)
        diagnostic("scanned \(Int(elapsed))s, \(scanSightings.count) device\(scanSightings.count == 1 ? "" : "s") seen, no match for \"\(targetDeviceName ?? "")\"")
    }

    /// Record a device that is not the one being looked for.
    ///
    /// Counted, never logged one line at a time — see `summariseScanWindow`,
    /// which reports the total when the scan ends.
    private func noteScanSighting(_ peripheral: CBPeripheral) {
        scanSightings.insert(peripheral.identifier)
    }

    /// Handle successful peripheral connection.
    ///
    /// Called by BLEDelegateWrapper when peripheral connects.
    func handleConnectedPeripheral(_ peripheral: CBPeripheral) {
        let name = peripheral.name ?? "Unknown"
        logger.error("[PROBE] Connected to peripheral: \(name, privacy: .public)")
        directConnectInFlight = false
        directConnectFailures = 0
        closeScanWindow()
        diagnostic("link up to \"\(name)\" — discovering Nordic UART service")

        // The one moment this identifier is known for certain. See
        // `onPeripheralIdentified` for why a pairing saved without one depends
        // on it.
        onPeripheralIdentified?(peripheral.identifier)

        // Re-arm the deadline for the phase that is now beginning, instead of
        // letting the connect budget run on through it.
        //
        // The link is up; what remains is discovery — and on a device that
        // needs pairing, iOS raises its prompt *here*, when an encrypted
        // characteristic is first touched. Leaving the 15s connect timeout
        // armed meant a user who did not answer that prompt in time had
        // `cancelPeripheralConnection` called on them mid-pairing, which is
        // both halves of "the dialog keeps coming back and won't let me pair".
        startConnectionTimeout(seconds: BLEConstants.DISCOVERY_TIMEOUT,
                               failWith: .characteristicDiscoveryFailed)

        // Discover Nordic UART Service
        let serviceUUID = CBUUID(string: BLEConstants.NUS_SERVICE_UUID)
        peripheral.discoverServices([serviceUUID])
    }

    /// Handle failed peripheral connection.
    ///
    /// Called by BLEDelegateWrapper when connection fails.
    func handleFailedToConnect(_ peripheral: CBPeripheral, error: Error?) {
        let name = peripheral.name ?? "Unknown"
        let errorDesc = error?.localizedDescription ?? "Unknown error"
        logger.error("[PROBE] Failed to connect to \(name, privacy: .public): \(errorDesc, privacy: .public)")
        diagnostic("connect to \"\(name)\" failed: \(errorDesc)")

        noteConnectFailure()

        connectionTimeoutWork?.cancel()
        connectionTimeoutWork = nil

        // A stale bond is not a transient failure, and treating it as one costs
        // more than a wasted radio wake. iOS keeps pairing state the peripheral
        // has forgotten — RNode firmware drops its bonding table on reflash and
        // on factory reset — so every future connect returns this same code
        // until somebody clears the iOS half by hand. Nothing here can do that.
        //
        // Left on the generic path this scheduled a reconnect that failed the
        // same way seconds later, forever: the observed loop ran for the whole
        // session at 2-30s intervals, and because the interface layer above
        // rebuilt the transport periodically the attempt counter kept resetting,
        // so the backoff never actually grew. Returning before `scheduleReconnect`
        // leaves recovery to that outer layer, which retries far more slowly and
        // will pick the device up once it has genuinely been re-paired.
        if let cbError = error as? CBError, cbError.code == .peerRemovedPairingInformation {
            logger.error("[PROBE] \(name, privacy: .public) has a stale iOS bond — needs re-pairing, not retrying")
            // Into the field log too. The line above it already records the
            // failure, but in CoreBluetooth's words — "Peer removed pairing
            // information" — which says nothing about whether Skywave will try
            // again, and build 19's exported log ends there and never mentions
            // the radio again. This is the line that says the retries have
            // stopped and why, on the only log a tester can actually read.
            diagnostic("\"\(name)\" needs re-pairing — not retrying: \(BLEError.pairingRemoved.localizedDescription)")
            updateState(.failed(BLEError.pairingRemoved))
            return
        }

        let wrappedError = error ?? BLEError.connectionTimedOut
        updateState(.failed(wrappedError))

        // Schedule reconnect with exponential backoff
        scheduleReconnect()
    }

    /// Handle peripheral disconnection.
    ///
    /// Called by BLEDelegateWrapper when peripheral disconnects.
    func handleDisconnectedPeripheral(_ peripheral: CBPeripheral, error: Error?) {
        let name = peripheral.name ?? "Unknown"

        // The characteristics belong to the connection that just ended and are
        // invalid now; the peripheral object survives and is what a reconnect
        // is issued against.
        self.txCharacteristic = nil
        self.rxCharacteristic = nil

        if intentionalDisconnect {
            logger.error("[PROBE] Disconnected from \(name, privacy: .public) (requested)")
            intentionalDisconnect = false
            self.peripheral = nil
            updateState(.disconnected)
            return
        }

        if let error = error {
            logger.error("[PROBE] Lost connection to \(name, privacy: .public): \(error.localizedDescription, privacy: .public)")
            diagnostic("lost \"\(name)\": \(error.localizedDescription)")
        } else {
            logger.error("[PROBE] Lost connection to \(name, privacy: .public)")
            diagnostic("lost \"\(name)\"")
        }

        // The same stale-bond guard `handleFailedToConnect` carries, because
        // this is the callback that actually receives it.
        //
        // `didFailToConnect` fires only when the link is never established. A
        // pairing failure happens *after* `didConnect`, while discovery touches
        // an encrypted characteristic — so iOS reports it by disconnecting, and
        // it arrives here. Guarding only the other callback left this path
        // reissuing `connect()` with no delay, no counter and no cap, and every
        // one of those reissues re-raises the pairing dialog.
        //
        // An encryption *timeout* is not that, and used to be handled as if it
        // were. It is reported as its own error and backed off like any other
        // drop before the link was ready; the interface above counts them and
        // decides when repetition means the bond really is gone.
        if let cbError = error as? CBError, cbError.code == .encryptionTimedOut {
            logger.error("[PROBE] \(name, privacy: .public) timed out starting encryption — backing off and trying again")
            diagnostic("\"\(name)\" timed out securing the link — will try again")
            updateState(.failed(BLEError.encryptionTimedOut))
            scheduleReconnect()
            return
        }

        if let cbError = error as? CBError, cbError.code == .peerRemovedPairingInformation {
            logger.error("[PROBE] \(name, privacy: .public) dropped the link on a bonding failure — needs re-pairing, not retrying")
            // Same reason as the twin of this guard in `handleFailedToConnect`:
            // the generic "lost …" line above went to the field log in
            // CoreBluetooth's words, and the classification that decides
            // whether anything happens next went only to os_log.
            diagnostic("\"\(name)\" needs re-pairing — not retrying: \(BLEError.pairingRemoved.localizedDescription)")
            self.peripheral = nil
            updateState(.failed(BLEError.pairingRemoved))
            return
        }

        // Did the link ever actually become usable, or did it die mid-handshake?
        //
        // `.connected` is only reached once both NUS characteristics are in
        // hand. A disconnect before that means the link dropped during service
        // or characteristic discovery — which is exactly where iOS negotiates
        // bonding, and is what a weak or flapping radio produces.
        //
        // Reconnecting instantly in that case is a tight loop. The observed one
        // ran a dozen connect/discover/drop cycles back to back with no delay
        // between them, and because each `connect()` to a device that still
        // needs pairing re-raises the iOS pairing dialog, that loop *is* the
        // prompt storm — the dialog reappears faster than anyone can dismiss it,
        // which is also why it never let the pairing finish.
        //
        // Note this is not the stale-bond case above: the disconnect reports
        // `peripheralDisconnected` ("The specified device has disconnected from
        // us"), an ordinary and genuinely retryable error. The defect was never
        // the error code, it was retrying at no interval.
        //
        // A drop *from* `.connected` is a different event — a working radio
        // walked out of range — and for that the outstanding connect below is
        // the right answer, so it keeps it.
        var wasReady = false
        if case .connected = state { wasReady = true }

        if !wasReady {
            logger.error("[PROBE] \(name, privacy: .public) dropped before the link was ready — backing off rather than reconnecting immediately")
            updateState(.failed(error ?? BLEError.connectionTimedOut))
            scheduleReconnect()
            return
        }

        // Reissue the connection request rather than scanning again on a timer.
        //
        // A CoreBluetooth connect request has no timeout: iOS holds it pending
        // until the peripheral is reachable, and honours it even if this app is
        // suspended or terminated (with state restoration configured). Rescanning
        // on a backoff instead means repeatedly waking the radio, and sustained
        // scan churn is what gets an app's background Bluetooth privileges
        // throttled — the one thing this transport cannot afford, because the
        // whole background-delivery path depends on those privileges surviving.
        //
        // The request is left outstanding on purpose. There is nothing to time
        // out against: a radio that is off, out of range, or asleep is expected
        // here, and the correct response is to keep waiting.
        guard let manager = centralManager, manager.state == .poweredOn else {
            // Nothing to reissue against yet. `.poweredOn` will pick this up
            // via pendingConnect.
            pendingConnect = true
            updateState(.connecting)
            return
        }

        self.peripheral = peripheral
        peripheral.delegate = delegateWrapper
        updateState(.connecting)
        manager.connect(peripheral, options: nil)
    }

    /// Handle discovered services on peripheral.
    ///
    /// Called by BLEDelegateWrapper when services are discovered.
    func handleDiscoveredServices(_ peripheral: CBPeripheral, error: Error?) {
        if let error = error {
            logger.error("Service discovery failed: \(error.localizedDescription, privacy: .public)")
            updateState(.failed(BLEError.serviceDiscoveryFailed))
            return
        }

        guard let services = peripheral.services else {
            logger.error("No services found")
            updateState(.failed(BLEError.serviceDiscoveryFailed))
            return
        }

        // Find Nordic UART Service
        let serviceUUID = CBUUID(string: BLEConstants.NUS_SERVICE_UUID)
        guard let nusService = services.first(where: { $0.uuid == serviceUUID }) else {
            logger.error("Nordic UART Service not found")
            updateState(.failed(BLEError.serviceDiscoveryFailed))
            return
        }

        logger.error("[BLETRANS] Found NUS service, discovering characteristics...")

        // Discover TX and RX characteristics
        let txUUID = CBUUID(string: BLEConstants.NUS_TX_CHAR_UUID)
        let rxUUID = CBUUID(string: BLEConstants.NUS_RX_CHAR_UUID)
        peripheral.discoverCharacteristics([txUUID, rxUUID], for: nusService)
    }

    /// Handle discovered characteristics on service.
    ///
    /// Called by BLEDelegateWrapper when characteristics are discovered.
    func handleDiscoveredCharacteristics(_ peripheral: CBPeripheral, service: CBService, error: Error?) {
        if let error = error {
            logger.error("Characteristic discovery failed: \(error.localizedDescription, privacy: .public)")
            updateState(.failed(BLEError.characteristicDiscoveryFailed))
            return
        }

        guard let characteristics = service.characteristics else {
            logger.error("No characteristics found")
            updateState(.failed(BLEError.characteristicDiscoveryFailed))
            return
        }

        // Find TX characteristic (RNode -> iOS, notifications)
        let txUUID = CBUUID(string: BLEConstants.NUS_TX_CHAR_UUID)
        if let tx = characteristics.first(where: { $0.uuid == txUUID }) {
            txCharacteristic = tx
            logger.error("[BLETRANS] Found TX char, enabling notifications...")
            peripheral.setNotifyValue(true, for: tx)
        }

        // Find RX characteristic (iOS -> RNode, write)
        let rxUUID = CBUUID(string: BLEConstants.NUS_RX_CHAR_UUID)
        if let rx = characteristics.first(where: { $0.uuid == rxUUID }) {
            rxCharacteristic = rx
            logger.error("[BLETRANS] Found RX char")
        }

        // Check if both characteristics are present
        guard txCharacteristic != nil && rxCharacteristic != nil else {
            logger.error("Missing TX or RX characteristic")
            updateState(.failed(BLEError.characteristicDiscoveryFailed))
            return
        }

        // Connection fully established
        logger.error("[BLETRANS] BLE connection ready — NUS TX+RX found")
        diagnostic("ready — NUS TX and RX characteristics in hand")
        connectionTimeoutWork?.cancel()
        connectionTimeoutWork = nil
        reconnectAttempt = 0
        updateState(.connected)
    }

    /// Handle a failed write to the RX characteristic.
    ///
    /// Called by BLEDelegateWrapper. Only `.withResponse` writes can report here
    /// — `.withoutResponse` writes are unacknowledged by definition — which is
    /// precisely why the acknowledged path needs somewhere for its errors to go.
    func handleWriteError(_ characteristic: CBCharacteristic, error: Error) {
        logger.error("[BLETRANS] TX write to \(characteristic.uuid, privacy: .public) rejected: \(error.localizedDescription, privacy: .public)")

        DispatchQueue.main.async { [weak self] in
            self?.onWriteError?(error)
        }
    }

    /// Handle received data from TX characteristic.
    ///
    /// Called by BLEDelegateWrapper when notifications arrive.
    func handleReceivedData(_ data: Data) {
        logger.error("[BLETRANS] RX \(data.count, privacy: .public) bytes: \(data.prefix(20).map { String(format: "%02x", $0) }.joined(separator: " "), privacy: .public)")

        DispatchQueue.main.async { [weak self] in
            self?.onDataReceived?(data)
        }
    }

    /// Handle restored state from system (state preservation).
    ///
    /// Called by BLEDelegateWrapper when iOS relaunches the app and hands back
    /// the central manager's previous state. This is a genuine entry point, not
    /// a notification: on this path there has been no `connect()` call in this
    /// process, so unless this method reattaches the transport nothing else
    /// will, and the restored peripheral is inert.
    ///
    /// Two cases, and the second one is the one that matters most. A peripheral
    /// restored as `.connected` only needs its characteristics rediscovered —
    /// handles from the previous process are gone. A peripheral restored as
    /// `.connecting` is an outstanding connection request that iOS is still
    /// holding on the app's behalf; reissuing `connect()` re-establishes this
    /// process's claim on it. Doing nothing in that case (as this previously
    /// did) leaves the transport at `.disconnected` forever while iOS holds a
    /// connection nobody is listening for.
    ///
    /// Note the transport is deliberately NOT marked `.connected` here. `send`
    /// needs the RX characteristic, which does not exist until discovery
    /// finishes, so `.connected` is published from
    /// `handleDiscoveredCharacteristics` on both the normal and restored paths.
    /// That transition is what drives the layer above to drain whatever it
    /// queued while the app was away.
    func handleRestoredState(_ dict: [String: Any]) {
        logger.info("Restoring BLE state from system")

        guard let peripherals = dict[CBCentralManagerRestoredStatePeripheralsKey] as? [CBPeripheral],
              !peripherals.isEmpty else {
            logger.info("Restore contained no peripherals")
            return
        }

        // Prefer a peripheral matching the configured target; a restore can
        // legitimately contain several, and taking the first blindly can adopt
        // the wrong radio.
        let candidate = peripherals.first { targetDeviceName == nil || $0.name == targetDeviceName }
            ?? peripherals[0]

        logger.info("Restored peripheral: \(candidate.name ?? "Unknown", privacy: .public), state=\(candidate.state.rawValue, privacy: .public)")
        diagnostic("system restored \"\(candidate.name ?? "Unknown")\" (peripheral state \(candidate.state.rawValue))")

        peripheral = candidate
        candidate.delegate = delegateWrapper
        intentionalDisconnect = false

        switch candidate.state {
        case .connected:
            updateState(.connecting)
            let serviceUUID = CBUUID(string: BLEConstants.NUS_SERVICE_UUID)
            candidate.discoverServices([serviceUUID])

        default:
            // Reissue the pending connect. No timeout is armed: a restored
            // connection request is exactly the case iOS is willing to hold
            // indefinitely, and arming a timeout here would cancel it and fall
            // back to scanning — the behaviour that costs background Bluetooth
            // privileges.
            updateState(.connecting)
            if let manager = centralManager, manager.state == .poweredOn {
                manager.connect(candidate, options: nil)
            } else {
                pendingConnect = true
            }
        }
    }

    // MARK: - Private Helpers

    /// Start a timeout that fires if connection isn't established in time.
    private func startConnectionTimeout(
        seconds: TimeInterval = BLEConstants.CONNECTION_TIMEOUT,
        failWith failure: BLEError = .connectionTimedOut
    ) {
        connectionTimeoutWork?.cancel()

        let work = DispatchWorkItem { [weak self] in
            guard let self = self else { return }
            guard self.state == .connecting else { return }

            self.logger.error("Connection timed out after \(seconds, privacy: .public)s")
            // Evidence before verdict, and before the count is cleared: this is
            // the only moment that can report a scan which found nothing at all.
            self.summariseScanWindow()
            self.diagnostic("gave up after \(Int(seconds))s: \(failure.localizedDescription)")
            self.noteConnectFailure()
            self.centralManager?.stopScan()
            self.closeScanWindow()

            if let peripheral = self.peripheral {
                self.centralManager?.cancelPeripheralConnection(peripheral)
            }

            self.peripheral = nil
            self.updateState(.failed(failure))

            // Schedule reconnect with exponential backoff
            self.scheduleReconnect()
        }

        connectionTimeoutWork = work
        bleQueue.asyncAfter(deadline: .now() + seconds, execute: work)
    }

    /// Record a failed connection attempt against whichever route made it, so
    /// the two take turns. See `directConnectInFlight`.
    private func noteConnectFailure() {
        guard directConnectInFlight else {
            // The scan's failure, not the identifier's, and it says the radio
            // is not answering either way — so it is no evidence at all that
            // the remembered peripheral is the stale one. Clearing here is what
            // keeps the guard a turn-taking cooldown rather than the latch that
            // used to strand a merely-sleeping radio on the scan forever.
            directConnectFailures = 0
            return
        }
        directConnectInFlight = false
        directConnectFailures += 1
    }

    /// Schedule a reconnection attempt with exponential backoff.
    private func scheduleReconnect() {
        // Hand back to the interface layer rather than spinning here forever.
        //
        // `RNodeInterface` runs its own reconnect loop on the same 2-30s
        // backoff, and it rebuilds the transport from scratch — so the two
        // retrying at once means two schedules of connects against one radio.
        // Standing down after a few consecutive failures leaves exactly one
        // retry cadence in charge, which is the slower and more visible one.
        //
        // `reconnectAttempt` is reset the moment a link actually becomes ready,
        // so this counts *consecutive* failures, not lifetime ones.
        guard reconnectAttempt < Self.maximumReconnectAttempts else {
            logger.error("[PROBE] giving up after \(self.reconnectAttempt, privacy: .public) consecutive failed attempts — leaving recovery to the interface")
            return
        }

        let delay = backoff.nextDelay(attempt: reconnectAttempt)
        reconnectAttempt += 1

        logger.info("Scheduling reconnect in \(delay, privacy: .public)s (attempt \(self.reconnectAttempt, privacy: .public))")

        bleQueue.asyncAfter(deadline: .now() + delay) { [weak self] in
            guard let self = self else { return }
            // Only reconnect if still in failed state
            if case .failed = self.state {
                self.connect()
            }
        }
    }

    /// Update state and notify callback on main queue.
    private func updateState(_ newState: TransportState) {
        logger.error("[PROBE] state -> \(String(describing: newState), privacy: .public)")
        state = newState
        DispatchQueue.main.async { [weak self] in
            guard let self = self else { return }
            self.onStateChange?(newState)
        }
    }
}

// MARK: - BLE Delegate Wrapper

/// Wrapper class to bridge CoreBluetooth delegate callbacks to BLETransport.
///
/// CoreBluetooth requires delegate to be NSObject, but Transport is a protocol.
/// This wrapper translates delegate methods into internal handler calls.
final class BLEDelegateWrapper: NSObject {

    /// Weak reference to parent transport (prevents retain cycle).
    private weak var transport: BLETransport?

    /// Initialize with parent transport.
    init(transport: BLETransport) {
        self.transport = transport
        super.init()
    }
}

// MARK: - CBCentralManagerDelegate

extension BLEDelegateWrapper: CBCentralManagerDelegate {

    func centralManagerDidUpdateState(_ central: CBCentralManager) {
        transport?.handleCentralStateChange(central.state)
    }

    func centralManager(_ central: CBCentralManager, didDiscover peripheral: CBPeripheral, advertisementData: [String: Any], rssi RSSI: NSNumber) {
        transport?.handleDiscoveredPeripheral(peripheral, advertisementData: advertisementData, rssi: RSSI)
    }

    func centralManager(_ central: CBCentralManager, didConnect peripheral: CBPeripheral) {
        // Set delegate to wrapper
        peripheral.delegate = self
        transport?.handleConnectedPeripheral(peripheral)
    }

    func centralManager(_ central: CBCentralManager, didFailToConnect peripheral: CBPeripheral, error: Error?) {
        transport?.handleFailedToConnect(peripheral, error: error)
    }

    func centralManager(_ central: CBCentralManager, didDisconnectPeripheral peripheral: CBPeripheral, error: Error?) {
        transport?.handleDisconnectedPeripheral(peripheral, error: error)
    }

    func centralManager(_ central: CBCentralManager, willRestoreState dict: [String: Any]) {
        transport?.handleRestoredState(dict)
    }
}

// MARK: - CBPeripheralDelegate

extension BLEDelegateWrapper: CBPeripheralDelegate {

    func peripheral(_ peripheral: CBPeripheral, didDiscoverServices error: Error?) {
        transport?.handleDiscoveredServices(peripheral, error: error)
    }

    func peripheral(_ peripheral: CBPeripheral, didDiscoverCharacteristicsFor service: CBService, error: Error?) {
        transport?.handleDiscoveredCharacteristics(peripheral, service: service, error: error)
    }

    func peripheral(_ peripheral: CBPeripheral, didUpdateValueFor characteristic: CBCharacteristic, error: Error?) {
        if let error = error {
            transport?.logger.error("Characteristic update error: \(error.localizedDescription, privacy: .public)")
            return
        }

        guard let data = characteristic.value, !data.isEmpty else {
            return
        }

        transport?.handleReceivedData(data)
    }

    func peripheral(_ peripheral: CBPeripheral, didWriteValueFor characteristic: CBCharacteristic, error: Error?) {
        guard let error = error else { return }
        transport?.handleWriteError(characteristic, error: error)
    }

    func peripheral(_ peripheral: CBPeripheral, didUpdateNotificationStateFor characteristic: CBCharacteristic, error: Error?) {
        if let error = error {
            transport?.logger.error("Notification state update error: \(error.localizedDescription, privacy: .public)")
            return
        }

        if characteristic.isNotifying {
            transport?.logger.info("Notifications enabled for characteristic \(characteristic.uuid, privacy: .public)")
        } else {
            transport?.logger.info("Notifications disabled for characteristic \(characteristic.uuid, privacy: .public)")
        }
    }
}

// MARK: - Data Chunking Extension

/// Private extension for chunking data into MTU-sized pieces.
private extension Data {
    /// Split data into chunks of specified size.
    ///
    /// - Parameter size: Maximum chunk size in bytes.
    /// - Returns: Array of data chunks, each <= size bytes.
    func chunked(into size: Int) -> [Data] {
        guard size > 0 else { return [self] }
        return stride(from: 0, to: count, by: size).map {
            self[$0..<Swift.min($0 + size, count)]
        }
    }
}

#endif // canImport(CoreBluetooth)
