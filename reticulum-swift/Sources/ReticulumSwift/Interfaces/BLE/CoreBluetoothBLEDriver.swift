// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  CoreBluetoothBLEDriver.swift
//  ReticulumSwift
//
//  iOS CoreBluetooth implementation of BLEDriver for BLE mesh networking.
//  Operates dual-mode: CBCentralManager (client) + CBPeripheralManager (server).
//
//  GATT server exposes: RX (write), TX (notify), Identity (read)
//  GATT client: scans for service UUID, connects, discovers, enables notifications
//
//  tvOS, visionOS and watchOS are client only. Apple's CBPeripheralManager
//  documentation says those platforms can't advertise, and the SDK does not
//  offer its initializers there. The server half is compiled for iOS (with
//  Catalyst) and macOS, and everywhere else the driver scans and dials out but
//  never accepts a connection. Two client-only devices can't reach each other
//  over this mesh; each can reach an iPhone, iPad or Mac.
//

#if canImport(CoreBluetooth)
import Foundation
import CoreBluetooth
import OSLog

// BLE diagnostic log — `.notice` is persisted and `.public` keeps it unredacted; `.error` flagged routine status as a fault
private let bleDiagLogger = Logger(subsystem: "net.reticulum", category: "BLEDiag")
private func bleDiag(_ message: String) {
    bleDiagLogger.notice("[BLE_DRV] \(message, privacy: .public)")
}

// MARK: - Shared managers

/// The one central and one peripheral manager the mesh uses for the life of
/// the process. On a client-only platform (see the file header) there is only
/// the central.
///
/// The central carries the restore identifier "com.columba.bleMeshCentral",
/// and iOS allows only one live manager per restore identifier. Turning Nearby
/// off and on used to build a new driver, and with it a second central on the
/// same identifier, while the first was still alive. The new one never reached
/// `.poweredOn`, so the mesh failed after its 3 s wait with "Bluetooth central
/// not ready" until Hail was relaunched (#235). Every driver now adopts these
/// managers instead of creating its own.
enum SharedManagers {
    static let queue = DispatchQueue(label: "net.reticulum.ble.driver", qos: .userInitiated)
    static let restoreIdentifier = "com.columba.bleMeshCentral"

    private static let lock = NSLock()
    private static var central: CBCentralManager?
    #if os(iOS) || os(macOS)
    private static var peripheral: CBPeripheralManager?
    #endif

    #if os(iOS) || os(macOS)
    /// Hand the managers to `delegate`, creating them on first use.
    /// `adopted` is true when they already existed, which means their state
    /// callbacks have already fired.
    static func adopt(
        delegate: CBCentralManagerDelegate & CBPeripheralManagerDelegate
    ) -> (central: CBCentralManager, peripheral: CBPeripheralManager, adopted: Bool) {
        lock.lock()
        defer { lock.unlock() }
        if let central, let peripheral {
            queue.sync {
                central.delegate = delegate
                peripheral.delegate = delegate
            }
            return (central, peripheral, true)
        }
        let newCentral = CBCentralManager(
            delegate: delegate,
            queue: queue,
            options: [CBCentralManagerOptionRestoreIdentifierKey: restoreIdentifier]
        )
        let newPeripheral = CBPeripheralManager(delegate: delegate, queue: queue)
        central = newCentral
        peripheral = newPeripheral
        return (newCentral, newPeripheral, false)
    }
    #else
    /// The client-only version: hand the central to `delegate`, creating it on
    /// first use.
    static func adopt(delegate: CBCentralManagerDelegate) -> (central: CBCentralManager, adopted: Bool) {
        lock.lock()
        defer { lock.unlock() }
        if let central {
            queue.sync { central.delegate = delegate }
            return (central, true)
        }
        let newCentral = CBCentralManager(
            delegate: delegate,
            queue: queue,
            options: [CBCentralManagerOptionRestoreIdentifierKey: restoreIdentifier]
        )
        central = newCentral
        return (newCentral, false)
    }
    #endif
}

// MARK: - CoreBluetooth BLE Driver

/// iOS CoreBluetooth implementation of the BLE mesh driver.
///
/// Runs both as a GATT server (peripheral manager) and GATT client (central manager)
/// simultaneously. The server advertises the mesh service and handles incoming
/// connections from remote centrals. The client scans for and connects to
/// remote peripherals advertising the same service.
public final class CoreBluetoothBLEDriver: NSObject, BLEDriver, @unchecked Sendable {

    /// How long a central whose connection we closed must wait before a
    /// non-identity write opens a new handshake. An identity write always does.
    static let closedCentralRetryDelay: TimeInterval = 60


    // MARK: - Properties

    private let identityHash: Data  // 16-byte local identity
    private var centralManager: CBCentralManager!
    #if os(iOS) || os(macOS)
    private var peripheralManager: CBPeripheralManager!

    // GATT service and characteristics (peripheral side)
    private var meshService: CBMutableService?
    private var txCharacteristic: CBMutableCharacteristic?
    private var rxCharacteristic: CBMutableCharacteristic?
    private var identityCharacteristic: CBMutableCharacteristic?
    #endif

    // Connected peripherals (central side)
    private var discoveredPeripherals: [String: CBPeripheral] = [:]
    private var connectedPeripherals: [String: CBPeripheral] = [:]
    private var peripheralConnections: [String: CoreBluetoothPeerConnection] = [:]

    // Connected centrals (peripheral side). Always empty where the platform
    // can't advertise.
    #if os(iOS) || os(macOS)
    private var subscribedCentrals: [String: CBCentral] = [:]
    #endif
    private var centralConnections: [String: CoreBluetoothPeerConnection] = [:]

    // Async stream continuations
    private var discoveredPeersContinuation: AsyncStream<DiscoveredPeer>.Continuation?
    private var incomingConnectionsContinuation: AsyncStream<any BLEPeerConnection>.Continuation?
    private var connectionLostContinuation: AsyncStream<String>.Continuation?

    // State
    private let lock = NSLock()
    private var centralReady = false
    private var peripheralReady = false
    private var _isRunning = false
    private var pendingConnect: [String: CheckedContinuation<any BLEPeerConnection, Error>] = [:]
    private var pendingRssi: [String: PendingReply<Int>] = [:]

    private let logger = Logger(subsystem: "net.reticulum", category: "CoreBluetoothBLEDriver")

    // Dispatch queue for CoreBluetooth delegates. Shared by every driver in
    // the process, because the managers it serves are shared (see
    // `SharedManagers`) and a manager always calls back on the queue it was
    // created with.
    private let bleQueue = SharedManagers.queue

    // MARK: - Init

    /// Create a new CoreBluetooth BLE driver.
    ///
    /// - Parameter identityHash: Our 16-byte transport identity hash (exposed via Identity characteristic)
    public init(identityHash: Data) {
        precondition(identityHash.count == 16, "Identity hash must be 16 bytes")
        self.identityHash = identityHash
        super.init()

        let managers = SharedManagers.adopt(delegate: self)
        centralManager = managers.central
        #if os(iOS) || os(macOS)
        peripheralManager = managers.peripheral
        #endif

        // A manager reports its state once, when it is created. One adopted
        // from an earlier driver is already powered on and will say nothing
        // more until the radio changes, so read its state now instead of
        // waiting for a callback that never comes (#235).
        if managers.adopted {
            bleQueue.sync {
                lock.lock()
                centralReady = centralManager.state == .poweredOn
                #if os(iOS) || os(macOS)
                peripheralReady = peripheralManager.state == .poweredOn
                #endif
                lock.unlock()
            }
            #if os(iOS) || os(macOS)
            bleDiag("Adopted existing managers: central=\(centralManager.state.rawValue) peripheral=\(peripheralManager.state.rawValue)")
            #else
            bleDiag("Adopted existing central: \(centralManager.state.rawValue)")
            #endif
        }
    }

    // MARK: - BLEDriver Protocol

    public var localAddress: String? {
        lock.lock()
        defer { lock.unlock() }
        // iOS doesn't expose the local BLE address; use a stable identifier
        return identityHash.map { String(format: "%02x", $0) }.joined()
    }

    public var isRunning: Bool {
        lock.lock()
        defer { lock.unlock() }
        return _isRunning
    }

    public private(set) lazy var discoveredPeers: AsyncStream<DiscoveredPeer> = {
        AsyncStream { [weak self] continuation in
            self?.discoveredPeersContinuation = continuation
        }
    }()

    public private(set) lazy var incomingConnections: AsyncStream<any BLEPeerConnection> = {
        AsyncStream { [weak self] continuation in
            self?.incomingConnectionsContinuation = continuation
        }
    }()

    public private(set) lazy var connectionLost: AsyncStream<String> = {
        AsyncStream { [weak self] continuation in
            self?.connectionLostContinuation = continuation
        }
    }()

    public func startAdvertising() async throws {
        #if os(iOS) || os(macOS)
        bleDiag("startAdvertising() called, peripheralReady=\(peripheralReady)")
        if !peripheralReady {
            bleDiag("Waiting up to 3s for peripheral manager...")
            for i in 1...6 {
                try await Task.sleep(for: .milliseconds(500))
                if peripheralReady {
                    bleDiag("Peripheral ready after \(i * 500)ms")
                    break
                }
            }
            bleDiag("After wait, peripheralReady=\(peripheralReady)")
        }
        guard peripheralReady else {
            bleDiag("ERROR: Peripheral NOT ready — cannot advertise")
            throw InterfaceError.connectionFailed(underlying: "Bluetooth peripheral not ready")
        }

        setupGATTService()
        bleDiag("GATT service set up")

        peripheralManager.startAdvertising([
            CBAdvertisementDataServiceUUIDsKey: [BLEMeshConstants.serviceUUID],
        ])

        lock.withLock { _isRunning = true }

        bleDiag("Advertising started for service \(BLEMeshConstants.serviceUUIDString)")
        #else
        // Not an error: `BLEInterface.connect()` advertises first and gives up
        // on a throw, which would also cost this device the half that works.
        lock.withLock { _isRunning = true }
        bleDiag("This platform can't advertise; scanning only")
        #endif
    }

    public func stopAdvertising() async {
        #if os(iOS) || os(macOS)
        peripheralManager.stopAdvertising()
        #endif
        logger.info("BLE advertising stopped")
    }

    public func startScanning() async throws {
        bleDiag("startScanning() called, centralReady=\(centralReady)")
        if !centralReady {
            bleDiag("Waiting up to 3s for central manager...")
            for i in 1...6 {
                try await Task.sleep(for: .milliseconds(500))
                if centralReady {
                    bleDiag("Central ready after \(i * 500)ms")
                    break
                }
            }
            bleDiag("After wait, centralReady=\(centralReady)")
        }
        guard centralReady else {
            bleDiag("ERROR: Central NOT ready — cannot scan")
            throw InterfaceError.connectionFailed(underlying: "Bluetooth central not ready")
        }

        beginScan()

        bleDiag("Scanning started for service \(BLEMeshConstants.serviceUUIDString)")
    }

    /// Start (or restart) mesh discovery.
    ///
    /// **Not** `allowDuplicates`. With duplicates on, iOS reports every
    /// advertisement rather than coalescing them, and since nothing ever called
    /// `stopScanning()` the mesh scanned that way from launch until the process
    /// died — a field log shows the same already-connected peer rediscovered
    /// over three thousand times in one session. Apple documents duplicate
    /// reporting as costly to performance and battery, and it buys nothing here:
    /// RSSI is read once at admission and again from the live connection, never
    /// from the repeat advertisements.
    ///
    /// It costs something real, though. A central scanning at full duty cycle
    /// shares the radio with every connection it is also servicing, and BLE
    /// bonding is the most timing-sensitive exchange there is. On a device
    /// acting as mesh *central* while a second transport tries to pair an RNode,
    /// that contention is a strong candidate for the pairing being dropped
    /// mid-discovery — which is what the RNode reports as disconnecting us, and
    /// what leaves the iOS pairing dialog appearing and vanishing.
    ///
    /// Coalescing means a peripheral is reported once per scan session, so the
    /// scan is restarted on disconnect to keep a dropped peer rediscoverable —
    /// which is what duplicate reporting was accidentally providing.
    private func beginScan() {
        centralManager.scanForPeripherals(
            withServices: [BLEMeshConstants.serviceUUID],
            options: [CBCentralManagerScanOptionAllowDuplicatesKey: false]
        )
    }

    public func stopScanning() async {
        centralManager.stopScan()
        logger.info("BLE scanning stopped")
    }

    public func connect(address: String) async throws -> any BLEPeerConnection {
        // Must synchronize with bleQueue — didDiscover writes discoveredPeripherals on bleQueue,
        // but connect() is called from BLEInterface actor (Swift concurrency thread).
        // Unsynchronized concurrent read+write corrupts the dictionary (CVE: __NSTaggedDate objectForKey:).
        let peripheral: CBPeripheral? = bleQueue.sync { discoveredPeripherals[address] }
        guard let peripheral else {
            throw InterfaceError.connectionFailed(underlying: "Peripheral not found: \(address)")
        }

        return try await withCheckedThrowingContinuation { [weak self] continuation in
            guard let self = self else {
                continuation.resume(throwing: InterfaceError.connectionFailed(underlying: "Driver deallocated"))
                return
            }

            self.lock.lock()
            self.pendingConnect[address] = continuation
            self.lock.unlock()

            self.centralManager.connect(peripheral, options: nil)

            // Timeout
            Task {
                try? await Task.sleep(for: .seconds(BLEMeshConstants.connectionTimeout))
                let cont = self.lock.withLock {
                    self.pendingConnect.removeValue(forKey: address)
                }
                if let cont {
                    cont.resume(throwing: InterfaceError.connectionFailed(underlying: "Connection timed out"))
                    self.centralManager.cancelPeripheralConnection(peripheral)
                }
            }
        }
    }

    public func disconnect(address: String) async {
        // Synchronize with bleQueue (these dictionaries are written on bleQueue from CB callbacks)
        bleQueue.sync {
            if let peripheral = connectedPeripherals[address] {
                centralManager.cancelPeripheralConnection(peripheral)
            }
            // Drained here as well as in `handleDisconnection`: this path
            // removes the connection directly and never calls it, so a sender
            // parked on a peer we are deliberately dropping would otherwise
            // wait out its deadline.
            peripheralConnections.removeValue(forKey: address)?.handleDisconnection()
            failPendingRequests(address: address)
            connectedPeripherals.removeValue(forKey: address)
        }
    }

    public func shutdown() {
        // Synchronize dictionary cleanup with bleQueue to avoid races with CB callbacks
        bleQueue.sync {
            centralManager.stopScan()
            #if os(iOS) || os(macOS)
            peripheralManager.stopAdvertising()
            #endif

            for (_, peripheral) in connectedPeripherals {
                centralManager.cancelPeripheralConnection(peripheral)
            }

            connectedPeripherals.removeAll()
            peripheralConnections.removeAll()
            discoveredPeripherals.removeAll()
            #if os(iOS) || os(macOS)
            subscribedCentrals.removeAll()
            #endif
            centralConnections.removeAll()

            #if os(iOS) || os(macOS)
            // Remove service so the next driver can add it fresh
            peripheralManager.removeAllServices()
            #endif
        }

        discoveredPeersContinuation?.finish()
        incomingConnectionsContinuation?.finish()
        connectionLostContinuation?.finish()

        // Detach from the managers; they stay alive in `SharedManagers` for the
        // next driver. Only clear the delegate if it is still us, in case a
        // newer driver adopted them before this teardown finished.
        bleQueue.sync {
            if centralManager.delegate === self { centralManager.delegate = nil }
            #if os(iOS) || os(macOS)
            if peripheralManager.delegate === self { peripheralManager.delegate = nil }
            #endif
        }

        lock.lock()
        centralReady = false
        peripheralReady = false
        _isRunning = false
        lock.unlock()

        logger.info("CoreBluetoothBLEDriver shut down")
    }

    // MARK: - GATT Service Setup

    #if os(iOS) || os(macOS)
    private func setupGATTService() {
        // TX: notify (peripheral sends data to central)
        let tx = CBMutableCharacteristic(
            type: BLEMeshConstants.txCharUUID,
            properties: [.read, .notify],
            value: nil,
            permissions: [.readable]
        )
        self.txCharacteristic = tx

        // RX: write (central sends data to peripheral)
        let rx = CBMutableCharacteristic(
            type: BLEMeshConstants.rxCharUUID,
            properties: [.write, .writeWithoutResponse],
            value: nil,
            permissions: [.writeable]
        )
        self.rxCharacteristic = rx

        // Identity: read (16-byte identity hash)
        let identity = CBMutableCharacteristic(
            type: BLEMeshConstants.identityCharUUID,
            properties: [.read],
            value: identityHash,
            permissions: [.readable]
        )
        self.identityCharacteristic = identity

        let service = CBMutableService(type: BLEMeshConstants.serviceUUID, primary: true)
        service.characteristics = [tx, rx, identity]
        self.meshService = service

        peripheralManager.add(service)
    }
    #endif
}

// MARK: - CBCentralManagerDelegate

extension CoreBluetoothBLEDriver: CBCentralManagerDelegate {

    public func centralManagerDidUpdateState(_ central: CBCentralManager) {
        lock.lock()
        centralReady = central.state == .poweredOn
        lock.unlock()

        let stateStr: String
        switch central.state {
        case .poweredOn: stateStr = "poweredOn"
        case .poweredOff: stateStr = "poweredOff"
        case .unauthorized: stateStr = "unauthorized"
        case .unsupported: stateStr = "unsupported"
        case .resetting: stateStr = "resetting"
        case .unknown: stateStr = "unknown"
        @unknown default: stateStr = "rawValue=\(central.state.rawValue)"
        }
        bleDiag("Central manager state: \(stateStr)")
        logger.info("[BLE_DIAG] Central manager state: \(stateStr, privacy: .public)")
    }

    public func centralManager(_ central: CBCentralManager, willRestoreState dict: [String: Any]) {
        guard let peripherals = dict[CBCentralManagerRestoredStatePeripheralsKey]
                as? [CBPeripheral] else { return }
        for peripheral in peripherals {
            // Re-register delegate so we get callbacks
            peripheral.delegate = self
            // Attempt reconnect — if already connected, CBCentralManager calls didConnect immediately
            central.connect(peripheral, options: nil)
        }
    }

    public func centralManager(
        _ central: CBCentralManager,
        didDiscover peripheral: CBPeripheral,
        advertisementData: [String: Any],
        rssi RSSI: NSNumber
    ) {
        let address = peripheral.identifier.uuidString
        let name = peripheral.name ?? advertisementData[CBAdvertisementDataLocalNameKey] as? String ?? "unknown"
        let isNew = discoveredPeripherals[address] == nil
        discoveredPeripherals[address] = peripheral

        // Only log first sighting of each peer (fires ~10x/s per peer with allowDuplicates)
        if isNew {
            bleDiag("Discovered NEW peer: \(name) addr=\(address.prefix(8)) rssi=\(RSSI.intValue)")
        }

        let peer = DiscoveredPeer(
            address: address,
            rssi: RSSI.intValue,
            lastSeen: Date()
        )

        discoveredPeersContinuation?.yield(peer)
    }

    public func centralManager(
        _ central: CBCentralManager,
        didConnect peripheral: CBPeripheral
    ) {
        let address = peripheral.identifier.uuidString
        bleDiag("didConnect peripheral \(address.prefix(8))")
        connectedPeripherals[address] = peripheral
        peripheral.delegate = self

        // Discover the mesh service
        peripheral.discoverServices([BLEMeshConstants.serviceUUID])
    }

    public func centralManager(
        _ central: CBCentralManager,
        didFailToConnect peripheral: CBPeripheral,
        error: Error?
    ) {
        let address = peripheral.identifier.uuidString
        let errorMsg = error?.localizedDescription ?? "Unknown error"
        bleDiag("didFailToConnect \(address.prefix(8)): \(errorMsg)")

        lock.lock()
        if let continuation = pendingConnect.removeValue(forKey: address) {
            lock.unlock()
            continuation.resume(throwing: InterfaceError.connectionFailed(underlying: errorMsg))
        } else {
            lock.unlock()
        }
    }

    public func centralManager(
        _ central: CBCentralManager,
        didDisconnectPeripheral peripheral: CBPeripheral,
        error: Error?
    ) {
        let address = peripheral.identifier.uuidString
        bleDiag("didDisconnect peripheral \(address.prefix(8)), error=\(error?.localizedDescription ?? "none")")
        connectedPeripherals.removeValue(forKey: address)

        if let conn = peripheralConnections.removeValue(forKey: address) {
            conn.handleDisconnection()
        }
        failPendingRequests(address: address)

        connectionLostContinuation?.yield(address)

        // Re-arm discovery for this peer. Coalesced scanning reports a
        // peripheral once per scan session, so without restarting here a peer
        // that dropped would never be offered again and the mesh would not heal.
        if centralReady { beginScan() }
    }
}

// MARK: - CBPeripheralDelegate

extension CoreBluetoothBLEDriver: CBPeripheralDelegate {

    public func peripheral(
        _ peripheral: CBPeripheral,
        didDiscoverServices error: Error?
    ) {
        let address = peripheral.identifier.uuidString
        bleDiag("didDiscoverServices for \(address.prefix(8)), error=\(error?.localizedDescription ?? "none"), services=\(peripheral.services?.map { $0.uuid.uuidString } ?? [])")
        guard error == nil,
              let service = peripheral.services?.first(where: { $0.uuid == BLEMeshConstants.serviceUUID }) else {
            let address = peripheral.identifier.uuidString
            lock.lock()
            if let cont = pendingConnect.removeValue(forKey: address) {
                lock.unlock()
                cont.resume(throwing: InterfaceError.connectionFailed(underlying: "Service not found"))
            } else {
                lock.unlock()
            }
            return
        }

        peripheral.discoverCharacteristics(
            [BLEMeshConstants.txCharUUID, BLEMeshConstants.rxCharUUID, BLEMeshConstants.identityCharUUID],
            for: service
        )
    }

    public func peripheral(
        _ peripheral: CBPeripheral,
        didDiscoverCharacteristicsFor service: CBService,
        error: Error?
    ) {
        let address = peripheral.identifier.uuidString
        bleDiag("didDiscoverCharacteristics for \(address.prefix(8)), error=\(error?.localizedDescription ?? "none"), chars=\(service.characteristics?.map { $0.uuid.uuidString } ?? [])")

        guard error == nil, let chars = service.characteristics else {
            lock.lock()
            if let cont = pendingConnect.removeValue(forKey: address) {
                lock.unlock()
                cont.resume(throwing: InterfaceError.connectionFailed(underlying: "Characteristics not found"))
            } else {
                lock.unlock()
            }
            return
        }

        lock.lock()
        let isConnecting = pendingConnect[address] != nil
        lock.unlock()

        var txChar: CBCharacteristic?
        var rxChar: CBCharacteristic?
        var identityChar: CBCharacteristic?

        for char in chars {
            switch char.uuid {
            case BLEMeshConstants.txCharUUID: txChar = char
            case BLEMeshConstants.rxCharUUID: rxChar = char
            case BLEMeshConstants.identityCharUUID: identityChar = char
            default: break
            }
        }

        guard let tx = txChar, let rx = rxChar, let ident = identityChar else {
            lock.lock()
            if let cont = pendingConnect.removeValue(forKey: address) {
                lock.unlock()
                cont.resume(throwing: InterfaceError.connectionFailed(underlying: "Missing required characteristics"))
            } else {
                lock.unlock()
            }
            return
        }

        // A link already in use whose remote app restarted: carry on with the
        // new characteristics, and name ourselves, because the new process has
        // no record of this link and ignores it until we do.
        if !isConnecting, let current = peripheralConnections[address] {
            guard !current.isClosed, current.isStale || !current.writes(to: rx) else { return }
            current.adopt(txCharacteristic: tx, rxCharacteristic: rx, identityCharacteristic: ident)
            peripheral.setNotifyValue(true, for: tx)
            peripheral.writeValue(identityHash, for: rx, type: .withResponse)
            // Still in the first exchange: its read went to the old service.
            if current.identity == nil { peripheral.readValue(for: ident) }
            bleDiag("Found the mesh service again on \(address.prefix(8)); wrote our identity")
            BLEMeshDiagnostics.emit("Found the mesh service again on \(address.prefix(8)) after it changed; named ourselves")
            return
        }

        // Enable TX notifications
        peripheral.setNotifyValue(true, for: tx)

        // Largest fragment we can put on the wire in a single write. See
        // `BLEMeshConstants.fragmentSize(forSingleWriteLimit:)` for why this is
        // the limit itself and not the limit plus a header.
        let mtu = BLEMeshConstants.fragmentSize(
            forSingleWriteLimit: peripheral.maximumWriteValueLength(for: .withoutResponse)
        )

        // Create connection object
        let connection = CoreBluetoothPeerConnection(
            address: address,
            peripheral: peripheral,
            txCharacteristic: tx,
            rxCharacteristic: rx,
            identityCharacteristic: ident,
            mtu: mtu,
            driver: self
        )

        // Eagerly initialize receivedFragments to set continuation before any data arrives
        _ = connection.receivedFragments

        peripheralConnections[address] = connection

        // Resume pending connect
        lock.lock()
        if let cont = pendingConnect.removeValue(forKey: address) {
            lock.unlock()
            cont.resume(returning: connection)
        } else {
            lock.unlock()
        }
    }

    public func peripheral(
        _ peripheral: CBPeripheral,
        didUpdateValueFor characteristic: CBCharacteristic,
        error: Error?
    ) {
        guard error == nil, let data = characteristic.value else {
            // If identity read failed, resume with error
            if characteristic.uuid == BLEMeshConstants.identityCharUUID {
                let address = peripheral.identifier.uuidString
                if let conn = peripheralConnections[address] {
                    bleDiag("Identity read failed for \(address.prefix(8)): \(error?.localizedDescription ?? "no data")")
                    conn.handleIdentityReadError(error ?? InterfaceError.connectionFailed(underlying: "No identity data"))
                }
            }
            return
        }
        let address = peripheral.identifier.uuidString

        if let conn = peripheralConnections[address] {
            if characteristic.uuid == BLEMeshConstants.identityCharUUID {
                // Identity characteristic read response — route to identity handler
                bleDiag("Identity read response from \(address.prefix(8)): \(data.count) bytes")
                conn.handleIdentityRead(data)
            } else {
                // TX notification — route to data handler
                conn.handleReceivedData(data)
            }
        }
    }

    /// The remote's services changed, which they do when its app restarts: iOS
    /// removes the old process's service and the new one publishes its own, on
    /// the same Bluetooth link. The characteristics we hold no longer work, and
    /// writes without response to them are lost without an error, so look the
    /// service up again. If it isn't back yet, the next change reports it.
    ///
    /// The link is kept. Cancelling it would put the peer's address on the
    /// reconnect back-off, and the wait would only move there.
    public func peripheral(_ peripheral: CBPeripheral, didModifyServices invalidatedServices: [CBService]) {
        let address = peripheral.identifier.uuidString
        let lostMesh = invalidatedServices.contains { $0.uuid == BLEMeshConstants.serviceUUID }
        bleDiag("didModifyServices for \(address.prefix(8)), mesh service invalidated=\(lostMesh)")
        guard let connection = peripheralConnections[address], !connection.isClosed else { return }
        if lostMesh { connection.markStale() }
        guard connection.isStale else { return }
        peripheral.discoverServices([BLEMeshConstants.serviceUUID])
    }

    /// Only identity writes ask for an answer, so this is where a failed one shows.
    public func peripheral(_ peripheral: CBPeripheral, didWriteValueFor characteristic: CBCharacteristic, error: Error?) {
        guard let error else { return }
        let address = peripheral.identifier.uuidString
        bleDiag("Write to \(address.prefix(8)) failed: \(error.localizedDescription)")
        BLEMeshDiagnostics.emit("Identity write to \(address.prefix(8)) failed: \(error.localizedDescription)")
    }

    public func peripheral(
        _ peripheral: CBPeripheral,
        didReadRSSI RSSI: NSNumber,
        error: Error?
    ) {
        let address = peripheral.identifier.uuidString
        let reply = lock.withLock { pendingRssi[address] }
        reply?.resolve(error.map { .failure($0) } ?? .success(RSSI.intValue))
    }
}

extension CoreBluetoothBLEDriver {

    /// CoreBluetooth has room for another write-without-response on this
    /// peripheral. Wake whatever is parked on it.
    ///
    /// Without this the credit wait in `sendFragment` only ever ends on its own
    /// deadline, which would make throughput worse than the unguarded version
    /// rather than better. The grant is per-peripheral here, so it goes to that
    /// one connection.
    public func peripheralIsReady(toSendWriteWithoutResponse peripheral: CBPeripheral) {
        peripheralConnections[peripheral.identifier.uuidString]?.grantSendCredit()
    }
}

// MARK: - CBPeripheralManagerDelegate

#if os(iOS) || os(macOS)
extension CoreBluetoothBLEDriver: CBPeripheralManagerDelegate {

    /// The GATT server's transmit queue has drained. Wake every parked sender.
    ///
    /// Manager-wide rather than per-central — CoreBluetooth does not say which
    /// subscriber freed the space — so every peripheral-side connection is
    /// woken and each re-tries its own `updateValue`, which is the API's own
    /// prescribed recovery: "the update should be re-sent if so desired".
    public func peripheralManagerIsReady(toUpdateSubscribers peripheral: CBPeripheralManager) {
        for connection in centralConnections.values { connection.grantSendCredit() }
    }

    public func peripheralManagerDidUpdateState(_ peripheral: CBPeripheralManager) {
        lock.lock()
        peripheralReady = peripheral.state == .poweredOn
        lock.unlock()

        let stateStr: String
        switch peripheral.state {
        case .poweredOn: stateStr = "poweredOn"
        case .poweredOff: stateStr = "poweredOff"
        case .unauthorized: stateStr = "unauthorized"
        case .unsupported: stateStr = "unsupported"
        case .resetting: stateStr = "resetting"
        case .unknown: stateStr = "unknown"
        @unknown default: stateStr = "rawValue=\(peripheral.state.rawValue)"
        }
        bleDiag("Peripheral manager state: \(stateStr)")
        logger.info("[BLE_DIAG] Peripheral manager state: \(stateStr, privacy: .public)")
    }

    public func peripheralManager(
        _ peripheral: CBPeripheralManager,
        didReceiveWrite requests: [CBATTRequest]
    ) {
        for request in requests {
            guard let data = request.value else {
                peripheral.respond(to: request, withResult: .invalidAttributeValueLength)
                continue
            }

            if request.characteristic.uuid == BLEMeshConstants.rxCharUUID {
                let centralId = request.central.identifier.uuidString
                bleDiag("didReceiveWrite from \(centralId.prefix(8)), \(data.count) bytes, existing=\(centralConnections[centralId] != nil), hex=\(data.prefix(32).map { String(format: "%02x", $0) }.joined())")

                // Route to appropriate connection
                if let conn = centralConnections[centralId], !conn.isClosed {
                    conn.handleReceivedData(data)
                } else if let closed = centralConnections[centralId],
                          data.count != 16,
                          let closedAt = closed.closedAt,
                          Date().timeIntervalSince(closedAt) < Self.closedCentralRetryDelay {
                    // A central whose handshake just failed keeps writing data
                    // (keepalives) without an identity. Re-opening a 30 s
                    // handshake on every write only floods the log; wait, unless
                    // the write is an identity, which is the re-assert path.
                } else {
                    // Unknown central, or one whose connection we closed (a
                    // failed handshake, or a link dual-dedup dropped). Its
                    // writes still arrive, so give it a fresh connection and a
                    // fresh handshake rather than a dead stream (#117).
                    // New central writing to us — create connection for handshake
                    bleDiag("New incoming central \(centralId.prefix(8)) — creating connection")
                    let conn = CoreBluetoothPeerConnection(
                        address: centralId,
                        central: request.central,
                        peripheralManager: peripheralManager,
                        txCharacteristic: txCharacteristic,
                        // Peripheral side: a notification is capped by the
                        // subscribing central's `maximumUpdateValueLength`, and
                        // the same fragment-sizing rule applies as on the
                        // central side.
                        mtu: BLEMeshConstants.fragmentSize(
                            forSingleWriteLimit: request.central.maximumUpdateValueLength
                        )
                    )
                    centralConnections[centralId] = conn

                    // IMPORTANT: Eagerly initialize the receivedFragments lazy var
                    // BEFORE calling handleReceivedData. Otherwise the fragmentContinuation
                    // is nil and the first data (identity) is silently dropped.
                    _ = conn.receivedFragments

                    conn.handleReceivedData(data)

                    // Emit as incoming connection
                    incomingConnectionsContinuation?.yield(conn)
                }
            }

            peripheral.respond(to: request, withResult: .success)
        }
    }

    public func peripheralManager(
        _ peripheral: CBPeripheralManager,
        central: CBCentral,
        didSubscribeTo characteristic: CBCharacteristic
    ) {
        let centralId = central.identifier.uuidString
        subscribedCentrals[centralId] = central
        bleDiag("Central \(centralId.prefix(8)) subscribed to TX (char=\(characteristic.uuid.uuidString))")
    }

    public func peripheralManager(
        _ peripheral: CBPeripheralManager,
        central: CBCentral,
        didUnsubscribeFrom characteristic: CBCharacteristic
    ) {
        let centralId = central.identifier.uuidString
        bleDiag("Central \(centralId.prefix(8)) unsubscribed from TX — tearing down connection")
        subscribedCentrals.removeValue(forKey: centralId)

        if let conn = centralConnections.removeValue(forKey: centralId) {
            conn.handleDisconnection()
        }

        connectionLostContinuation?.yield(centralId)
    }
}
#endif

// MARK: - RSSI Reading Support

extension CoreBluetoothBLEDriver {

    /// Read RSSI for a connected peripheral.
    func readRssi(address: String) async throws -> Int {
        let peripheral: CBPeripheral? = bleQueue.sync { connectedPeripherals[address] }
        guard let peripheral else {
            throw InterfaceError.notConnected
        }

        let reply = lock.withLock {
            let reply = pendingRssi[address] ?? PendingReply<Int>()
            pendingRssi[address] = reply
            return reply
        }
        return try await reply.wait { peripheral.readRSSI() }
    }

    /// The link is gone, so no callback will answer what is still waiting on it.
    private func failPendingRequests(address: String) {
        let (connect, rssi) = lock.withLock {
            (pendingConnect.removeValue(forKey: address), pendingRssi.removeValue(forKey: address))
        }
        connect?.resume(throwing: InterfaceError.connectionFailed(underlying: "Disconnected during setup"))
        rssi?.resolve(.failure(InterfaceError.notConnected))
    }
}

// MARK: - CoreBluetooth Peer Connection

/// A BLE connection backed by CoreBluetooth.
///
/// Can represent either a central-side connection (we connected to a peripheral)
/// or a peripheral-side connection (a central connected to us).
final class CoreBluetoothPeerConnection: BLEPeerConnection, @unchecked Sendable {

    let address: String
    let mtu: Int
    private(set) var identity: Data?

    // Central-side properties (we are the GATT client)
    private var peripheral: CBPeripheral?
    // The characteristics are replaced on `bleQueue` when the remote's app
    // restarts, while senders read them elsewhere, so they go through `lock`.
    private var remoteTxChar: CBCharacteristic?
    private var _remoteRxChar: CBCharacteristic?
    private var _remoteIdentityChar: CBCharacteristic?
    private var _isStale = false
    private var remoteRxChar: CBCharacteristic? { lock.withLock { _remoteRxChar } }
    private var remoteIdentityChar: CBCharacteristic? { lock.withLock { _remoteIdentityChar } }

    // Peripheral-side properties (we are the GATT server)
    #if os(iOS) || os(macOS)
    private var central: CBCentral?
    private var peripheralMgr: CBPeripheralManager?
    private var localTxChar: CBMutableCharacteristic?
    #endif

    // Fragment stream
    private var fragmentContinuation: AsyncStream<Data>.Continuation?
    private(set) lazy var receivedFragments: AsyncStream<Data> = {
        AsyncStream { [weak self] continuation in
            self?.fragmentContinuation = continuation
        }
    }()

    private let lock = NSLock()
    private let pendingIdentityRead = PendingReply<Data>()

    /// The driver whose delegate receives `didReadRSSI`.
    ///
    /// Weak: the driver owns the connections, and a strong reference back would
    /// be a cycle. Needed because a CoreBluetooth RSSI read completes at a
    /// delegate callback on the *driver*, so a connection cannot answer the
    /// question by itself — which is why the read used to be faked here.
    private weak var driver: CoreBluetoothBLEDriver?
    private var pendingIdentityWrite: CheckedContinuation<Void, Error>?

    /// Senders parked waiting for transmit credit. Guarded by `creditLock`
    /// because `sendFragment` runs on the interface's executor while the
    /// CoreBluetooth callbacks that grant credit run on `bleQueue`, and this
    /// class is `@unchecked Sendable` — there is no actor to do it for us.
    private var creditWaiters: [CheckedContinuation<Void, Never>] = []
    /// Monotonic count of grants, for the lost-wake-up check in
    /// `awaitSendCredit(since:)`. Wraps with `&+`; a wrap would need 2^64
    /// grants and equality is all this is used for.
    private var creditGrants: UInt64 = 0
    private let creditLock = NSLock()

    /// Central-side init (we connected to a remote peripheral).
    init(
        address: String,
        peripheral: CBPeripheral,
        txCharacteristic: CBCharacteristic,
        rxCharacteristic: CBCharacteristic,
        identityCharacteristic: CBCharacteristic,
        mtu: Int,
        driver: CoreBluetoothBLEDriver? = nil
    ) {
        self.driver = driver
        self.address = address
        self.peripheral = peripheral
        self.remoteTxChar = txCharacteristic
        self._remoteRxChar = rxCharacteristic
        self._remoteIdentityChar = identityCharacteristic
        self.mtu = mtu
    }

    #if os(iOS) || os(macOS)
    /// Peripheral-side init (a remote central connected to us).
    init(
        address: String,
        central: CBCentral,
        peripheralManager: CBPeripheralManager,
        txCharacteristic: CBMutableCharacteristic?,
        mtu: Int,
        driver: CoreBluetoothBLEDriver? = nil
    ) {
        self.driver = driver
        self.address = address
        self.central = central
        self.peripheralMgr = peripheralManager
        self.localTxChar = txCharacteristic
        self.mtu = mtu
    }
    #endif

    /// Write one fragment, pacing against CoreBluetooth's transmit queue rather
    /// than firing into a full one.
    ///
    /// BOTH BRANCHES USED TO DROP DATA UNDER LOAD, silently, and that is why a
    /// photo between two phones a foot apart crawled. Apple's headers are
    /// explicit about both:
    ///
    /// - `writeValue(_:for:type:)`: with `.withoutResponse`, "if
    ///   canSendWriteWithoutResponse is false, the delivery of the data is
    ///   best-effort and may not be guaranteed." The old central branch never
    ///   read that flag.
    /// - `updateValue(_:for:onSubscribedCentrals:)`: returns NO "if the
    ///   underlying transmit queue is full … the update should be re-sent" once
    ///   `peripheralManagerIsReadyToUpdateSubscribers:` fires. The old
    ///   peripheral branch slept 10 ms, retried once, and discarded the second
    ///   return value.
    ///
    /// A lost fragment means a Reticulum packet never reassembles, and the
    /// sender finds out by timing out and retransmitting the whole thing. The
    /// link is not slow; it is being asked to redo work.
    ///
    /// ## Write first, then wait — the order is the whole trick
    ///
    /// `peripheralIsReadyToSendWriteWithoutResponse:` is documented as firing
    /// "after a FAILED call to writeValue:forCharacteristic:type:". Checking
    /// the flag first and parking without ever attempting a write is therefore
    /// a wait on a callback that has no reason to come, and it would have made
    /// this path SLOWER than the bug it replaces — every fragment eating the
    /// full deadline. So the write always happens, and the pacing wait comes
    /// after it: by then a write has been made, the queue is genuinely full,
    /// and `canSendWriteWithoutResponse`'s own documentation promises the
    /// callback. The fragment after this one then goes into a queue with room.
    func sendFragment(_ data: Data) async throws {
        if let peripheral = peripheral, let rxChar = remoteRxChar {
            // Snapshot before the write, so a grant that lands while we are
            // still here is not mistaken for one we already missed.
            let generation = creditGeneration()
            peripheral.writeValue(data, for: rxChar, type: .withoutResponse)

            var attempts = 0
            while !peripheral.canSendWriteWithoutResponse, attempts < Self.sendCreditAttempts {
                if Task.isCancelled { return }
                await awaitSendCredit(since: attempts == 0 ? generation : creditGeneration())
                attempts += 1
            }
            return
        }
        #if os(iOS) || os(macOS)
        if let central = central, let peripheralMgr = peripheralMgr, let txChar = localTxChar {
            // Here a false return IS the failed call the callback is documented
            // against, so waiting after one is exactly the prescribed recovery.
            var attempts = 0
            while true {
                let generation = creditGeneration()
                if peripheralMgr.updateValue(data, for: txChar, onSubscribedCentrals: [central]) { return }
                attempts += 1
                guard attempts < Self.sendCreditAttempts else {
                    // Reported, not swallowed. The fragment is genuinely lost
                    // and the layer above should hear about it rather than
                    // waiting on a packet that can never reassemble.
                    throw InterfaceError.sendFailed(underlying: "BLE transmit queue stayed full")
                }
                if Task.isCancelled { throw CancellationError() }
                await awaitSendCredit(since: generation)
            }
        }
        #endif
        throw InterfaceError.notConnected
    }

    /// How many times one fragment will wait for credit before giving up.
    ///
    /// Bounded because a peer that walks away mid-write must not park a send
    /// forever — an unbounded wait on a CoreBluetooth callback is how the
    /// identity read wedges the discovery loop, and this path must not learn
    /// the same trick.
    private static let sendCreditAttempts = 8

    /// How long one wait for credit lasts before giving up on the callback.
    ///
    /// Generous next to a BLE connection interval (15-30 ms typically) and
    /// short enough that the whole budget cannot stall a send noticeably.
    private static let sendCreditTimeout: Duration = .milliseconds(120)

    /// The current grant count.
    ///
    /// Taken before an operation that might need to wait, and passed back to
    /// `awaitSendCredit(since:)`. If a grant lands in the window between the
    /// operation failing and the waiter registering, the counter has moved and
    /// the waiter returns instead of sleeping to its deadline for a wake-up
    /// that has already happened. Without it that lost wake-up costs the full
    /// timeout on exactly the busy links this change exists to speed up.
    private func creditGeneration() -> UInt64 {
        creditLock.lock()
        defer { creditLock.unlock() }
        return creditGrants
    }

    /// Park until CoreBluetooth reports room, or until the deadline.
    ///
    /// Every resumption goes through `grantSendCredit()`, the deadline
    /// included, so the waiter list is drained in exactly one place under one
    /// lock and a continuation cannot be resumed twice.
    private func awaitSendCredit(since generation: UInt64) async {
        let deadline = Task { [weak self] in
            do {
                try await Task.sleep(for: Self.sendCreditTimeout)
            } catch {
                // CANCELLED, NOT EXPIRED — and the difference is the whole
                // point. `try?` here would swallow the cancellation and fall
                // through to grant credit, so every satisfied waiter cancelling
                // its own deadline would wake every OTHER waiter spuriously and
                // collapse the attempt budget to a single wait.
                return
            }
            self?.grantSendCredit()
        }
        await withCheckedContinuation { (continuation: CheckedContinuation<Void, Never>) in
            creditLock.lock()
            // Both escapes, checked under the lock that `grantSendCredit`
            // takes: a grant we missed, and a queue that already has room.
            if creditGrants != generation || (peripheral?.canSendWriteWithoutResponse ?? false) {
                creditLock.unlock()
                continuation.resume()
                return
            }
            creditWaiters.append(continuation)
            creditLock.unlock()
        }
        deadline.cancel()
    }

    /// Wake everything waiting on transmit credit. Idempotent: draining under
    /// the lock means a second call finds an empty list.
    ///
    /// Called from `bleQueue` by the two CoreBluetooth ready callbacks, from
    /// the deadline task, and from teardown — a peer going away must release
    /// its parked senders rather than leaving them to time out one by one.
    func grantSendCredit() {
        creditLock.lock()
        creditGrants &+= 1
        let waiting = creditWaiters
        creditWaiters.removeAll()
        creditLock.unlock()
        for waiter in waiting { waiter.resume() }
    }

    func readIdentity() async throws -> Data {
        guard let peripheral = peripheral, let identityChar = remoteIdentityChar else {
            throw InterfaceError.connectionFailed(underlying: "No identity characteristic (peripheral-side)")
        }

        return try await pendingIdentityRead.wait { peripheral.readValue(for: identityChar) }
    }

    func writeIdentity(_ identity: Data) async throws {
        if let peripheral = peripheral, let rxChar = remoteRxChar {
            peripheral.writeValue(identity, for: rxChar, type: .withResponse)
        } else {
            throw InterfaceError.connectionFailed(underlying: "Cannot write identity (peripheral-side)")
        }
    }

    func readRemoteRssi() async throws -> Int? {
        // Central side only. CoreBluetooth reports RSSI for a peripheral this
        // device connected *to*; for a remote central that connected to us
        // there is no equivalent, so the honest answer is that there is no
        // reading — which the optional can now say.
        guard peripheral != nil, let driver else { return nil }

        // Routed through the driver, which is what the comment that used to sit
        // here said needed doing. `readRSSI()` completes at
        // `peripheral(_:didReadRSSI:error:)` on the driver's delegate, and the
        // driver already had a correct continuation-based `readRssi(address:)`
        // waiting on exactly that. This method ignored it, fired the request
        // and returned a literal 0 — so every caller got a fabricated reading
        // while the working implementation sat unused a few hundred lines away.
        return try await driver.readRssi(address: address)
    }

    func close() {
        lock.lock(); _isClosed = true; _closedAt = Date(); lock.unlock()
        fragmentContinuation?.finish()
    }

    private var _isClosed = false
    private var _closedAt: Date?

    /// When `close()` ran, for the driver's retry back-off.
    var closedAt: Date? { lock.lock(); defer { lock.unlock() }; return _closedAt }

    /// True once `close()` has run. A peripheral-side close can't drop the
    /// remote central, so the driver uses this to start a fresh connection the
    /// next time that central writes, instead of feeding a finished stream.
    var isClosed: Bool { lock.lock(); defer { lock.unlock() }; return _isClosed }

    /// True from the moment the remote's mesh service is reported gone until it
    /// has been found again.
    var isStale: Bool { lock.withLock { _isStale } }

    func writes(to characteristic: CBCharacteristic) -> Bool { remoteRxChar === characteristic }

    func markStale() { lock.withLock { _isStale = true } }

    /// Use the characteristics of a mesh service that was published again.
    func adopt(txCharacteristic: CBCharacteristic, rxCharacteristic: CBCharacteristic, identityCharacteristic: CBCharacteristic) {
        lock.withLock {
            remoteTxChar = txCharacteristic
            _remoteRxChar = rxCharacteristic
            _remoteIdentityChar = identityCharacteristic
            _isStale = false
        }
    }

    // MARK: - Internal Callbacks

    func handleReceivedData(_ data: Data) {
        fragmentContinuation?.yield(data)
    }

    func handleIdentityRead(_ data: Data) {
        identity = data
        pendingIdentityRead.resolve(.success(data))
    }

    func handleIdentityReadError(_ error: Error) {
        pendingIdentityRead.resolve(.failure(error))
    }

    func handleDisconnection() {
        fragmentContinuation?.finish()
        pendingIdentityRead.resolve(.failure(InterfaceError.notConnected))
        // Release anything parked waiting for transmit credit. The peer is
        // gone, so no ready callback is coming for it, and without this each
        // parked fragment sits out its full deadline — up to the whole attempt
        // budget per fragment — on a link that has already ended.
        grantSendCredit()
    }
}

#endif // canImport(CoreBluetooth)
