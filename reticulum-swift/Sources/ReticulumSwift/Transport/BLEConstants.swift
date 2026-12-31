// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  BLEConstants.swift
//  ReticulumSwift
//
//  Nordic UART Service (NUS) UUIDs and BLE configuration constants
//  for RNode device communication via Bluetooth Low Energy.
//

import Foundation

#if canImport(UIKit) && !os(watchOS)
import UIKit
#endif

// MARK: - BLE Constants

/// Constants for Bluetooth Low Energy communication with RNode devices.
///
/// RNode devices expose the Nordic UART Service (NUS) for serial-like
/// communication over BLE. The NUS service provides two characteristics:
/// - TX (RNode -> iOS): notifications for receiving data
/// - RX (iOS -> RNode): write-without-response for sending data
public enum BLEConstants {

    // MARK: - Nordic UART Service UUIDs

    /// Nordic UART Service UUID.
    ///
    /// RNode devices advertise this service UUID, enabling discovery
    /// via filtered scanning.
    public static let NUS_SERVICE_UUID = "6E400001-B5A3-F393-E0A9-E50E24DCCA9E"

    /// Nordic UART Service TX characteristic UUID.
    ///
    /// RNode -> iOS (notifications enabled).
    /// Used for receiving data from the RNode device.
    public static let NUS_TX_CHAR_UUID = "6E400003-B5A3-F393-E0A9-E50E24DCCA9E"

    /// Nordic UART Service RX characteristic UUID.
    ///
    /// iOS -> RNode (write without response).
    /// Used for sending data to the RNode device.
    public static let NUS_RX_CHAR_UUID = "6E400002-B5A3-F393-E0A9-E50E24DCCA9E"

    // MARK: - Configuration

    /// Default MTU floor for safe data chunking.
    ///
    /// iOS 16+ dynamically negotiates MTU, but we use a safe floor
    /// of 20 bytes (BLE 4.0 minimum) to handle degraded connections.
    /// Actual MTU is queried via `maximumWriteValueLength(for:)`.
    public static let DEFAULT_MTU = 20

    /// CoreBluetooth state preservation identifier.
    ///
    /// Enables background BLE persistence when the app is backgrounded.
    /// System can wake the app when peripheral connects/disconnects.
    public static let RESTORE_IDENTIFIER_KEY = "com.columba.ble.central"

    /// Connection timeout in seconds.
    ///
    /// If a peripheral is not discovered or does not connect within
    /// this timeout, the connection attempt fails.
    public static let CONNECTION_TIMEOUT: TimeInterval = 15.0

    /// Budget for everything after `didConnect`: service discovery,
    /// characteristic discovery, and — on a device that needs it — the iOS
    /// pairing dialog.
    ///
    /// Much longer than `CONNECTION_TIMEOUT` because a person is in the loop.
    /// The pairing prompt is raised during discovery on an encrypted
    /// characteristic, so anyone who does not reach their phone within the
    /// connect budget had the connection cancelled out from under them
    /// mid-pairing — which reads as "it won't let me pair".
    public static let DISCOVERY_TIMEOUT: TimeInterval = 90.0

    /// Budget for Bluetooth itself becoming usable, when `connect()` is called
    /// before the central manager reaches `.poweredOn`.
    ///
    /// Longer than `CONNECTION_TIMEOUT` because nothing is being waited *for*
    /// here except the system stack: a cold launch settles in well under a
    /// second, and the cases that take longer — the stack resetting, Bluetooth
    /// switched off and back on — are not failures of the radio.
    ///
    /// It exists at all because `.connecting` is otherwise absorbing on that
    /// path. A field log shows a foreground launch sitting in `connecting` for
    /// five and a half minutes with no timeout and no state change of any kind,
    /// until the log simply ended: the deferred branch published `.connecting`
    /// and returned without arming anything, and nothing else could leave it.
    public static let BLUETOOTH_READY_TIMEOUT: TimeInterval = 60.0
}

// MARK: - BLE Error

/// Errors specific to BLE transport operations.
public enum BLEError: Error, Sendable, Equatable {

    /// Bluetooth is not in `.poweredOn` state.
    ///
    /// Common causes: Bluetooth disabled, airplane mode, hardware issue.
    case bluetoothNotReady

    /// User denied Bluetooth permission.
    ///
    /// App cannot scan for or connect to peripherals without authorization.
    case bluetoothUnauthorized

    /// Device does not support Bluetooth Low Energy.
    ///
    /// Rare on modern iOS devices (BLE available since iPhone 4S).
    case bluetoothUnsupported

    /// Connection attempt timed out.
    ///
    /// The scan ran for its full budget without the target ever being
    /// discovered. Distinct from `peripheralConnectTimedOut`, which is the
    /// other half of what this case used to cover — see there for why the two
    /// are worth telling apart.
    case connectionTimedOut

    /// The radio was discovered, but the connection never completed.
    ///
    /// Separate from `connectionTimedOut` because the two ask for different
    /// things. "Never saw the radio" is a question about the scan — is it on,
    /// is it in range, is this app allowed to scan the way it is scanning.
    /// "Saw it and the link never came up" is a question about the radio or the
    /// bond. One 15 s budget covering both, reported with one message, made
    /// three hours of field log unable to say which had happened.
    case peripheralConnectTimedOut

    /// The remembered peripheral was asked for and never answered.
    ///
    /// Not `peripheralConnectTimedOut`, and the difference is the whole point
    /// of having both. `retrievePeripherals(withIdentifiers:)` hands back a
    /// peripheral iOS *remembers* — it proves nothing about whether that radio
    /// is powered, in range, or on air, and no scan ran to find out. Reporting
    /// the scan-free route as "found the RNode" would send a reader hunting a
    /// pairing fault for a radio that was simply switched off, which is the
    /// commonest reason this fires.
    case rememberedPeripheralUnreachable

    /// Bluetooth never reached `.poweredOn` while a connection was wanted.
    ///
    /// Not the same as `bluetoothNotReady`, which reports a state the system
    /// told us about. This one is the absence of any such report: the deferred
    /// connect was parked waiting for a `.poweredOn` callback that did not
    /// arrive inside `BLUETOOTH_READY_TIMEOUT`.
    case bluetoothReadyTimedOut

    /// No RNode peripheral found during scan.
    ///
    /// Either no RNode is in range or the device is not advertising NUS.
    case peripheralNotFound

    /// Nordic UART Service not found on peripheral.
    ///
    /// Peripheral does not expose the expected NUS service UUID.
    case serviceDiscoveryFailed

    /// TX or RX characteristic not found on NUS service.
    ///
    /// Service exists but is missing required characteristics.
    case characteristicDiscoveryFailed

    /// Write buffer is full (canSendWriteWithoutResponse returned false).
    ///
    /// System cannot accept more writes until buffer drains.
    case bufferFull

    /// Attempted to send data while disconnected.
    ///
    /// Call `connect()` before sending data.
    case notConnected

    /// iOS holds a bond the peripheral no longer has.
    ///
    /// `CBError.peerRemovedPairingInformation` (code 14). RNode firmware drops
    /// its bonding table on reflash and on factory reset, while iOS keeps its
    /// half indefinitely — so the two disagree and every connect attempt fails
    /// identically. Nothing in the app can clear the iOS side; only the user
    /// can, in Settings › Bluetooth › the device › Forget This Device.
    ///
    /// Distinct from `connectionTimedOut` precisely because it is *permanent*:
    /// the reconnect backoff is skipped for this one, since retrying a stale
    /// bond fails the same way forever.
    case pairingRemoved

    /// The link came up and encryption did not start in time.
    ///
    /// `CBError.encryptionTimedOut`. Unlike `pairingRemoved` this says nothing
    /// about whether the two ends still share a bond: iOS has its key and
    /// tried to use it, and the radio did not answer — which a weak link or a
    /// radio busy with something else produces as readily as a lost bond
    /// does. It was treated as `pairingRemoved` from 28 Aug 2026, which parked
    /// the radio until the app next came to the foreground on what may have
    /// been one missed exchange. It is retried now, and only becomes a pairing
    /// failure when it keeps happening — see
    /// `RNodeInterface.encryptionTimeoutRetries`.
    case encryptionTimedOut
}

// MARK: - LocalizedError

extension BLEError: LocalizedError {
    public var errorDescription: String? {
        switch self {
        case .pairingRemoved:
            // Every clause of this is load-bearing, because it is the entire
            // fix and the app cannot perform any of it.
            //
            // It has to say what happened, or the instruction reads as
            // superstition: the radio forgot this phone, iOS did not, and a
            // user who does not know that will keep tapping a Connect button
            // that can only fail. It has to name the exact taps, because
            // "Forget This Device" is three levels down behind an ⓘ most people
            // have never pressed.
            //
            // AND IT HAS TO NAME THE BUTTON HOLD, which is the step that makes
            // the difference between this instruction working and wasting the
            // reader's afternoon. An RNode refuses every pairing request unless
            // it is inside a 35-second window, and that window opens exactly two
            // ways: a physical button hold between 5 and 10 seconds, or a KISS
            // command down a link that already works — which is precisely what
            // is unavailable here. RNode_Firmware.ino:1822 is the hold;
            // Bluetooth.h:274-282 is `bt_security_request_callback` returning
            // false whenever `bt_allow_pairing` is clear; Bluetooth.h:44 is the
            // 35 000 ms timeout. So an earlier draft of this sentence that
            // ended "then pair it again from Skywave" sent people to a pairing
            // attempt the radio was always going to reject, and left them
            // concluding the app was broken. Do not shorten it back.
            //
            // No error code and no jargon. "CBError 14" is the one thing in
            // this sentence that a person cannot act on, and "bond" is a word
            // this failure has no business teaching anyone.
            return "The radio has forgotten this phone, but iOS still thinks they're paired. "
                + "Open Settings › Bluetooth, tap the ⓘ next to the radio and choose Forget This Device. "
                + "Then hold the button on the radio for about 5 seconds to let it accept a new pairing, "
                + "and connect again from Hail within 30 seconds."
        case .encryptionTimedOut:
            return "The radio didn't finish securing the connection. Hail will try again."
        case .bluetoothNotReady:
            return "Bluetooth is off. Turn it on in Control Center."
        case .bluetoothUnauthorized:
            return "Hail isn't allowed to use Bluetooth. You can allow it in iOS Settings › Hail."
        case .bluetoothUnsupported:
            return "Bluetooth Low Energy is not supported on this device"
        case .connectionTimedOut:
            // Plain words with a next step, because this is shown as is on
            // Connections and in Traffic (Hail #141). The timeout is in the log.
            return "Radio not found. Turn it on, or bring it closer."
        case .peripheralConnectTimedOut:
            return "Found the radio, but it didn't finish connecting. Hail will try again."
        case .rememberedPeripheralUnreachable:
            return "Radio didn't answer. Turn it on, or bring it closer."
        case .bluetoothReadyTimedOut:
            return "Bluetooth didn't start. Check that Bluetooth is on in Control Center."
        case .peripheralNotFound:
            return "Radio not found. Turn it on, or bring it closer."
        case .serviceDiscoveryFailed:
            return "Nordic UART Service not found on peripheral"
        case .characteristicDiscoveryFailed:
            return "TX or RX characteristic not found on NUS service"
        case .bufferFull:
            return "BLE write buffer full (wait for buffer to drain)"
        case .notConnected:
            return "BLE transport is not connected"
        }
    }
}

// MARK: - Application State

/// Whether the host app is currently backgrounded, readable from any thread.
///
/// Exists because the background scan rule is an *application state* rule, and
/// the layer that has to obey it is a serial Bluetooth queue with no view of
/// the app. `scanForPeripheralsWithServices:options:` is documented plainly:
/// an app with the `bluetooth-central` background mode may scan while
/// backgrounded, "with two caveats: the scan must specify one or more service
/// types in serviceUUIDs, and the CBCentralManagerScanOptionAllowDuplicatesKey
/// scan option will be ignored."
///
/// An unfiltered background scan therefore discovers nothing at all. That is
/// what three hours of field log show: 72 consecutive `no RNode found within
/// 15.0s` failures, zero discoveries, against a radio that was powered on and
/// five feet away — while the BLE mesh in the same process, on the same radio,
/// stayed connected throughout on a service-filtered scan.
///
/// Read from the Bluetooth queue, so it cannot be
/// `UIApplication.shared.applicationState`: that is main-actor only, and
/// hopping to the main queue from inside the Bluetooth queue on the connect
/// path is precisely what must not happen here. A flag kept current by the two
/// lifecycle notifications costs a lock to read and cannot deadlock.
///
/// Defaults to *foreground*, so a host that never sets it up — a test, a
/// command-line tool, a platform without UIKit — keeps exactly today's
/// unfiltered scan rather than inheriting a filter nobody asked for.
public enum BLEApplicationState {

    private static let lock = NSLock()

    /// Guarded by `lock`. `nonisolated(unsafe)` says so to the checker, which
    /// cannot see a lock.
    nonisolated(unsafe) private static var backgrounded = false
    nonisolated(unsafe) private static var observing = false

    /// True when the app is in the background.
    public static var isBackgrounded: Bool {
        beginObservingIfNeeded()
        return lock.withLock { backgrounded }
    }

    /// Set the cached value directly.
    ///
    /// For hosts that are not UIKit apps, and for tests that need the
    /// background scan path without a device that can be backgrounded.
    public static func setBackgrounded(_ value: Bool) {
        lock.withLock { backgrounded = value }
    }

    /// Register the lifecycle observers once, on first ask.
    ///
    /// Lazy rather than at launch because this module has no launch: it is a
    /// library, and requiring the host to call a setup function is a
    /// requirement that gets forgotten in exactly the build where it matters.
    private static func beginObservingIfNeeded() {
        #if canImport(UIKit) && !os(watchOS)
        let isFirstCall: Bool = lock.withLock {
            if observing { return false }
            observing = true
            return true
        }
        guard isFirstCall else { return }

        let center = NotificationCenter.default
        center.addObserver(forName: UIApplication.didEnterBackgroundNotification,
                           object: nil, queue: .main) { _ in setBackgrounded(true) }
        center.addObserver(forName: UIApplication.willEnterForegroundNotification,
                           object: nil, queue: .main) { _ in setBackgrounded(false) }

        // Seed from the real state, because those notifications report only
        // *transitions*. The launch that matters most makes none: a process iOS
        // relaunched straight into the background for a Bluetooth event has
        // never been in the foreground, so without this seed its first scan
        // would be the unfiltered one that returns nothing.
        Task { @MainActor in
            setBackgrounded(UIApplication.shared.applicationState == .background)
        }
        #endif
    }
}
