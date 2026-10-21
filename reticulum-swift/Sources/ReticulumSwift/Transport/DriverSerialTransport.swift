// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  DriverSerialTransport.swift
//  ReticulumSwift
//
//  An RNode on a USB cable, on a system that has no serial ports: the bytes
//  go through Skywave's own DriverKit driver instead of a device node.
//

// Not `#if canImport(IOKit)`: the iOS SDK has IOKit's headers but no module
// for them, so that condition is false on exactly the platform this is for.
// The IOKit calls live in the CDriverSerial C target, which builds wherever
// the headers exist; iOS (device, simulator, Catalyst) and macOS are those.
#if os(iOS) || os(macOS)
import CDriverSerial
import Foundation
import OSLog

/// The serial driver extension's user client as a `Transport`.
///
/// iPadOS hands out no `/dev/cu.*` nodes, so `SerialTransport` cannot reach a
/// radio there. An M-series iPad can instead load a DriverKit driver shipped
/// inside the app (sources in `SkywaveSerialDriver/` at the repository root).
/// That driver claims the radio's USB serial interface and offers a byte pipe;
/// this is the app's end of the pipe.
///
/// The line settings are the driver's business and are fixed there to what the
/// reference uses (RNS RNodeInterface.py `open_port`): 115200 8N1, no flow
/// control, DTR and RTS raised when the pipe opens and dropped when it closes.
///
/// **Where this works.** Only where the driver is installed, switched on and
/// matched to a plugged-in radio. Everywhere else — iPhone, the Simulator, a
/// Mac, an iPad whose driver is switched off — there is no service to open and
/// `connect()` fails at once with a reason.
///
/// **Not wired in.** Nothing constructs this yet. `path` is the seam: a
/// `.rnodeSerial` interface whose path is `DriverSerialTransport.path` is
/// meant to get this transport instead of `SerialTransport`.
public final class DriverSerialTransport: Transport {

    /// The stand-in device path for "the radio on the USB driver". Its last
    /// component is what the interface is called on screen.
    public static let path = "/driverkit/USB-C"

    /// Whether the driver is running, which it only is while a radio is
    /// plugged in and the driver is switched on in Settings.
    public static var isRadioAttached: Bool { DriverSerialIsPresent() }

    public private(set) var state: TransportState = .disconnected
    public var onStateChange: ((TransportState) -> Void)?
    public var onDataReceived: ((Data) -> Void)?

    private let queue = DispatchQueue(label: "reticulum.driverserial")
    private var port: OpaquePointer?
    /// What the C callbacks hold instead of `self`, so that a callback racing
    /// this object's deallocation finds nothing rather than a dead pointer.
    /// One per open port, retained once more on the port's behalf, so it also
    /// says which port an event came from.
    private var back: Back?
    private let logger = Logger(subsystem: "com.columba.core", category: "DriverSerialTransport")

    private final class Back {
        weak var transport: DriverSerialTransport?
        let queue: DispatchQueue
        init(_ transport: DriverSerialTransport) {
            self.transport = transport
            queue = transport.queue
        }
    }

    public init() {}

    deinit {
        // The port must be closed on the queue its callbacks run on, and
        // `self` is not available there any more.
        if let port, let back {
            queue.async {
                DriverSerialClose(port)
                Unmanaged.passUnretained(back).release()
            }
        }
    }

    public func connect() {
        queue.async { [self] in
            guard port == nil else { return }
            update(.connecting)

            let back = Back(self)
            var opened: OpaquePointer?
            let result = DriverSerialOpen(queue, { context, event in
                // Hop off the notification port's own callback before doing
                // anything: handling an event can close the port, and that
                // must not happen underneath the callback delivering it.
                let back = Unmanaged<Back>.fromOpaque(context!).takeUnretainedValue()
                back.queue.async { back.transport?.handle(event, from: back) }
            }, Unmanaged.passRetained(back).toOpaque(), &opened)

            guard result == KERN_SUCCESS, let opened else {
                Unmanaged.passUnretained(back).release()
                let reason = result == kDriverSerialNoDevice
                    ? "no radio on the USB driver: check the cable, and that the driver is switched on in Settings"
                    : "could not open the USB driver: \(Self.describe(result))"
                logger.error("driver serial: \(reason, privacy: .public)")
                update(.failed(TransportError.sendFailed(interfaceId: Self.path, underlying: reason)))
                return
            }
            port = opened
            self.back = back
            logger.info("driver serial port open")
            update(.connected)
        }
    }

    public func send(_ data: Data, completion: ((Error?) -> Void)?) {
        queue.async { [self] in
            guard let port, state == .connected else {
                completion?(TransportError.notConnected)
                return
            }
            for chunk in Self.chunks(of: data) {
                let result = chunk.withUnsafeBytes { DriverSerialWrite(port, $0.baseAddress, $0.count) }
                guard result == KERN_SUCCESS else {
                    let error = TransportError.sendFailed(interfaceId: Self.path, underlying: Self.describe(result))
                    completion?(error)
                    teardown(.failed(error))
                    return
                }
            }
            completion?(nil)
        }
    }

    public func disconnect() {
        queue.async { [self] in teardown(.disconnected) }
    }

    // MARK: - Internal

    /// A payload cut into pieces one write call can carry. Empty in, nothing
    /// out: the driver rejects a zero-length write.
    static func chunks(of data: Data, size: Int = Int(kDriverSerialMaxTransfer)) -> [Data] {
        stride(from: data.startIndex, to: data.endIndex, by: size).map {
            data[$0 ..< min($0 + size, data.endIndex)]
        }
    }

    // MARK: - Private

    private func handle(_ event: DriverSerialEvent, from source: Back) {
        // An event that was already queued when its port closed is not about
        // whichever port is open now.
        guard let port, source === back else { return }
        guard event == DriverSerialEventReadable else {
            teardown(.failed(TransportError.sendFailed(interfaceId: Self.path, underlying: "the device was unplugged")))
            return
        }
        // Until empty, not once: the driver sends one notification per USB
        // packet and may drop one when this queue is behind, so each must
        // take everything there is.
        var buffer = [UInt8](repeating: 0, count: Int(kDriverSerialMaxTransfer))
        while true {
            var count = buffer.count
            let result = DriverSerialRead(port, &buffer, &count)
            guard result == KERN_SUCCESS else {
                teardown(.failed(TransportError.sendFailed(interfaceId: Self.path, underlying: Self.describe(result))))
                return
            }
            guard count > 0 else { return }
            onDataReceived?(Data(buffer[0 ..< count]))
        }
    }

    private func teardown(_ final: TransportState) {
        guard let port else {
            if state != final, final == .disconnected { update(.disconnected) }
            return
        }
        self.port = nil
        DriverSerialClose(port)
        if let back { Unmanaged.passUnretained(back).release() }
        back = nil
        update(final)
    }

    private func update(_ new: TransportState) {
        state = new
        onStateChange?(new)
    }

    private static func describe(_ result: kern_return_t) -> String {
        String(cString: mach_error_string(result)) + String(format: " (0x%08x)", UInt32(bitPattern: result))
    }
}
#endif
