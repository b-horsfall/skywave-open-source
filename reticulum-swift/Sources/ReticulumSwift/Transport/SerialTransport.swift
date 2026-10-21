// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  SerialTransport.swift
//  ReticulumSwift
//
//  A serial port as a byte transport: an RNode on a USB cable.
//

#if canImport(Darwin)
import Darwin
import Foundation
import OSLog

/// A serial device node (`/dev/cu.usbserial-…`, `/dev/cu.usbmodem…`) as a
/// `Transport`.
///
/// Opened the way the reference opens it (RNS RNodeInterface.py `open_port`):
/// 115200 baud, 8 data bits, no parity, one stop bit unless told otherwise,
/// and no flow control of either kind. The plain serial and KISS interfaces
/// choose their own speed and character format, as `SerialInterface.py` does.
/// Raw in both directions — the KISS framing above this decides what the
/// bytes mean, and a line discipline that rewrote a 0x0D or swallowed a 0x13
/// would corrupt it.
///
/// **Where this works.** Anywhere Darwin hands out serial device nodes, which
/// is macOS and Mac Catalyst. It compiles for iOS too, because the calls are
/// plain POSIX, and there `open` simply fails: iOS has no `/dev/cu.*` for USB
/// adapters. The type is not conditioned out so that one build of the package
/// serves every target.
///
/// **DTR.** Opening the port asserts DTR, as it does for pyserial. Boards with
/// a native USB port treat that as "a host is listening"; boards with a bridge
/// chip and an auto-reset circuit may restart on it. The RNode interface
/// already waits two seconds before it speaks, as the reference does, which
/// covers the restart.
public final class SerialTransport: Transport {

    /// Serial device nodes that could be a radio: every call-out device except
    /// the ones the system itself owns.
    public static func availablePorts() -> [String] {
        let system = ["cu.Bluetooth-Incoming-Port", "cu.debug-console", "cu.wlan-debug"]
        let names = (try? FileManager.default.contentsOfDirectory(atPath: "/dev")) ?? []
        return names
            .filter { $0.hasPrefix("cu.") && !system.contains($0) }
            .sorted()
            .map { "/dev/" + $0 }
    }

    public private(set) var state: TransportState = .disconnected
    public var onStateChange: ((TransportState) -> Void)?
    public var onDataReceived: ((Data) -> Void)?

    public enum Parity: String, Sendable, CaseIterable {
        case none, even, odd
    }

    private let path: String
    private let baudRate: speed_t
    private let dataBits: Int
    private let parity: Parity
    private let stopBits: Int
    private let queue = DispatchQueue(label: "reticulum.serial")
    /// Reads have a queue of their own. A write waiting on a full driver
    /// buffer holds `queue` for up to a second, and a frame read late is a
    /// frame the 100 ms timeout throws away.
    private let readQueue = DispatchQueue(label: "reticulum.serial.read")
    private var descriptor: Int32 = -1
    private var readSource: DispatchSourceRead?
    private let logger = Logger(subsystem: "com.columba.core", category: "SerialTransport")

    /// - Parameters:
    ///   - dataBits: 5 to 8; anything else is treated as 8.
    ///   - stopBits: 1 or 2; anything else is treated as 1.
    public init(path: String, baudRate: Int = 115_200, dataBits: Int = 8,
                parity: Parity = .none, stopBits: Int = 1) {
        self.path = path
        self.baudRate = speed_t(baudRate)
        self.dataBits = dataBits
        self.parity = parity
        self.stopBits = stopBits
    }

    /// The character format as termios flags: size, parity, stop bits.
    static func formatFlags(dataBits: Int, parity: Parity, stopBits: Int) -> tcflag_t {
        var flags: tcflag_t
        switch dataBits {
        case 5: flags = tcflag_t(CS5)
        case 6: flags = tcflag_t(CS6)
        case 7: flags = tcflag_t(CS7)
        default: flags = tcflag_t(CS8)
        }
        switch parity {
        case .none: break
        case .even: flags |= tcflag_t(PARENB)
        case .odd: flags |= tcflag_t(PARENB | PARODD)
        }
        if stopBits == 2 { flags |= tcflag_t(CSTOPB) }
        return flags
    }

    deinit {
        readSource?.cancel()
    }

    public func connect() {
        queue.async { [self] in
            guard descriptor < 0 else { return }
            update(.connecting)

            // Non-blocking for the open itself, so a port whose carrier-detect
            // line is low cannot hang it; reads stay non-blocking because they
            // are driven by the dispatch source.
            let fd = open(path, O_RDWR | O_NOCTTY | O_NONBLOCK)
            guard fd >= 0 else {
                fail("could not open \(path): \(String(cString: strerror(errno)))")
                return
            }

            var settings = termios()
            guard tcgetattr(fd, &settings) == 0 else {
                close(fd)
                fail("\(path) is not a serial port: \(String(cString: strerror(errno)))")
                return
            }
            cfmakeraw(&settings)
            settings.c_cflag &= ~tcflag_t(CSIZE | PARENB | PARODD | CSTOPB | CRTSCTS)
            settings.c_cflag |= tcflag_t(CLOCAL | CREAD)
                | Self.formatFlags(dataBits: dataBits, parity: parity, stopBits: stopBits)
            settings.c_iflag &= ~tcflag_t(IXON | IXOFF | IXANY)
            cfsetspeed(&settings, baudRate)
            guard tcsetattr(fd, TCSANOW, &settings) == 0 else {
                close(fd)
                fail("could not configure \(path): \(String(cString: strerror(errno)))")
                return
            }
            // Whatever the device said before anyone was listening is not part
            // of this session.
            tcflush(fd, TCIOFLUSH)

            descriptor = fd
            let source = DispatchSource.makeReadSource(fileDescriptor: fd, queue: readQueue)
            var failed = false
            source.setEventHandler { [weak self] in
                // A failed read is reported once; the source keeps firing
                // until `queue` gets to cancelling it.
                guard !failed, let self else { return }
                failed = !self.drain(fd)
            }
            source.setCancelHandler { close(fd) }
            readSource = source
            source.resume()

            logger.info("serial port open: \(self.path, privacy: .public)")
            update(.connected)
        }
    }

    public func send(_ data: Data, completion: ((Error?) -> Void)?) {
        queue.async { [self] in
            guard descriptor >= 0, state == .connected else {
                completion?(TransportError.notConnected)
                return
            }
            var offset = 0
            var stalls = 0
            while offset < data.count {
                let written = data.withUnsafeBytes { buffer in
                    write(descriptor, buffer.baseAddress! + offset, data.count - offset)
                }
                if written > 0 {
                    offset += written
                    stalls = 0
                } else if written < 0, errno == EAGAIN || errno == EINTR, stalls < 200 {
                    // The driver's buffer is full. A KISS frame is at most a
                    // few hundred bytes and the port drains at 11 kB/s, so a
                    // short wait is the whole remedy.
                    stalls += 1
                    usleep(5_000)
                } else {
                    let reason = String(cString: strerror(errno))
                    completion?(TransportError.sendFailed(interfaceId: path, underlying: reason))
                    teardown(.failed(TransportError.sendFailed(interfaceId: path, underlying: reason)))
                    return
                }
            }
            completion?(nil)
        }
    }

    public func disconnect() {
        queue.async { [self] in teardown(.disconnected) }
    }

    // MARK: - Private

    /// One read, on `readQueue`. False when the port is gone. Everything
    /// else this class holds belongs to `queue`, so the read uses the
    /// descriptor it was given and the teardown is handed over.
    private func drain(_ fd: Int32) -> Bool {
        var buffer = [UInt8](repeating: 0, count: 4096)
        let count = read(fd, &buffer, buffer.count)
        if count > 0 {
            onDataReceived?(Data(buffer[0 ..< count]))
        } else if count == 0 || (errno != EAGAIN && errno != EINTR) {
            // End of file is the cable coming out: the device node is gone and
            // every read from here on says so.
            let reason = count == 0 ? "the device was unplugged" : String(cString: strerror(errno))
            queue.async { [self] in
                guard descriptor == fd else { return }
                teardown(.failed(TransportError.sendFailed(interfaceId: path, underlying: reason)))
            }
            return false
        }
        return true
    }

    private func fail(_ reason: String) {
        logger.error("serial: \(reason, privacy: .public)")
        update(.failed(TransportError.sendFailed(interfaceId: path, underlying: reason)))
    }

    private func teardown(_ final: TransportState) {
        guard descriptor >= 0 else {
            if state != final, final == .disconnected { update(.disconnected) }
            return
        }
        descriptor = -1
        // Closes the descriptor in its cancel handler.
        readSource?.cancel()
        readSource = nil
        update(final)
    }

    private func update(_ new: TransportState) {
        state = new
        onStateChange?(new)
    }
}
#endif
