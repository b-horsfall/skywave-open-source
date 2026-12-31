// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  SerialInterface.swift
//  ReticulumSwift
//
//  Reticulum over a plain serial port, framed the way SerialInterface.py
//  frames it.
//

import Foundation

/// The receive side of `SerialInterface.py`'s framing, byte for byte.
///
/// A frame is `0x7E`, the packet with `0x7E` and `0x7D` escaped as `0x7D`
/// followed by the byte XOR `0x20`, and `0x7E` again. This follows the
/// reference's read loop rather than a textbook HDLC parser, because the two
/// differ at the edges and the edges are what two implementations disagree
/// on: a closing flag does not open the next frame, bytes past the hardware
/// MTU are dropped rather than failing the frame, and a frame left unfinished
/// for longer than the timeout is discarded.
public struct SerialDeframer: Sendable {
    /// `HW_MTU` in SerialInterface.py.
    public static let hardwareMTU = 564
    /// `self.timeout = 100` (milliseconds) in SerialInterface.py.
    public static let frameTimeout: TimeInterval = 0.1

    private var inFrame = false
    private var escape = false
    private var buffer = Data()
    private var lastRead: TimeInterval = 0

    public init() {}

    /// Feed bytes read at time `now` (any monotonic clock, in seconds).
    /// Returns the packets they completed.
    public mutating func feed(_ bytes: Data, now: TimeInterval) -> [Data] {
        if !buffer.isEmpty, now - lastRead > Self.frameTimeout {
            buffer = Data()
            inFrame = false
            escape = false
        }
        lastRead = now

        var packets: [Data] = []
        for var byte in bytes {
            if inFrame, byte == HDLC.FLAG {
                // A flag straight after a flag leaves the frame open. The
                // reference closes it as an empty frame instead, which after
                // a timed-out frame's late tail leaves it reading every
                // closing flag as an opening one, and losing every packet
                // from then on. Nothing a sender does is read differently.
                if buffer.isEmpty { continue }
                inFrame = false
                packets.append(buffer)
                buffer = Data()
            } else if byte == HDLC.FLAG {
                inFrame = true
                buffer = Data()
            } else if inFrame, buffer.count < Self.hardwareMTU {
                if byte == HDLC.ESC {
                    escape = true
                } else {
                    if escape {
                        if byte == HDLC.FLAG ^ HDLC.ESC_MASK { byte = HDLC.FLAG }
                        if byte == HDLC.ESC ^ HDLC.ESC_MASK { byte = HDLC.ESC }
                        escape = false
                    }
                    buffer.append(byte)
                }
            }
        }
        return packets
    }
}

#if canImport(Darwin)
/// Reticulum over a serial port: the counterpart of `SerialInterface.py`.
///
/// `config.host` is the device node (`/dev/cu.usbserial-0001`) and
/// `config.port` is unused. Works where `SerialTransport` works, which is a
/// Mac.
public actor SerialInterface: @preconcurrency NetworkInterface {

    /// `DEFAULT_IFAC_SIZE` in SerialInterface.py.
    public static let defaultIFACSize = 8
    /// The reference's defaults when a config names none: 9600 8N1.
    public static let defaultSpeed = 9600

    public let id: String
    public let config: InterfaceConfig
    public private(set) var state: InterfaceState = .disconnected
    /// The base MTU: like UDP, the reference never raises a link's MTU here.
    public var hwMtu: Int { 500 }
    public var isLowBandwidth: Bool { true }
    public private(set) var bytesSent: UInt64 = 0
    public private(set) var bytesReceived: UInt64 = 0
    public private(set) var lastErrorDescription: String?

    private var makeTransport: @Sendable () -> any Transport
    private var connection: StreamConnection?
    private var pump: Task<Void, Never>?
    private var deframer = SerialDeframer()
    nonisolated(unsafe) private weak var _delegate: InterfaceDelegate?

    /// - Parameters:
    ///   - config: `type` must be `.serial`; `host` is the device node.
    ///   - speed: baud rate. Also reported as the interface's bitrate, as the
    ///     reference does, when `config.bitrate` is zero.
    public init(config: InterfaceConfig, speed: Int = SerialInterface.defaultSpeed, dataBits: Int = 8,
                parity: SerialTransport.Parity = .none, stopBits: Int = 1) throws {
        guard config.type == .serial else {
            throw InterfaceError.invalidConfig(reason: "SerialInterface requires config type .serial, got \(config.type)")
        }
        guard !config.host.isEmpty else {
            throw InterfaceError.invalidConfig(reason: "no port specified for serial interface")
        }
        guard speed > 0, (5 ... 8).contains(dataBits), (1 ... 2).contains(stopBits) else {
            throw InterfaceError.invalidConfig(reason: "unsupported serial settings: \(speed) baud, \(dataBits) data bits, \(stopBits) stop bits")
        }
        self.id = config.id
        self.config = config
        let path = config.host
        self.makeTransport = {
            SerialTransport(path: path, baudRate: speed, dataBits: dataBits, parity: parity, stopBits: stopBits)
        }
    }

    public func setDelegate(_ delegate: InterfaceDelegate) async {
        _delegate = delegate
    }

    /// For tests: stand another byte transport in for the serial port.
    func _setTransportForTesting(_ make: @escaping @Sendable () -> any Transport) {
        makeTransport = make
    }

    public func connect() async throws {
        guard connection == nil else { return }
        setState(.connecting)
        let connection = StreamConnection(make: makeTransport)
        // Recorded before the first suspension: a second connect() arriving
        // while the port opens returns at the guard above instead of opening
        // the port again and splitting its bytes between two readers.
        self.connection = connection
        do {
            try await connection.open()
        } catch {
            // Unless disconnect() got here first, in which case it has
            // already said so.
            guard self.connection === connection else { throw error }
            self.connection = nil
            lastErrorDescription = (error as? InterfaceError).flatMap {
                if case .connectionFailed(let reason) = $0 { return reason } else { return nil }
            }
            setState(.disconnected)
            throw error
        }
        guard self.connection === connection else {
            await connection.close()
            throw InterfaceError.notConnected
        }
        pump = Task { [weak self] in
            for await event in connection.events {
                await self?.handle(event, from: connection)
            }
        }
        // The reference waits half a second after opening before it reads or
        // calls the interface online.
        try? await Task.sleep(for: .milliseconds(500))
        // Disconnected, or the port lost, while waiting: not online.
        guard self.connection === connection, state == .connecting else { return }
        lastErrorDescription = nil
        setState(.connected)
    }

    public func disconnect() async {
        pump?.cancel()
        pump = nil
        await connection?.close()
        connection = nil
        setState(.disconnected)
    }

    public func send(_ data: Data) async throws {
        guard state == .connected, let connection else { throw InterfaceError.notConnected }
        try await connection.write(HDLC.frame(data))
        bytesSent += UInt64(data.count)
    }

    // MARK: - Private

    private func handle(_ event: StreamConnection.Event, from source: StreamConnection) async {
        guard source === connection else { return }
        switch event {
        case .bytes(let bytes, let at):
            for packet in deframer.feed(bytes, now: at) {
                bytesReceived += UInt64(packet.count)
                _delegate?.interface(id: id, didReceivePacket: packet)
            }
        case .down(let reason):
            lastErrorDescription = reason
            setState(.reconnecting(attempt: 1))
        case .up:
            deframer = SerialDeframer()
            try? await Task.sleep(for: .milliseconds(500))
            guard source === connection else { return }
            lastErrorDescription = nil
            setState(.connected)
        }
    }

    private func setState(_ new: InterfaceState) {
        guard state != new else { return }
        state = new
        _delegate?.interface(id: id, didChangeState: new)
    }
}
#endif
