// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  UDPInterface.swift
//  ReticulumSwift
//
//  Reticulum over UDP datagrams: one packet per datagram, no framing.
//

#if canImport(Darwin)
import Darwin
import Foundation
import os

/// Reticulum packets as UDP datagrams, the counterpart of the reference's
/// `UDPInterface.py`.
///
/// One socket listens on `listenAddress:listenPort`; every packet goes out as
/// one datagram to `config.host:config.port`, which is usually a broadcast
/// address. There is no framing and no connection: a datagram *is* a packet.
///
/// **BSD sockets, not Network.framework.** Apple's TN3151 says of Network
/// framework that "it does not support UDP broadcast. If you need something
/// that's not supported by Network framework, use BSD Sockets." Broadcast is
/// the ordinary way this interface is configured, so sockets it is.
///
/// **iPhone and iPad.** Sending to or receiving from a broadcast address
/// there needs the `com.apple.developer.networking.multicast` entitlement.
/// Without it, point `config.host` at one device's own address instead.
///
/// IPv4 only, as the reference is (`AF_INET`).
public actor UDPInterface: @preconcurrency NetworkInterface {

    /// The largest datagram the reference accepts (`HW_MTU`), before any
    /// access code bytes.
    public static let maxDatagram = 1064
    /// `DEFAULT_IFAC_SIZE` in UDPInterface.py.
    public static let defaultIFACSize = 16
    /// `BITRATE_GUESS` in UDPInterface.py.
    public static let bitrateGuess = 10_000_000

    public let id: String
    public let config: InterfaceConfig
    public private(set) var state: InterfaceState = .disconnected
    /// 500, not 1064. The reference never raises a link's MTU over UDP: it
    /// has neither `AUTOCONFIGURE_MTU` nor `FIXED_MTU`, so
    /// `next_hop_interface_hw_mtu` returns nothing for it. This port signals
    /// whatever `hwMtu` says, so it says the base MTU.
    public var hwMtu: Int { 500 }
    public private(set) var bytesSent: UInt64 = 0
    public private(set) var bytesReceived: UInt64 = 0
    public private(set) var lastErrorDescription: String?

    private let listenAddress: in_addr
    private let listenPort: UInt16
    private let forward: sockaddr_in
    private var sendSocket: Int32 = -1
    /// The sending socket's port, which is how an echo of this interface's
    /// own broadcast is recognised. Written here, read on the receive queue.
    private let ownPort = OSAllocatedUnfairLock(initialState: in_port_t(0))
    private var readSource: DispatchSourceRead?
    /// Signalled once the listening socket's descriptor is really closed.
    private var listenerClosed: DispatchSemaphore?
    private let retryEvery: Duration
    private var retry: Task<Void, Never>?
    private let queue = DispatchQueue(label: "reticulum.udp")
    nonisolated(unsafe) private weak var _delegate: InterfaceDelegate?

    /// A dotted IPv4 address, or nil. The one rule for what this interface
    /// accepts as an address, shared with whatever validates a form.
    public static func ipv4(_ text: String) -> in_addr? {
        var address = in_addr()
        return inet_pton(AF_INET, text, &address) == 1 ? address : nil
    }

    /// - Parameters:
    ///   - config: `type` must be `.udp`; `host` and `port` are where packets
    ///     are sent (`forward_ip`, `forward_port`).
    ///   - listenAddress: `listen_ip`. All addresses by default, which is what
    ///     hears a broadcast.
    ///   - listenPort: `listen_port`.
    ///   - retryEvery: how often sockets that could not be reopened are tried
    ///     again. Five seconds is what a lost serial port gets.
    public init(config: InterfaceConfig, listenAddress: String = "0.0.0.0", listenPort: UInt16,
                retryEvery: Duration = .seconds(5)) throws {
        guard config.type == .udp else {
            throw InterfaceError.invalidConfig(reason: "UDPInterface requires config type .udp, got \(config.type)")
        }
        guard let forwardAddress = Self.ipv4(config.host) else {
            throw InterfaceError.invalidConfig(reason: "\"\(config.host)\" is not an IPv4 address")
        }
        guard let listen = Self.ipv4(listenAddress) else {
            throw InterfaceError.invalidConfig(reason: "\"\(listenAddress)\" is not an IPv4 address")
        }
        guard config.port != 0, listenPort != 0 else {
            throw InterfaceError.invalidConfig(reason: "a UDP port must be between 1 and 65535")
        }
        self.id = config.id
        self.config = config
        self.listenAddress = listen
        self.listenPort = listenPort
        self.retryEvery = retryEvery
        self.forward = Self.socketAddress(forwardAddress, port: config.port)
    }

    public func setDelegate(_ delegate: InterfaceDelegate) async {
        _delegate = delegate
    }

    public func connect() async throws {
        guard state != .connected else { return }
        retry?.cancel()
        retry = nil
        setState(.connecting)
        do {
            try open()
            lastErrorDescription = nil
            setState(.connected)
        } catch {
            close()
            lastErrorDescription = (error as? InterfaceError)?.errorDescription
            setState(.disconnected)
            throw error
        }
    }

    public func disconnect() async {
        retry?.cancel()
        retry = nil
        close()
        setState(.disconnected)
    }

    public func send(_ data: Data) async throws {
        guard state == .connected else { throw InterfaceError.notConnected }
        if let reason = transmit(data) {
            // iOS takes a suspended app's sockets away, and the first sign is
            // a send that fails. Open a fresh sending socket and try once
            // more before calling it a failure. The listening socket is left
            // alone: if it was taken too, its own read says so.
            closeSender()
            do { try openSender() } catch {
                dropped(reason)
                throw InterfaceError.sendFailed(underlying: reason)
            }
            if let again = transmit(data) {
                lastErrorDescription = again
                throw InterfaceError.sendFailed(underlying: again)
            }
        }
        lastErrorDescription = nil
        bytesSent += UInt64(data.count)
    }

    // MARK: - Private

    private static func socketAddress(_ address: in_addr, port: UInt16) -> sockaddr_in {
        var result = sockaddr_in()
        result.sin_len = UInt8(MemoryLayout<sockaddr_in>.size)
        result.sin_family = sa_family_t(AF_INET)
        result.sin_port = port.bigEndian
        result.sin_addr = address
        return result
    }

    private static func reason() -> String { String(cString: strerror(errno)) }

    /// One datagram to the forward address. Returns why it failed, or nil.
    private func transmit(_ data: Data) -> String? {
        var destination = forward
        let sent = data.withUnsafeBytes { bytes in
            withUnsafePointer(to: &destination) {
                $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                    sendto(sendSocket, bytes.baseAddress, bytes.count, 0, $0, socklen_t(MemoryLayout<sockaddr_in>.size))
                }
            }
        }
        return sent == data.count ? nil : Self.reason()
    }

    private func open() throws {
        // Sending socket first, so its port is known before anything arrives.
        try openSender()
        do { try openListener() } catch {
            closeSender()
            throw error
        }
    }

    private func openSender() throws {
        let out = socket(AF_INET, SOCK_DGRAM, 0)
        guard out >= 0 else { throw InterfaceError.connectionFailed(underlying: Self.reason()) }
        var yes: Int32 = 1
        setsockopt(out, SOL_SOCKET, SO_BROADCAST, &yes, socklen_t(MemoryLayout<Int32>.size))
        var any = Self.socketAddress(in_addr(s_addr: INADDR_ANY), port: 0)
        var length = socklen_t(MemoryLayout<sockaddr_in>.size)
        let named = withUnsafeMutablePointer(to: &any) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                bind(out, $0, length) == 0 && getsockname(out, $0, &length) == 0
            }
        }
        guard named else {
            let why = Self.reason()
            Darwin.close(out)
            throw InterfaceError.connectionFailed(underlying: why)
        }
        sendSocket = out
        let port = any.sin_port
        ownPort.withLock { $0 = port }
    }

    private func openListener() throws {
        let input = socket(AF_INET, SOCK_DGRAM, 0)
        guard input >= 0 else { throw InterfaceError.connectionFailed(underlying: Self.reason()) }
        _ = fcntl(input, F_SETFL, fcntl(input, F_GETFL) | O_NONBLOCK)
        var local = Self.socketAddress(listenAddress, port: listenPort)
        let bound = withUnsafePointer(to: &local) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                bind(input, $0, socklen_t(MemoryLayout<sockaddr_in>.size))
            }
        }
        guard bound == 0 else {
            let why = errno == EADDRINUSE
                ? "port \(listenPort) is already in use on this device"
                : Self.reason()
            Darwin.close(input)
            throw InterfaceError.connectionFailed(underlying: why)
        }

        // A broadcast comes back to its sender. The reference lets its packet
        // hash list drop those; here they stop at the socket, recognised by
        // the sending socket's port on one of this device's own addresses.
        // ponytail: addresses are read once per open; after a network change
        // an echo gets through to the transport's duplicate filter instead.
        let own = Self.localAddresses()
        let limit = Self.maxDatagram + config.ifacSize
        let ownPort = self.ownPort

        let source = DispatchSource.makeReadSource(fileDescriptor: input, queue: queue)
        source.setEventHandler { [weak self] in
            var buffer = [UInt8](repeating: 0, count: 65_536)
            while true {
                var from = sockaddr_in()
                var fromLength = socklen_t(MemoryLayout<sockaddr_in>.size)
                let count = withUnsafeMutablePointer(to: &from) {
                    $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                        recvfrom(input, &buffer, buffer.count, 0, $0, &fromLength)
                    }
                }
                if count < 0 {
                    if errno != EAGAIN && errno != EINTR {
                        let why = Self.reason()
                        Task { [weak self] in await self?.receiveFailed(why) }
                    }
                    return
                }
                if from.sin_port == ownPort.withLock({ $0 }) && own.contains(from.sin_addr.s_addr) { continue }
                // The reference drops an empty datagram and one over HW_MTU.
                guard count > 0, count <= limit else { continue }
                let packet = Data(buffer[0 ..< count])
                Task { [weak self] in await self?.received(packet) }
            }
        }
        let closed = DispatchSemaphore(value: 0)
        source.setCancelHandler {
            Darwin.close(input)
            closed.signal()
        }
        readSource = source
        listenerClosed = closed
        source.resume()
    }

    private func close() {
        closeListener()
        closeSender()
    }

    private func closeSender() {
        if sendSocket >= 0 { Darwin.close(sendSocket) }
        sendSocket = -1
    }

    private func closeListener() {
        readSource?.cancel()
        // The descriptor is closed on the source's queue, a moment after the
        // cancel. Until then the port is still bound, and binding it again
        // straight away fails with "address in use".
        _ = listenerClosed?.wait(timeout: .now() + 1)
        readSource = nil
        listenerClosed = nil
    }

    private func received(_ packet: Data) {
        bytesReceived += UInt64(packet.count)
        _delegate?.interface(id: id, didReceivePacket: packet)
    }

    func receiveFailed(_ reason: String) {
        guard state == .connected else { return }
        closeListener()
        do { try openListener() } catch { dropped(reason) }
    }

    /// The sockets could not be reopened. Try again every few seconds until
    /// they can be or the interface is disconnected, as a lost serial port is
    /// retried, rather than stay down until someone toggles the connection.
    func dropped(_ reason: String) {
        close()
        lastErrorDescription = reason
        setState(.reconnecting(attempt: 1))
        retry?.cancel()
        retry = Task { [weak self, retryEvery] in
            while !Task.isCancelled {
                try? await Task.sleep(for: retryEvery)
                guard !Task.isCancelled, let self else { return }
                if await self.reopened() { return }
            }
        }
    }

    /// One retry. True when there is nothing left to retry.
    private func reopened() -> Bool {
        guard case .reconnecting = state else { return true }
        do { try open() } catch { return false }
        retry = nil
        lastErrorDescription = nil
        setState(.connected)
        return true
    }

    private func setState(_ new: InterfaceState) {
        guard state != new else { return }
        state = new
        _delegate?.interface(id: id, didChangeState: new)
    }

    /// Every IPv4 address this device answers to, loopback included.
    private static func localAddresses() -> Set<in_addr_t> {
        var result: Set<in_addr_t> = []
        var list: UnsafeMutablePointer<ifaddrs>?
        guard getifaddrs(&list) == 0 else { return result }
        defer { freeifaddrs(list) }
        var cursor = list
        while let entry = cursor {
            if let address = entry.pointee.ifa_addr, address.pointee.sa_family == sa_family_t(AF_INET) {
                result.insert(address.withMemoryRebound(to: sockaddr_in.self, capacity: 1) { $0.pointee.sin_addr.s_addr })
            }
            cursor = entry.pointee.ifa_next
        }
        return result
    }
}
#endif
