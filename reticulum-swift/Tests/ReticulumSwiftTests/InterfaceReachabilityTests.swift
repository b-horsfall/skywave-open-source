// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  InterfaceReachabilityTests.swift
//  ReticulumSwift
//
//  A mesh interface must report whether it can actually carry traffic.
//
//  `BLEInterface` used to set `state = .connected` at the end of `connect()`
//  and clear it only in `disconnect()`. Advertising and scanning being active
//  is not reachability: with no peer completing a handshake, the interface can
//  carry nothing, yet it reported Connected — and kept reporting it after every
//  peer had timed out. Since the value never changed, no amount of polling from
//  a consumer could see through it.
//
//  Scope: these cover the transitions reachable without CoreBluetooth — the
//  interface comes up peerless, and a teardown reports disconnected. The
//  peer-arrival transition runs through a GATT handshake against a live
//  `BLEPeerConnection` and is not reachable from a unit test; nor is
//  `AutoInterface`, whose `connect()` binds real multicast sockets.
//

import XCTest
@testable import ReticulumSwift

/// Inert driver: satisfies `BLEDriver` and emits nothing on any stream, so the
/// interface comes up with no peers and stays that way.
private final class InertBLEDriver: BLEDriver, @unchecked Sendable {
    private(set) var didShutdown = false

    func startAdvertising() async throws {}
    func stopAdvertising() async {}
    func startScanning() async throws {}
    func stopScanning() async {}

    func connect(address: String) async throws -> any BLEPeerConnection {
        throw InterfaceError.connectionFailed(underlying: "inert driver")
    }

    func disconnect(address: String) async {}
    func shutdown() { didShutdown = true }

    let discoveredPeers = AsyncStream<DiscoveredPeer> { _ in }
    let incomingConnections = AsyncStream<any BLEPeerConnection> { _ in }
    let connectionLost = AsyncStream<String> { _ in }

    let localAddress: String? = "00:00:00:00:00:01"
    var isRunning: Bool { true }
}

/// Records every state the interface publishes, so a test can assert on the
/// sequence rather than only the final value.
private final class RecordingDelegate: InterfaceDelegate, @unchecked Sendable {
    private let lock = NSLock()
    private var _states: [InterfaceState] = []

    var states: [InterfaceState] {
        lock.lock(); defer { lock.unlock() }
        return _states
    }

    func interface(id: String, didChangeState state: InterfaceState) {
        lock.lock(); defer { lock.unlock() }
        _states.append(state)
    }

    func interface(id: String, didReceivePacket data: Data) {}
    func interface(id: String, didFailWithError error: Error) {}
}

final class InterfaceReachabilityTests: XCTestCase {

    private func makeInterface() -> (BLEInterface, InertBLEDriver, RecordingDelegate) {
        let driver = InertBLEDriver()
        let config = InterfaceConfig(
            id: "ble-reachability-test",
            name: "BLE Reachability Test",
            type: .ble,
            enabled: true,
            mode: .full,
            host: "",
            port: 0
        )
        let iface = BLEInterface(
            config: config,
            driver: driver,
            transportIdentity: Data(repeating: 0xAB, count: 16)
        )
        let delegate = RecordingDelegate()
        return (iface, driver, delegate)
    }

    /// The core of the defect: an interface that is advertising and scanning
    /// but has no peer is not connected.
    func testInterfaceWithNoPeersDoesNotReportConnected() async throws {
        let (iface, _, delegate) = makeInterface()
        await iface.setDelegate(delegate)

        try await iface.connect()

        let state = await iface.state
        XCTAssertEqual(
            state, .connecting,
            "advertising and scanning with zero peers is not reachability"
        )
        XCTAssertNotEqual(state, .connected)

        XCTAssertFalse(
            delegate.states.contains(.connected),
            "no .connected should ever have been published without a peer; got \(delegate.states)"
        )
    }

    /// Tearing the interface down must be observable, and must not leave the
    /// last-published state stale.
    func testDisconnectReportsDisconnected() async throws {
        let (iface, driver, delegate) = makeInterface()
        await iface.setDelegate(delegate)

        try await iface.connect()
        await iface.disconnect()

        let state = await iface.state
        XCTAssertEqual(state, .disconnected)
        XCTAssertTrue(driver.didShutdown)
        XCTAssertEqual(
            delegate.states.last, .disconnected,
            "final published state must match the interface's own state"
        )
    }

    /// The published stream and the polled property must agree. They diverged
    /// before: the delegate was told `.connected` once and the property then
    /// stayed there regardless of what happened to the peers.
    func testPublishedStateMatchesPolledState() async throws {
        let (iface, _, delegate) = makeInterface()
        await iface.setDelegate(delegate)

        try await iface.connect()
        let afterConnect = await iface.state
        XCTAssertEqual(delegate.states.last, afterConnect)

        await iface.disconnect()
        let afterDisconnect = await iface.state
        XCTAssertEqual(delegate.states.last, afterDisconnect)
    }
}
