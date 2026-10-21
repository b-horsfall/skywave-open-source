// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  StreamConnection.swift
//  ReticulumSwift
//
//  A byte transport that is opened, watched, and reopened when it drops.
//

import Foundation

/// Owns one byte `Transport` at a time on behalf of an interface: opens it,
/// hands its bytes over in the order they arrived, and when it drops reopens
/// it every few seconds until it is back or closed.
///
/// That is the reference's serial life cycle (`SerialInterface.py` and
/// `KISSInterface.py`, `reconnect_port`): the first open either works or is
/// an error for whoever asked; after that a lost port is retried every five
/// seconds for as long as the interface exists.
public actor StreamConnection {

    public enum Event: Sendable {
        /// Bytes, in arrival order, and when they were read (system uptime,
        /// in seconds). Stamped on arrival because a frame timeout is about
        /// the gap between reads, not between whenever they are processed.
        case bytes(Data, at: TimeInterval)
        /// The transport dropped, and why. Reopening has started.
        case down(String)
        /// The transport is open again after a drop.
        case up
    }

    /// Everything that happens after `open()` returns, in order.
    public nonisolated let events: AsyncStream<Event>
    public private(set) var isUp = false

    private let feed: AsyncStream<Event>.Continuation
    private let make: @Sendable () -> any Transport
    private let retryEvery: Duration
    private let openTimeout: Duration
    private var transport: (any Transport)?
    private var generation = 0
    private var waiter: CheckedContinuation<String?, Never>?
    private var retry: Task<Void, Never>?
    private var closed = true

    public init(retryEvery: Duration = .seconds(5), openTimeout: Duration = .seconds(10),
                make: @escaping @Sendable () -> any Transport) {
        self.make = make
        self.retryEvery = retryEvery
        self.openTimeout = openTimeout
        (events, feed) = AsyncStream<Event>.makeStream()
    }

    /// Open the transport for the first time. Throws with the reason if it
    /// cannot be opened; nothing is retried in that case.
    public func open() async throws {
        closed = false
        if let reason = await attempt() {
            closed = true
            throw InterfaceError.connectionFailed(underlying: reason)
        }
    }

    public func write(_ data: Data) async throws {
        guard isUp, let transport else { throw InterfaceError.notConnected }
        try await withCheckedThrowingContinuation { (done: CheckedContinuation<Void, Error>) in
            transport.send(data) { error in
                if let error {
                    done.resume(throwing: InterfaceError.sendFailed(underlying: Self.describe(error)))
                } else {
                    done.resume()
                }
            }
        }
    }

    /// Stop for good: no more events, no more retries.
    public func close() {
        closed = true
        retry?.cancel()
        retry = nil
        isUp = false
        generation += 1
        transport?.disconnect()
        transport = nil
        waiter?.resume(returning: "closed")
        waiter = nil
    }

    // MARK: - Private

    static func describe(_ error: Error) -> String {
        if case TransportError.sendFailed(_, let underlying) = error { return underlying }
        return (error as? LocalizedError)?.errorDescription ?? error.localizedDescription
    }

    /// One try at opening. Returns why it failed, or nil when it is open.
    private func attempt() async -> String? {
        generation += 1
        let current = generation
        let transport = make()
        self.transport = transport
        let feed = self.feed
        transport.onDataReceived = { feed.yield(.bytes($0, at: ProcessInfo.processInfo.systemUptime)) }
        transport.onStateChange = { [weak self] state in
            Task { await self?.changed(state, generation: current) }
        }
        let timeout = Task { [weak self, openTimeout] in
            try? await Task.sleep(for: openTimeout)
            guard !Task.isCancelled else { return }
            await self?.changed(.failed(TransportError.sendFailed(interfaceId: "", underlying: "it took too long to open")),
                                generation: current)
        }
        defer { timeout.cancel() }
        return await withCheckedContinuation { waiter in
            self.waiter = waiter
            transport.connect()
        }
    }

    private func changed(_ state: TransportState, generation changedGeneration: Int) {
        guard changedGeneration == generation else { return }
        switch state {
        case .connecting:
            break
        case .connected:
            isUp = true
            waiter?.resume(returning: nil)
            waiter = nil
        case .failed(let error):
            lost(Self.describe(error))
        case .disconnected:
            lost("the connection closed")
        }
    }

    private func lost(_ reason: String) {
        if let waiter {
            // An attempt that never opened.
            self.waiter = nil
            generation += 1
            transport?.disconnect()
            transport = nil
            waiter.resume(returning: reason)
            return
        }
        guard isUp else { return }
        isUp = false
        generation += 1
        transport?.disconnect()
        transport = nil
        guard !closed else { return }
        feed.yield(.down(reason))
        retry = Task { [weak self, retryEvery] in
            while !Task.isCancelled {
                try? await Task.sleep(for: retryEvery)
                guard !Task.isCancelled, let self, await !self.closed else { return }
                if await self.attempt() == nil {
                    await self.reopened()
                    return
                }
            }
        }
    }

    private func reopened() {
        retry = nil
        feed.yield(.up)
    }
}
