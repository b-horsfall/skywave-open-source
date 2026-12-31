// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Horsfall Labs LLC

#if canImport(MultipeerConnectivity)
import Foundation
import MultipeerConnectivity

/// One `MCSession`, with every call to it made on a queue of its own.
///
/// While it is setting up a peer, a call into the framework can wait until that
/// ends: 7 to 10 s on Night, and once for good (22 Dec 2026). Made on the
/// `MPCInterface` actor, such a call stopped Nearby for every other peer. Here
/// only this queue waits.
final class NearbySession: @unchecked Sendable {
    /// For comparing and handing to the framework. Don't call it elsewhere.
    let session: MCSession

    private let queue = DispatchQueue(label: "net.reticulum.mpc.session", qos: .userInitiated)
    private let lock = NSLock()
    private let logger = MPCLog(category: "NearbySession")

    // All guarded by `lock`.
    private var connected: Set<MCPeerID> = []
    /// Goes up with each callback, so an answer it overtook isn't used.
    private var changes = 0
    private var running: (number: Int, name: String, since: Date)?
    private var callCount = 0
    /// When a call that took a second or more last returned.
    private var lastPause = Date.distantPast
    /// What to do for each caller still waiting if no answer comes.
    private var waiting: [Int: () -> Void] = [:]
    private var waitingCount = 0
    private var watching = false
    private var stuck = false
    private var closed = false
    private var _stuckAfter: TimeInterval

    /// Called once when a call hasn't returned in `stuckAfter`.
    private let onStuck: @Sendable (NearbySession) -> Void

    init(_ session: MCSession, stuckAfter: TimeInterval = 20,
         onStuck: @escaping @Sendable (NearbySession) -> Void = { _ in }) {
        self.session = session
        self._stuckAfter = stuckAfter
        self.onStuck = onStuck
    }

    /// Freeing the session may wait for the framework too.
    deinit {
        let session = session
        queue.async(execute: DispatchWorkItem { withExtendedLifetime(session) {} })
    }

    // MARK: - Who is connected

    /// As last reported by the framework. Never waits, but can be behind: the
    /// framework may stop listing a peer without a callback. `refresh` first
    /// where that matters.
    func isConnected(_ peerID: MCPeerID) -> Bool { lock.withLock { connected.contains(peerID) } }
    var connectedPeers: [MCPeerID] { lock.withLock { Array(connected) } }

    /// From the session's delegate, before the event is queued.
    func peerChanged(_ peerID: MCPeerID, connected isConnected: Bool) {
        lock.withLock {
            changes += 1
            if isConnected { connected.insert(peerID) } else { connected.remove(peerID) }
        }
    }

    /// Ask the framework who is connected. False if it didn't answer in time,
    /// and then the list is what it was.
    func refresh(within limit: TimeInterval) async -> Bool {
        await withCheckedContinuation { continuation in
            let id = perform("connectedPeers", { [weak self] session in
                guard let self else { return false }
                for _ in 0..<3 {
                    let before = self.lock.withLock { self.changes }
                    let peers = Set(session.connectedPeers)
                    let current = self.lock.withLock { () -> Bool in
                        guard self.changes == before else { return false }
                        self.connected = peers
                        return true
                    }
                    if current { return true }
                }
                return true  // changing right now, and the callbacks say how
            }, reply: { continuation.resume(returning: $0 ?? false) })
            guard let id else { return }
            DispatchQueue.global(qos: .userInitiated).asyncAfter(deadline: .now() + limit) { [weak self] in
                self?.giveUp(on: id)
            }
        }
    }

    // MARK: - Calls

    /// Make a call whose result nobody needs. Calls run in the order they were
    /// asked for.
    func run(_ name: String, _ body: @escaping (MCSession) -> Void) {
        perform(name, body, reply: { _ in })
    }

    /// Make a call and hand back its result, or nil if the session closed or
    /// got stuck first. Returns at once; `reply` comes exactly once.
    @discardableResult
    func perform<T>(_ name: String, _ body: @escaping (MCSession) -> T,
                    reply: @escaping (T?) -> Void) -> Int? {
        let id = lock.withLock { () -> Int? in
            guard !closed, !stuck else { return nil }
            waitingCount += 1
            waiting[waitingCount] = { reply(nil) }
            return waitingCount
        }
        guard let id else {
            reply(nil)
            return nil
        }
        enqueue(name) { [self] in
            guard lock.withLock({ waiting[id] != nil }) else { return }
            let result = body(session)
            if lock.withLock({ waiting.removeValue(forKey: id) }) != nil { reply(result) }
        }
        return id
    }

    /// Invite, unless the peer has connected while this waited its turn. A second
    /// invitation on a live link left Night at .connecting for good.
    /// `skipped` is called if so.
    func invite(_ peerID: MCPeerID, from browser: MCNearbyServiceBrowser, timeout: TimeInterval,
                skipped: @escaping () -> Void) {
        run("invitePeer") { session in
            guard !session.connectedPeers.contains(peerID) else { return skipped() }
            browser.invitePeer(peerID, to: session, withContext: nil, timeout: timeout)
        }
    }

    /// Answer an invitation with this session, or decline it if the session has
    /// closed, is stuck or has connected to the peer before that. The handler
    /// must be called only once, also when the call that accepts gets stuck.
    func accept(_ peerID: MCPeerID, _ handler: @escaping (Bool, MCSession?) -> Void) {
        let lock = NSLock()
        var answered = false
        func answer(_ session: MCSession?) {
            let first = lock.withLock { () -> Bool in
                defer { answered = true }
                return !answered
            }
            if first { handler(session != nil, session) }
        }
        perform("accept", { answer($0.connectedPeers.contains(peerID) ? nil : $0) }, reply: { if $0 == nil { answer(nil) } })
    }

    private func giveUp(on id: Int) {
        lock.withLock { waiting.removeValue(forKey: id) }?()
    }

    private func enqueue(_ name: String, _ work: @escaping () -> Void) {
        queue.async(execute: DispatchWorkItem { [self] in
            let start = Date()
            let watch = lock.withLock { () -> Bool in
                callCount += 1
                running = (callCount, name, start)
                defer { watching = true }
                return !watching
            }
            if watch { scheduleLook(seen: 0, times: 0) }
            work()
            lock.withLock {
                running = nil
                stuck = false
            }
            let took = Date().timeIntervalSince(start)
            if took >= 1 { lock.withLock { lastPause = Date() } }
            if took >= 1 { logger.info("MCSession \(name) took \(String(format: "%.1f", took)) s") }
        })
    }

    /// Whether sends stood still for a while since `date`, so that little
    /// traffic doesn't mean that nothing is being transferred.
    func paused(since date: Date) -> Bool {
        lock.withLock {
            lastPause > date || running.map { Date().timeIntervalSince($0.since) >= 1 } == true
        }
    }

    // MARK: - A call that doesn't return

    /// How long a call may take. Counted in looks rather than by the clock, so
    /// time iOS had Hail suspended isn't held against it.
    var stuckAfter: TimeInterval {
        get { lock.withLock { _stuckAfter } }
        set { lock.withLock { _stuckAfter = newValue } }
    }
    var isStuck: Bool { lock.withLock { stuck } }
    private static let looks = 4

    private func scheduleLook(seen number: Int, times: Int) {
        let wait = stuckAfter / Double(Self.looks)
        DispatchQueue.global(qos: .userInitiated).asyncAfter(deadline: .now() + wait) { [weak self] in
            self?.look(seen: number, times: times)
        }
    }

    private func look(seen number: Int, times: Int) {
        enum Next { case stop, look(Int, Int), giveUp(String, Date, [() -> Void]) }
        let next = lock.withLock { () -> Next in
            guard let running else {
                watching = false
                return .stop
            }
            let times = running.number == number ? times + 1 : 1
            // One more than `looks`: the first can come right after the call began.
            guard times > Self.looks else { return .look(running.number, times) }
            stuck = true
            watching = false  // the next call to start gets a new watch
            defer { waiting.removeAll() }
            return .giveUp(running.name, running.since, Array(waiting.values))
        }
        switch next {
        case .stop: break
        case .look(let number, let times): scheduleLook(seen: number, times: times)
        case .giveUp(let name, let since, let callers):
            logger.error("MCSession \(name) hasn't returned in \(Int(Date().timeIntervalSince(since))) s")
            for giveUp in callers { giveUp() }
            onStuck(self)
        }
    }

    // MARK: - Opening and closing

    /// Hold calls back until `other` has disconnected, so that peers see the
    /// old link go before they are invited to a new one. Not if it is stuck.
    func wait(for other: NearbySession) {
        guard !other.isStuck else { return }
        let done = other.finished
        queue.async(execute: DispatchWorkItem { _ = done.wait(timeout: .now() + 2) })
    }

    private let finished = DispatchGroup()
    /// Whether the framework has let go after `close`.
    var hasDisconnected: Bool { lock.withLock { disconnected } }
    private var disconnected = false

    /// Disconnect, for good. Doesn't wait for it: a stuck session does this
    /// when it comes back, if it does. `delegate` is kept until then.
    func close(keeping delegate: AnyObject?) {
        let gaveUp = lock.withLock { () -> [() -> Void]? in
            guard !closed else { return nil }
            closed = true
            connected.removeAll()
            defer { waiting.removeAll() }
            return Array(waiting.values)
        }
        guard let gaveUp else { return }
        for giveUp in gaveUp { giveUp() }
        finished.enter()
        enqueue("disconnect") { [self] in
            session.delegate = nil
            session.disconnect()
            withExtendedLifetime(delegate) {}
            lock.withLock { disconnected = true }
            finished.leave()
        }
    }
}
#endif
