// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  TransferPair.swift
//  ReticulumSwiftTests
//
//  Two established links in one process, handing each other what they send.
//

import XCTest
@testable import ReticulumSwift

final class TransferPair: @unchecked Sendable {

    private final class Collector: ResourceCallbacks, @unchecked Sendable {
        let finished: AsyncStream<Data?>
        private let done: AsyncStream<Data?>.Continuation
        init() { (finished, done) = AsyncStream.makeStream() }
        func resourceConcluded(_ resource: Resource) async {
            done.yield(await resource.state == .complete ? await resource.assembledData : nil)
        }
        func giveUp() { done.yield(nil) }
    }

    /// Sees each packet, by its context, before the far end does. False loses it.
    typealias Wire = @Sendable (UInt8, Data) async -> Bool

    let sender: Link
    let receiver: Link
    private let collector = Collector()
    private var pumps: [Task<Void, Never>] = []

    init(toReceiver: @escaping Wire = { _, _ in true }, toSender: @escaping Wire = { _, _ in true }) async throws {
        let identity = Identity()
        let destination = Destination(identity: identity, appName: "test", aspects: ["large"])
        sender = Link(destination: destination, identity: Identity())
        let request = try await sender.getLinkRequestPacket()
        await sender.markRequestSent()
        receiver = Link(incomingRequest: try IncomingLinkRequest(data: request.data, packet: request),
                        destination: destination, identity: identity)
        try await receiver.deriveResponderKeys()
        let proof = try await receiver.createProofPacket()
        try await sender.processProof(proof.data)
        // How the receiver learns the round-trip time, which its deadlines use.
        try await receiver.processLRRTT(packMsgPack(.double(await sender.rtt)))

        await receiver.setResourceStrategy(.acceptAll)
        await receiver.setResourceCallbacks(collector)
        pumps = [await Self.connect(sender, to: receiver, toReceiver), await Self.connect(receiver, to: sender, toSender)]
    }

    func stop() { pumps.forEach { $0.cancel() } }

    /// Send `payload` and wait for the far end to have it.
    ///
    /// - Returns: What arrived, or nil if nothing had after `limit` seconds.
    func send(_ payload: Data, limit: TimeInterval = 60) async throws -> Data? {
        _ = try await sender.sendResource(data: payload)
        let timeout = Task { [collector] in
            try await Task.sleep(nanoseconds: UInt64(limit * 1e9))
            collector.giveUp()
        }
        defer { timeout.cancel() }
        var results = collector.finished.makeAsyncIterator()
        return await results.next() ?? nil
    }

    private static func connect(_ from: Link, to: Link, _ wire: @escaping Wire) async -> Task<Void, Never> {
        let (packets, queue) = AsyncStream<Data>.makeStream()
        await from.setSendCallback { queue.yield($0) }
        return Task {
            for await raw in packets {
                guard let packet = try? Packet(from: raw) else { continue }
                if packet.context == PacketContext.CACHE_REQUEST {
                    if await wire(packet.context, packet.data) { await to.handleCacheRequest(packet.data) }
                    continue
                }
                guard ResourcePacketContext.isResourceContext(packet.context) else { continue }
                let plain = packet.context == ResourcePacketContext.resource
                    || packet.context == ResourcePacketContext.resourceProof
                guard let data = plain ? packet.data : try? await to.decrypt(packet.data),
                      await wire(packet.context, data) else { continue }
                await to.handleResourcePacket(context: packet.context, data: data)
            }
        }
    }
}
