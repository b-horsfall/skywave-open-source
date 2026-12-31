//
//  LinkPair.swift
//  ReticulumSwiftTests
//
//  Two transports and the packets between them, carried by hand, so a test
//  can lose, repeat or replace any one of them.
//

import XCTest
@testable import ReticulumSwift

struct LinkPair {
    let caller = ReticulumTransport()
    let answerer = ReticulumTransport()
    let callerSide: HeldInterface
    let answererSide: HeldInterface
    let callerIdentity = Identity()
    /// What the caller opens a link to, registered on the answerer.
    let destination: Destination

    init(callerSendDelay: UInt64 = 0, answererSendDelay: UInt64 = 0) async throws {
        callerSide = HeldInterface(id: "caller", delay: callerSendDelay)
        answererSide = HeldInterface(id: "answerer", delay: answererSendDelay)
        destination = Destination(identity: Identity(), appName: "test", aspects: ["pair"])
        try await caller.addInterface(callerSide)
        try await answerer.addInterface(answererSide)
        await answerer.registerDestination(destination)
        await caller.getPathTable().record(entry: PathEntry(
            destinationHash: destination.hash, publicKeys: destination.identity!.publicKeys,
            interfaceId: callerSide.id, hopCount: 1, randomBlob: Data(repeating: 7, count: 10)))
    }

    /// Open a link and return it with the proof the answerer sent back.
    func open() async throws -> (link: Link, proof: Packet) {
        let link = try await caller.initiateLink(to: destination, identity: callerIdentity)
        let request = try await callerSide.next(.linkRequest)
        await answerer.receive(packet: request, from: answererSide.id)
        return (link, try await answererSide.next(.proof))
    }

    /// Open a link and finish the handshake on both sides.
    func openAndFinish() async throws -> (caller: Link, answerer: Link) {
        let (link, proof) = try await open()
        await caller.receive(packet: proof, from: callerSide.id)
        await answerer.receive(packet: try await callerSide.next(.data), from: answererSide.id)
        let answering = await answerer.getLink(linkId: await link.linkId)
        return (link, try XCTUnwrap(answering))
    }
}

/// An interface that keeps what it is asked to send.
actor HeldInterface: NetworkInterface {
    nonisolated let id: String
    nonisolated let config: InterfaceConfig
    nonisolated var state: InterfaceState { .connected }
    private var sent: [Data] = []
    private let delay: UInt64

    init(id: String, delay: UInt64 = 0) {
        self.id = id
        self.delay = delay
        config = InterfaceConfig(id: id, name: id, type: .tcp, enabled: true, mode: .full,
                                 host: "127.0.0.1", port: 0)
    }

    func connect() async throws {}
    func disconnect() async {}
    func setDelegate(_ delegate: InterfaceDelegate) async {}
    func send(_ data: Data) async throws {
        sent.append(data)
        if delay > 0 { try? await Task.sleep(nanoseconds: delay) }
    }

    /// The next packet of a type, waiting briefly for it. Others are dropped.
    func next(_ type: PacketType) async throws -> Packet {
        for _ in 0..<100 {
            while !sent.isEmpty {
                let packet = try Packet(from: sent.removeFirst())
                if packet.header.packetType == type { return packet }
            }
            try await Task.sleep(nanoseconds: 10_000_000)
        }
        struct NothingSent: Error { let type: PacketType }
        throw NothingSent(type: type)
    }
}

extension Packet {
    /// The same packet with one byte of its data changed.
    func damaged(at offset: Int) -> Packet {
        var bytes = [UInt8](data)
        bytes[offset] ^= 0xFF
        return Packet(header: header, destination: destination, transportAddress: transportAddress,
                      context: context, data: Data(bytes))
    }
}
