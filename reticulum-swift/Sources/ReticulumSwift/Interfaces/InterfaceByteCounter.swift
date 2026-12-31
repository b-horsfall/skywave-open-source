import Foundation

/// Bytes an interface has carried, shared by a parent interface and the
/// per-peer sub-interfaces it spawns (AutoInterface, MPC, BLE), the way Python's
/// `AutoInterfacePeer` adds to its owner's `txb`/`rxb`. Lock-protected so a
/// peer actor can add without hopping to its parent.
public final class InterfaceByteCounter: @unchecked Sendable {
    private let lock = NSLock()
    private var _sent: UInt64 = 0
    private var _received: UInt64 = 0

    public init() {}

    public var sent: UInt64 { lock.withLock { _sent } }
    public var received: UInt64 { lock.withLock { _received } }

    public func addSent(_ count: Int) { lock.withLock { _sent &+= UInt64(max(0, count)) } }
    public func addReceived(_ count: Int) { lock.withLock { _received &+= UInt64(max(0, count)) } }

    public func reset() { lock.withLock { _sent = 0; _received = 0 } }
}
