import Foundation

/// Packets this node can replay on request.
///
/// **Only resource proofs go in here, and that is the reference's own scope.**
/// Python's `Transport.should_cache` returns `False` unconditionally, under a
/// TODO saying the caching system needs a redesign and that caching resource
/// proofs is "not very useful" — so nothing reaches the general cache. What
/// does reach it is `Resource.prove()`, which caches the proof it has just sent
/// with `force_cache=True` (Resource.py:773), bypassing that gate.
///
/// That one exception makes a real recovery work. A sender whose proof was lost
/// knows exactly which packet it is expecting — it can build the proof packet
/// itself, since `expected_proof` is `full_hash(data + hash)` — so it can ask
/// for that specific packet by hash. The receiver has it cached and replays it.
/// Without the cache, the sender's proof-retry can only wait again and then
/// fail a transfer that in fact arrived.
///
/// In memory rather than on disk, unlike Python. What is stored is a proof
/// whose useful life is the proof-retry window — seconds to a couple of minutes
/// — so persistence buys nothing, and writing raw packets to disk is a privacy
/// surface this does not need. Python persists because its cache is
/// process-wide and shared between instances; on a phone there is one instance.
actor PacketCache {

    /// How many packets to keep. A proof is ~100 bytes and the window is
    /// short, so this is generous for the traffic one device carries while
    /// staying bounded on a hub that is transferring constantly.
    static let capacity = 256

    /// How long a cached packet stays useful. The sender's proof-retry budget
    /// is three attempts spaced by the proof deadline, so anything older than
    /// this cannot still be wanted.
    static let lifetime: TimeInterval = 300

    private struct Entry {
        let raw: Data
        let cachedAt: Date
    }

    private var entries: [Data: Entry] = [:]
    /// Insertion order, so eviction is oldest-first without sorting.
    private var order: [Data] = []

    /// Remember a packet so it can be replayed if the far end asks for it.
    func cache(packetHash: Data, raw: Data, now: Date = Date()) {
        if entries[packetHash] == nil {
            order.append(packetHash)
        }
        entries[packetHash] = Entry(raw: raw, cachedAt: now)
        prune(now: now)
    }

    /// The raw packet for this hash, if it is still cached.
    func cached(packetHash: Data, now: Date = Date()) -> Data? {
        guard let entry = entries[packetHash] else { return nil }
        guard now.timeIntervalSince(entry.cachedAt) < Self.lifetime else {
            remove(packetHash)
            return nil
        }
        return entry.raw
    }

    var count: Int { entries.count }

    private func remove(_ hash: Data) {
        entries.removeValue(forKey: hash)
        order.removeAll { $0 == hash }
    }

    private func prune(now: Date) {
        // Age first, then size. Doing it in this order means a burst of
        // transfers evicts stale entries rather than live ones.
        while let oldest = order.first,
              let entry = entries[oldest],
              now.timeIntervalSince(entry.cachedAt) >= Self.lifetime {
            entries.removeValue(forKey: oldest)
            order.removeFirst()
        }
        while order.count > Self.capacity {
            let oldest = order.removeFirst()
            entries.removeValue(forKey: oldest)
        }
    }
}
