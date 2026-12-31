// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
//
// Copyright (c) 2026 Torlando Tech LLC

//
//  Link+Request.swift
//  ReticulumSwift
//
//  Link request/response API implementation.
//  Enables applications to send requests over links and receive responses.
//
//  Matches Python RNS Link.py request() semantics.
//

import Foundation
import OSLog

// MARK: - Link Request Extension

extension Link {

    /// Send a request over the link.
    ///
    /// Small requests (under MDU) are sent as DATA packets.
    /// Large requests are sent as Resources.
    ///
    /// The request is packed as a MessagePack array:
    /// `[timestamp, pathHash, data]`
    ///
    /// **Important**: The `data` parameter is packed as a MessagePack value
    /// within the request array, NOT as pre-encoded binary. This matches
    /// Python RNS where `link.request(path, [None, None])` packs the list
    /// as a nested array, not as binary bytes.
    ///
    /// - Parameters:
    ///   - path: Request path (hashed for routing)
    ///   - data: Optional request data as a MessagePack value (array, map, nil, etc.)
    ///   - responseCallback: Called when response received
    ///   - failedCallback: Called on failure/timeout
    ///   - progressCallback: Called on progress (large requests)
    ///   - timeout: Custom timeout (default: RTT-based)
    /// - Returns: RequestReceipt for tracking
    /// - Throws: LinkError.notActive if link is not established
    public func request(
        path: String,
        data: MessagePackValue? = nil,
        responseCallback: ((RequestReceipt) async -> Void)? = nil,
        failedCallback: ((RequestReceipt) async -> Void)? = nil,
        progressCallback: ((RequestReceipt) async -> Void)? = nil,
        timeout: TimeInterval? = nil
    ) async throws -> RequestReceipt {
        guard state.isEstablished else {
            throw LinkError.notActive
        }

        // Calculate timeout based on RTT
        let effectiveTimeout = timeout ?? calculateRequestTimeout()

        // Hash request path
        guard let pathData = path.data(using: .utf8) else {
            throw LinkError.invalidState(expected: "valid UTF-8 path", actual: "invalid encoding")
        }
        let pathHash = Hashing.truncatedHash(pathData)

        // Build request structure [timestamp, pathHash, data]
        // The data value is packed as its native MessagePack type (array, map, nil, etc.)
        // NOT as binary bytes. This matches Python: umsgpack.packb([time, hash, data])
        let timestamp = Date().timeIntervalSince1970
        let requestValue = data ?? .null

        // Pack request as MessagePack array: [timestamp, pathHash, data]
        let packed = packMsgPack(.array([
            .double(timestamp),
            .binary(pathHash),
            requestValue
        ]))

        // Choose send method based on size (use negotiated MDU)
        let linkMdu = self.mdu

        if packed.count <= linkMdu {
            // Small request: send as DATA packet
            // Python: request_id = packet_receipt.truncated_hash (packet hashable part hash)
            // We must compute request_id from the SENT packet, not the plaintext data
            let (requestId, packet) = try buildRequestPacket(packed)

            let receipt = RequestReceipt(
                requestId: requestId,
                pathHash: pathHash,
                timeout: effectiveTimeout,
                responseCallback: responseCallback,
                failedCallback: failedCallback,
                progressCallback: progressCallback
            )

            addPendingRequest(receipt)

            do {
                guard let send = sendCallback else {
                    throw LinkError.notActive
                }
                try await send(packet)
                await receipt.markDelivered()
            } catch {
                await receipt.markFailed(reason: "Send failed: \(error)")
                throw error
            }

            return receipt
        } else {
            // Large request: send as Resource
            // For resource requests, request_id = hash of packed data (matches Python)
            let requestId = Hashing.truncatedHash(packed)

            let receipt = RequestReceipt(
                requestId: requestId,
                pathHash: pathHash,
                timeout: effectiveTimeout,
                responseCallback: responseCallback,
                failedCallback: failedCallback,
                progressCallback: progressCallback
            )

            addPendingRequest(receipt)

            do {
                _ = try await sendResource(
                    data: packed,
                    requestId: requestId,
                    isResponse: false
                )
                await receipt.markDelivered()
            } catch {
                await receipt.markFailed(reason: "Send failed: \(error)")
                throw error
            }

            return receipt
        }
    }

    /// Calculate request timeout based on RTT.
    ///
    /// Uses the formula: rtt * trafficTimeoutFactor + RESPONSE_MAX_GRACE_TIME * 1.125
    ///
    /// - Returns: Timeout duration in seconds
    private func calculateRequestTimeout() -> TimeInterval {
        let trafficTimeoutFactor = 5.0
        let graceTime = ResourceConstants.RESPONSE_MAX_GRACE_TIME
        return rtt * trafficTimeoutFactor + graceTime * 1.125
    }

    /// Build a request DATA packet and compute its request_id.
    ///
    /// The request_id is the truncated hash of the packet's hashable part,
    /// matching Python's `packet_receipt.truncated_hash`. This is how the
    /// server identifies the request and includes it in the response.
    ///
    /// - Parameter data: Request data to send (msgpack-packed request)
    /// - Returns: Tuple of (requestId, encodedPacketBytes)
    /// - Throws: If encryption fails
    private func buildRequestPacket(_ data: Data) throws -> (Data, Data) {
        // Encrypt the request data (Python: link.encrypt(data))
        let encrypted = try encrypt(data)

        // Build proper link DATA packet with REQUEST context
        let header = PacketHeader(
            headerType: .header1,
            hasContext: true,
            transportType: .broadcast,
            destinationType: .link,
            packetType: .data,
            hopCount: 0
        )

        let packet = Packet(
            header: header,
            destination: linkId,
            context: RequestPacketContext.request,
            data: encrypted
        )

        let encoded = packet.encode()

        // Compute request_id from packet's hashable part (matches Python)
        // Python: request_id = packet.getTruncatedHash()
        let requestId = packet.getTruncatedHash()

        return (requestId, encoded)
    }

    /// Send response to a request.
    ///
    /// Response is packed as msgpack([requestId, responseData]) matching Python:
    ///   packed_response = umsgpack.packb([request_id, response])
    ///   RNS.Packet(self, packed_response, DATA, context=RESPONSE).send()
    ///
    /// - Parameters:
    ///   - requestId: Request ID being responded to
    ///   - data: Response data
    /// - Throws: LinkError.notActive if link not established
    public func respond(to requestId: Data, with data: Data) async throws {
        // An opaque payload. Correct for a handler whose answer really is a
        // blob; wrong for one answering with a structure — see the
        // `MessagePackValue` overload below, which is what the propagation
        // node's `/get` uses.
        try await sendResponse(.binary(data), to: requestId)
    }

    /// Send a response whose payload is a msgpack *value*.
    ///
    /// `umsgpack.packb([request_id, response])` — Link.py:848. Python returns a
    /// Python object and nests it, so a handler answering with a list puts
    /// `[id, [...]]` on the wire. Packing the answer to `Data` first and
    /// sending it through the overload above wraps it as `.binary` instead, and
    /// the requester — which re-packs element 1 and reads it as a structure —
    /// finds an opaque blob where it expected a list. Every answer decodes as
    /// empty, which on a propagation node reads as "no mail" rather than as a
    /// fault.
    public func respond(to requestId: Data, with value: MessagePackValue) async throws {
        try await sendResponse(value, to: requestId)
    }

    /// Send a response that is a file, with metadata beside it.
    ///
    /// Always a Resource, however small, and not wrapped in
    /// `[request_id, response]`: the data is the file itself and the request
    /// it answers is named by the advertisement's `q` (Link.py:845-846, read
    /// back at :899-903).
    public func respond(to requestId: Data, withFile data: Data,
                        metadata: MessagePackValue) async throws {
        try await respond(to: requestId, withFile: .data(data), metadata: metadata)
    }

    public func respond(to requestId: Data, withFile payload: ResourcePayload,
                        metadata: MessagePackValue) async throws {
        _ = try await sendResource(payload: payload, metadata: packMsgPack(metadata),
                                   requestId: requestId, isResponse: true)
    }

    private func sendResponse(_ value: MessagePackValue, to requestId: Data) async throws {
        guard state.isEstablished else {
            throw LinkError.notActive
        }

        // Pack response as msgpack([requestId, response]) matching Python
        let packedResponse = packMsgPack(.array([
            .binary(requestId),
            value
        ]))

        // Use negotiated link MDU
        let linkMdu = self.mdu

        if packedResponse.count <= linkMdu {
            // Small response: send as DATA packet with RESPONSE context
            guard let send = sendCallback else {
                throw LinkError.notActive
            }

            let encrypted = try encrypt(packedResponse)

            let header = PacketHeader(
                headerType: .header1,
                hasContext: true,
                transportType: .broadcast,
                destinationType: .link,
                packetType: .data,
                hopCount: 0
            )

            let packet = Packet(
                header: header,
                destination: linkId,
                context: RequestPacketContext.response,
                data: encrypted
            )

            try await send(packet.encode())
        } else {
            // Large response: send as Resource
            _ = try await sendResource(
                data: packedResponse,
                requestId: requestId,
                isResponse: true
            )
        }
    }
}

private let requestLogger = Logger(subsystem: "net.reticulum", category: "LinkRequest")

// MARK: - Serving requests (G15)

extension Link {

    /// How many responses may be going out as Resources on one link before
    /// further requests on it are ignored.
    static let maxOutboundResponses = 4

    /// Handle a REQUEST packet that arrived on this link.
    ///
    /// `Link.handle_request` — Link.py:804-833. Looks the path up in the
    /// destination's registry, checks the caller is allowed it, runs the
    /// handler, and sends whatever comes back.
    ///
    /// Silent on every refusal, and deliberately so. Python answers nothing for
    /// an unknown path, nothing for a disallowed one, and nothing when the
    /// handler returns `None` — three different reasons, one indistinguishable
    /// outcome. That is the right behaviour for a node reachable by anyone:
    /// distinguishing "no such path" from "not for you" tells a stranger which
    /// paths exist, and a node that answers probes is a node that can be mapped.
    ///
    /// - Parameters:
    ///   - requestID: the requesting packet's truncated hash, which the
    ///     response is keyed by.
    ///   - plaintext: the decrypted `[requested_at, path_hash, data]`.
    func handleIncomingRequest(requestID: Data, plaintext: Data) async {
        // Packets are not handled in arrival order here, so a request sent
        // straight after the LRRTT can be looked at first. Wait for it rather
        // than drop the request, which the requester would never learn of.
        for _ in 0..<40 where state == .handshake {
            try? await Task.sleep(nanoseconds: 50_000_000)
        }
        guard state.isEstablished else { return }

        // A response that does not fit a packet is a Resource, held until it
        // is fetched or times out, and a link may ask for hundreds. Past this
        // many still going out the request is ignored, which is what every
        // other refusal here looks like. Checked before the handler runs, so
        // a refused request costs no read. Not in Python; see
        // `port-deviations.md`.
        guard outboundResourceCount < Self.maxOutboundResponses else {
            requestLogger.warning("Ignored a request: \(Self.maxOutboundResponses, privacy: .public) responses are still going out on this link")
            return
        }

        let unpacked: UnpackedRequest
        do {
            unpacked = try UnpackedRequest.decode(plaintext)
        } catch {
            requestLogger.debug("Ignored malformed or oversized request: \(String(describing: error), privacy: .public)")
            return
        }

        guard let handler = await destination.requestHandlers.handler(
            forPathHash: unpacked.pathHash,
            remoteIdentityHash: remoteIdentity?.hash
        ) else { return }

        let incoming = IncomingRequest(
            path: handler.path,
            data: unpacked.data,
            requestID: requestID,
            linkID: linkId,
            remoteIdentityHash: remoteIdentity?.hash,
            remoteIdentity: remoteIdentity,
            requestedAt: unpacked.requestedAt
        )

        guard let response = await handler.answer(incoming) else { return }

        do {
            switch response {
            case .value(let value):
                try await respond(to: requestID, with: value)
            case .file(let data, let metadata):
                try await respond(to: requestID, withFile: data, metadata: metadata)
            case .payload(let payload, let metadata):
                try await respond(to: requestID, withFile: payload, metadata: metadata)
            }
        } catch {
            // The requester is waiting on a timeout it set itself, so a failed
            // response costs them that wait and nothing more. Worth logging
            // because on a node it is the difference between "nobody asked" and
            // "somebody asked and got nothing".
            requestLogger.error("Failed to respond to request for \(handler.path, privacy: .public): \(error.localizedDescription, privacy: .public)")
        }
    }
}
