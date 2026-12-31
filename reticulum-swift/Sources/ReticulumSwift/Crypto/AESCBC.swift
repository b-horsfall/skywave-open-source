// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  AESCBC.swift
//  ReticulumSwift
//
//  AES-256-CBC with PKCS7 padding. CommonCrypto where the system has it, which
//  uses the processor's AES instructions; CryptoSwift, in software, elsewhere.
//  CryptoKit has no CBC.
//

import Foundation
#if canImport(CommonCrypto)
import CommonCrypto
#else
import CryptoSwift
#endif

/// The cipher under `Token`. It doesn't authenticate anything: `Token` checks
/// the HMAC before it decrypts.
enum AESCBC {
    static let blockSize = 16
    static let keySize = 32

    /// Pad and encrypt.
    static func encrypt(_ plaintext: Data, key: Data, iv: Data) throws -> Data {
        let padding = blockSize - plaintext.count % blockSize
        var padded = Data(capacity: plaintext.count + padding)
        padded.append(plaintext)
        padded.append(contentsOf: repeatElement(UInt8(padding), count: padding))
        return try crypt(padded, key: key, iv: iv, encrypting: true)
    }

    /// Decrypt and remove the padding, with Python's rule for what padding is
    /// valid (`PKCS7.unpad`): a last byte above 16 is refused.
    ///
    /// Done here and not by the libraries, because they disagree about bad
    /// padding, and so that both platforms answer alike.
    static func decrypt(_ ciphertext: Data, key: Data, iv: Data) throws -> Data {
        var plaintext = try crypt(ciphertext, key: key, iv: iv, encrypting: false)
        guard let last = plaintext.last, last <= blockSize else {
            throw TokenError.decryptionFailed
        }
        plaintext.removeLast(Int(last))
        return plaintext
    }

    /// Whole blocks in, as many out.
    private static func crypt(_ input: Data, key: Data, iv: Data, encrypting: Bool) throws -> Data {
        guard key.count == keySize else { throw TokenError.invalidKeyLength }
        guard iv.count == blockSize else { throw TokenError.invalidFormat }
        guard !input.isEmpty, input.count % blockSize == 0 else {
            throw TokenError.decryptionFailed
        }

        #if canImport(CommonCrypto)
        let size = input.count
        var output = Data(count: size)
        var written = 0
        let status = output.withUnsafeMutableBytes { output in
            input.withUnsafeBytes { input in
                key.withUnsafeBytes { key in
                    iv.withUnsafeBytes { iv in
                        CCCrypt(
                            CCOperation(encrypting ? kCCEncrypt : kCCDecrypt),
                            CCAlgorithm(kCCAlgorithmAES),
                            CCOptions(0),  // CBC, no padding
                            key.baseAddress, key.count,
                            iv.baseAddress,
                            input.baseAddress, input.count,
                            output.baseAddress, output.count,
                            &written)
                    }
                }
            }
        }
        guard status == CCCryptorStatus(kCCSuccess), written == size else {
            throw TokenError.decryptionFailed
        }
        return output
        #else
        do {
            let aes = try AES(key: Array(key), blockMode: CBC(iv: Array(iv)), padding: .noPadding)
            return Data(try encrypting ? aes.encrypt(Array(input)) : aes.decrypt(Array(input)))
        } catch {
            throw TokenError.decryptionFailed
        }
        #endif
    }
}
