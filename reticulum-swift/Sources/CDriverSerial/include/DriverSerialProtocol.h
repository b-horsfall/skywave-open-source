// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  DriverSerialProtocol.h
//
//  The contract between the Skywave serial driver (a DriverKit extension,
//  sources in SkywaveSerialDriver/ at the repository root) and the app.
//
//  This is the only copy. The driver's sources include this file by relative
//  path, so the two sides cannot drift apart. It must stay plain C with no
//  includes beyond the freestanding ones: it is compiled as C for the app and
//  as C++ against the DriverKit SDK for the driver.
//

#ifndef DriverSerialProtocol_h
#define DriverSerialProtocol_h

// The IOService name the app looks up. A DriverKit service is named after the
// IOUserClass of the personality that matched, so this must equal the driver's
// class name and the IOUserClass in the driver's Info.plist.
#define kDriverSerialServiceName "SkywaveSerialDriver"

// The most bytes one write or one read may carry. 4096 is the size IOKit
// passes inline as a "structure" argument; anything larger arrives in the
// driver as a memory descriptor, a second code path this pipe has no use for.
#define kDriverSerialMaxTransfer 4096

// External method selectors (the `selector` of IOConnectCall…Method).
enum {
    // Structure input: 1…kDriverSerialMaxTransfer bytes to send to the radio.
    // Returns once the bytes are on the wire, or with the error that stopped
    // them.
    kDriverSerialSelectorWrite = 0,

    // Structure output: up to kDriverSerialMaxTransfer bytes received from the
    // radio, oldest first. Scalar output 0: how many of them are real. The
    // count is the authority, not the structure's returned size, so that "no
    // bytes" does not depend on how an absent structure is reported. Never
    // blocks. Returns an error, with no bytes, once the driver has given up
    // reading from the device.
    kDriverSerialSelectorRead = 1,

    // Async, no arguments. Registers the completion the driver fires each time
    // there is something for Read to return. The completion carries no data:
    // it means "call Read until it comes back empty".
    kDriverSerialSelectorNotify = 2,
};

#endif /* DriverSerialProtocol_h */
