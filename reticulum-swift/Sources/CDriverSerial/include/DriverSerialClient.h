// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  DriverSerialClient.h
//
//  The app's end of the Skywave serial driver's user client.
//
//  This is C rather than Swift for one reason: the iOS SDK ships IOKit's
//  headers but no module map for them, so `import IOKit` does not exist for an
//  iOS build and `#if canImport(IOKit)` is false there. C can include the
//  headers directly. On platforms with no IOKit headers at all (watchOS, tvOS)
//  this file declares nothing.
//

#ifndef DriverSerialClient_h
#define DriverSerialClient_h

#include "DriverSerialProtocol.h"

// The driver runs on iPadOS and macOS only. Some tvOS and visionOS SDKs carry
// IOKit's headers too, so finding the header is not enough: this package links
// IOKit on neither, and the calls would be left undefined.
#if defined(__APPLE__)
#include <TargetConditionals.h>
#endif
#if __has_include(<IOKit/IOKitLib.h>) && !TARGET_OS_TV && !TARGET_OS_VISION && !TARGET_OS_WATCH
#define DRIVER_SERIAL_AVAILABLE 1
#else
#define DRIVER_SERIAL_AVAILABLE 0
#endif

#if DRIVER_SERIAL_AVAILABLE

#include <dispatch/dispatch.h>
#include <mach/mach.h>
#include <stdbool.h>
#include <stddef.h>

typedef struct DriverSerialPort DriverSerialPort;

typedef enum {
    // There may be bytes to read: call DriverSerialRead until it returns none.
    DriverSerialEventReadable = 0,
    // The driver's service has gone, which is the cable coming out.
    DriverSerialEventGone = 1,
} DriverSerialEvent;

typedef void (*DriverSerialHandler)(void *context, DriverSerialEvent event);

// kIOReturnNoDevice, which Swift cannot see: it is a macro with arithmetic in it.
extern const kern_return_t kDriverSerialNoDevice;

// Whether the driver is running, which it only is while a radio it matches is
// plugged in and the driver is switched on in Settings.
bool DriverSerialIsPresent(void);

// Opens the driver's user client. Opening is what raises DTR and RTS on the
// radio, as opening a serial port does. `handler` is called on `queue`, and
// this must be called on `queue` too. Returns kDriverSerialNoDevice when the
// driver is not running.
kern_return_t DriverSerialOpen(dispatch_queue_t queue,
                               DriverSerialHandler handler,
                               void *context,
                               DriverSerialPort **port);

// At most kDriverSerialMaxTransfer bytes; blocks until they are sent.
kern_return_t DriverSerialWrite(DriverSerialPort *port, const void *bytes, size_t length);

// On entry `*length` is the room in `bytes`; on return, the bytes copied.
kern_return_t DriverSerialRead(DriverSerialPort *port, void *bytes, size_t *length);

// Must be called on the queue given to DriverSerialOpen: that is what makes it
// certain the handler is not running and will not run again.
void DriverSerialClose(DriverSerialPort *port);

#endif /* DRIVER_SERIAL_AVAILABLE */
#endif /* DriverSerialClient_h */
