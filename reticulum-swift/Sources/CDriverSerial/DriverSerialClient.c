// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

#include "DriverSerialClient.h"

#if __has_include(<IOKit/IOKitLib.h>)

#include <IOKit/IOKitLib.h>
#include <IOKit/IOMessage.h>
#include <stdlib.h>

struct DriverSerialPort {
    io_connect_t connection;
    IONotificationPortRef notifications;
    io_object_t interest;
    DriverSerialHandler handler;
    void *context;
};

const kern_return_t kDriverSerialNoDevice = kIOReturnNoDevice;

static io_service_t CopyDriverService(void) {
    // IOServiceGetMatchingService consumes the dictionary.
    return IOServiceGetMatchingService(kIOMainPortDefault,
                                       IOServiceNameMatching(kDriverSerialServiceName));
}

bool DriverSerialIsPresent(void) {
    io_service_t service = CopyDriverService();
    if (service == IO_OBJECT_NULL) return false;
    IOObjectRelease(service);
    return true;
}

// The driver's completion for kDriverSerialSelectorNotify.
static void Readable(void *refcon, IOReturn result, void **args, uint32_t numArgs) {
    (void)result; (void)args; (void)numArgs;
    DriverSerialPort *port = refcon;
    port->handler(port->context, DriverSerialEventReadable);
}

static void Interest(void *refcon, io_service_t service, uint32_t messageType, void *argument) {
    (void)service; (void)argument;
    DriverSerialPort *port = refcon;
    if (messageType == kIOMessageServiceIsTerminated) {
        port->handler(port->context, DriverSerialEventGone);
    }
}

kern_return_t DriverSerialOpen(dispatch_queue_t queue,
                               DriverSerialHandler handler,
                               void *context,
                               DriverSerialPort **out) {
    *out = NULL;
    io_service_t service = CopyDriverService();
    if (service == IO_OBJECT_NULL) return kIOReturnNoDevice;

    DriverSerialPort *port = calloc(1, sizeof(DriverSerialPort));
    if (port == NULL) {
        IOObjectRelease(service);
        return kIOReturnNoMemory;
    }
    port->handler = handler;
    port->context = context;

    kern_return_t result = IOServiceOpen(service, mach_task_self(), 0, &port->connection);
    if (result == kIOReturnSuccess) {
        port->notifications = IONotificationPortCreate(kIOMainPortDefault);
        if (port->notifications == NULL) result = kIOReturnNoMemory;
    }
    if (result == kIOReturnSuccess) {
        IONotificationPortSetDispatchQueue(port->notifications, queue);
        // Best effort. Without it an unplugged radio is noticed at the next
        // write rather than at once, which is not worth failing the open for.
        IOServiceAddInterestNotification(port->notifications, service, kIOGeneralInterest,
                                         Interest, port, &port->interest);
    }
    if (result == kIOReturnSuccess) {
        io_async_ref64_t reference = {0};
        reference[kIOAsyncCalloutFuncIndex] = (uint64_t)(uintptr_t)Readable;
        reference[kIOAsyncCalloutRefconIndex] = (uint64_t)(uintptr_t)port;
        result = IOConnectCallAsyncScalarMethod(port->connection, kDriverSerialSelectorNotify,
                                                IONotificationPortGetMachPort(port->notifications),
                                                reference, kIOAsyncCalloutCount,
                                                NULL, 0, NULL, NULL);
    }
    IOObjectRelease(service);

    if (result != kIOReturnSuccess) {
        DriverSerialClose(port);
        return result;
    }
    *out = port;
    return kIOReturnSuccess;
}

kern_return_t DriverSerialWrite(DriverSerialPort *port, const void *bytes, size_t length) {
    return IOConnectCallStructMethod(port->connection, kDriverSerialSelectorWrite,
                                     bytes, length, NULL, NULL);
}

kern_return_t DriverSerialRead(DriverSerialPort *port, void *bytes, size_t *length) {
    size_t room = *length > kDriverSerialMaxTransfer ? kDriverSerialMaxTransfer : *length;
    size_t returned = room;
    uint64_t count = 0;
    uint32_t scalars = 1;
    kern_return_t result = IOConnectCallMethod(port->connection, kDriverSerialSelectorRead,
                                               NULL, 0, NULL, 0,
                                               &count, &scalars, bytes, &returned);
    if (result != kIOReturnSuccess || scalars != 1) count = 0;
    *length = count < returned ? (size_t)count : returned;
    return result;
}

void DriverSerialClose(DriverSerialPort *port) {
    if (port == NULL) return;
    if (port->interest != IO_OBJECT_NULL) IOObjectRelease(port->interest);
    // Destroying the port cancels its dispatch source. Called on that source's
    // own queue, as the header requires, nothing can be mid-callback.
    if (port->notifications != NULL) IONotificationPortDestroy(port->notifications);
    // Closing the connection is what tells the driver to drop DTR and RTS.
    if (port->connection != IO_OBJECT_NULL) IOServiceClose(port->connection);
    free(port);
}

#endif /* __has_include(<IOKit/IOKitLib.h>) */
