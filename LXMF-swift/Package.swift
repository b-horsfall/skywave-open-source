// swift-tools-version: 5.9

// Copyright (c) 2026 Torlando Tech LLC.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

import PackageDescription

let package = Package(
    name: "LXMFSwift",
    platforms: [
        // macOS 14 / iOS 17 is the floor SWCompression imposes, not a
        // preference. Declaring v13/v16 while depending on a product that
        // requires v14/v17 compiles only when something *else* raises the
        // effective floor — which SkywaveKit (macOS 15 / iOS 18) does, so the
        // library built fine as a dependency and the 118 tests in this package
        // could not be built at all:
        //
        //   error: The package product 'SWCompression-product' requires
        //   minimum platform version 14.0 for the macOS platform, but this
        //   target supports 13.0
        //
        // So the whole suite over the layer with the most open defects was
        // unreachable, and had been silently so. Nothing about the code needed
        // to change; the manifest was describing a configuration that has never
        // been buildable.
        .macOS(.v14),
        .iOS(.v17),
        .tvOS(.v17),
        .visionOS(.v1)
    ],
    products: [
        .library(
            name: "LXMFSwift",
            targets: ["LXMFSwift"]
        )
    ],
    dependencies: [
        // Pinned to reticulum-swift 0.3.0 — the release that drops
        // `destinationHash` from `sendLinkData` (breaking) and aligns
        // link DATA send with python parity. Floor must be ≥ 0.3.0
        // because LXMF-swift now uses the new `sendLinkData(packet:)`
        // signature; an older reticulum-swift would not compile.
        // Vendored: `path:`, not `url:`. SkywaveKit already depends on
        // ../reticulum-swift by path, and SwiftPM resolves packages by
        // *identity* — so a URL here declared a second source for the identity
        // `reticulum-swift` and the build warned "Conflicting identity ...
        // both point to the same package identity", with a note that it
        // becomes an error in a future SwiftPM. The sibling path is the same
        // code the app actually links, so this is the honest declaration.
        //
        // Returning upstream: restore the line this replaced —
        //   .package(url: "https://github.com/torlando-tech/reticulum-swift.git", from: "0.3.0"),
        .package(path: "../reticulum-swift"),
        .package(url: "https://github.com/groue/GRDB.swift.git", from: "7.11.1"),
        .package(url: "https://github.com/tsolomko/SWCompression.git", from: "4.8.0"),
    ],
    targets: [
        .target(
            name: "LXMFSwift",
            dependencies: [
                .product(name: "ReticulumSwift", package: "reticulum-swift"),
                .product(name: "GRDB", package: "GRDB.swift"),
                "SWCompression",
            ],
            path: "Sources/LXMFSwift"
        ),
        // Cross-impl conformance harness for the
        // torlando-tech/lxmf-conformance test suite. Speaks JSON-RPC
        // over stdio against the Python (and eventually Kotlin)
        // bridges so cross-impl tests can drive Swift LXMF through
        // the same scenarios. Build with:
        //
        //   swift build -c release --product LXMFConformanceBridge
        //
        // The lxmf-conformance pytest fixture auto-detects the
        // resulting binary at .build/release/LXMFConformanceBridge
        // (or honors CONFORMANCE_SWIFT_BRIDGE_CMD).
        .executableTarget(
            name: "LXMFConformanceBridge",
            dependencies: [
                "LXMFSwift",
                .product(name: "ReticulumSwift", package: "reticulum-swift"),
            ],
            path: "Sources/LXMFConformanceBridge"
        ),
        .testTarget(
            name: "LXMFSwiftTests",
            dependencies: ["LXMFSwift"],
            path: "Tests/LXMFSwiftTests"
        )
    ]
)
