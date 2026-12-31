# Hail open-source components

Hail is a private messenger for Apple devices, built on [Reticulum](https://reticulum.network) and made by Horsfall Labs LLC. It was called Skywave until December 2026, which is why this repository has that name. This repository publishes the source of the open-source parts of Hail that we changed or build from source, as their licenses require. The rest of the Hail app is not open source.

This is the source in **Hail 1.0, Build 62**. Each published build has its own commit, named for the build.

## What's here

| Folder | Upstream | License |
|---|---|---|
| `reticulum-swift/` | [torlando-tech/reticulum-swift](https://github.com/torlando-tech/reticulum-swift) 0.3.1 (`dc6b005`) | MPL-2.0 |
| `reticulum-swift/Sources/CEd25519/` | [orlp/ed25519](https://github.com/orlp/ed25519) by Orson Peters, with LibTomCrypt's SHA-512 by Tom St Denis | zlib (see `license.txt`); SHA-512 public domain |
| `LXMF-swift/` | [torlando-tech/LXMF-swift](https://github.com/torlando-tech/LXMF-swift) 0.4.0 (`21f8776`) | MPL-2.0 |
| `opus/` | [Opus](https://opus-codec.org) 1.5.2 by Xiph.Org and others, unchanged, with our `Package.swift` and a small C wrapper (`OpusControl`) | BSD 3-clause (see `Sources/COpus/COPYING`) |

Each folder is the exact source that builds into Hail, with our changes, including the build settings in each `Package.swift`. `reticulum-swift.patch` and `LXMF-swift.patch` show all of our changes as diffs against the upstream revisions above, and `port-deviations.md` in each package explains where the code differs from the Python reference. Each component keeps its own license file and copyright notices.

## Earlier builds

Builds made before November 2026, when the app was called Skywave, also contained LXST-swift and Codec2. Hail no longer includes either one. Their source, as of October 2026, is in this repository's first commit, `23eb9fc`.

## Questions

hello@horsfalllabs.com
