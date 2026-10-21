# Skywave open-source components

Skywave is a private messenger for Apple devices, built on [Reticulum](https://reticulum.network) and made by Horsfall Design Co. This repository publishes the source of the open-source parts of Skywave, as their licenses require. The rest of the Skywave app is not open source.

## What's here

| Folder | Upstream | License |
|---|---|---|
| `reticulum-swift/` | [torlando-tech/reticulum-swift](https://github.com/torlando-tech/reticulum-swift) 0.3.1 (`dc6b005`) | MPL-2.0 |
| `reticulum-swift/Sources/CEd25519/` | [orlp/ed25519](https://github.com/orlp/ed25519) by Orson Peters, with LibTomCrypt's SHA-512 by Tom St Denis | zlib (see `license.txt`); SHA-512 public domain |
| `LXMF-swift/` | [torlando-tech/LXMF-swift](https://github.com/torlando-tech/LXMF-swift) 0.4.0 (`21f8776`) | MPL-2.0 |
| `LXST-swift/` | [torlando-tech/LXST-swift](https://github.com/torlando-tech/LXST-swift) 0.2.0 (`f84bd72`) | MPL-2.0 |
| `LXST-swift/Sources/CCodec2/` | [Codec2](https://github.com/drowe67/codec2) 1.2.0 by David Rowe and others | LGPL-2.1 (see `COPYING`) |
| `LXST-swift/Sources/COpus/` | [Opus](https://opus-codec.org) 1.5.2 by Xiph.Org and others | BSD 3-clause (see `COPYING`) |

Each folder is the exact source that builds into Skywave, with our changes, including the build settings in each `Package.swift`. Skywave does not compile Codec2's FreeDV modem files; `LXST-swift/Package.swift` lists them. The `*-inode.patch` files show most of our changes as diffs against the upstream revisions. Where a patch and its folder differ, the folder is the source that ships. Each component keeps its own license file and copyright notices.

## Questions

hello@skywave.chat
