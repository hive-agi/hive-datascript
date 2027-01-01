# hive-datascript

<!-- hive-badges -->

[![Clojars Project](https://img.shields.io/clojars/v/io.github.hive-agi/hive-datascript.svg)](https://clojars.org/io.github.hive-agi/hive-datascript)
[![cljdoc](https://cljdoc.org/badge/io.github.hive-agi/hive-datascript)](https://cljdoc.org/d/io.github.hive-agi/hive-datascript/CURRENT)
[![release](https://github.com/hive-agi/hive-datascript/actions/workflows/release.yml/badge.svg)](https://github.com/hive-agi/hive-datascript/actions/workflows/release.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](https://opensource.org/licenses/MIT)

<!-- /hive-badges -->

DataScript (in-memory) implementation of the hive-spi swarm store ports:
`ISwarmRegistry`, `IClaimStore`, `ICriticalOps`, `ICoordination` and `ISwarmDb`
(`hive-spi.swarm.protocol`).

It is a library, not an addon. The host constructs the records and installs
them into the hive-spi slots; thresholds and session scoping are injected by
the host. It depends only on hive-spi, datascript and leaf libraries, never on
hive-agent or hive-mcp.

MIT licensed.
