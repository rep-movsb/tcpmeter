# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `--dns-ttl` (default 60 s): how long the upstream proxy's looked-up address is
  reused.

### Changed

- The `upstream connect failed` log line now names the client's address and how
  long the attempt took, so a failure can be traced to the application behind it.

### Fixed

- Connections failed with `upstream connect failed: TimeoutError` under heavy
  load even though the proxy was responsive. Every connection looked up the
  proxy's hostname again, on asyncio's small thread pool (12 threads on an
  8-CPU machine), and time spent waiting in that queue counted against
  `--connect-timeout`. Applications that opened many short connections were hit
  much harder than those holding long-lived ones. The address is now looked up
  once, shared by all connections, and refreshed every `--dns-ttl` seconds.
- Bursts of new connections could time out on the client side before tcpmeter
  accepted them, because the listen backlog was asyncio's default of 100. It is
  now 4096 (capped by `net.core.somaxconn`).
- Connections could be dropped mid-transfer, logging
  `Task was destroyed but it is pending!`. When a client had half-closed its side
  and the upstream proxy was idle, nothing outside the connection referenced its
  tasks, so Python's garbage collector destroyed them. The client lost the
  proxy's reply, those bytes went uncounted, and the active-connection count
  never decreased. Running tasks are now strongly referenced until they finish.

## [0.1.0] - 2026-11-17

### Added

- Byte-counting TCP relay for metered SOCKS5/HTTP proxies, with one or more
  `LISTEN=UPSTREAM` routes.
- Per-direction payload counts, with download bytes counted as soon as they are
  read from the proxy.
- Totals for each route persisted in a JSON state file, with `--reset`.
- Periodic throughput and total status lines, optional per-connection logging,
  and a summary on `SIGUSR1`.
- End-to-end tests, a GitHub Actions workflow, and a systemd user unit.
