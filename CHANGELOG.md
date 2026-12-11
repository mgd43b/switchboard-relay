# Changelog

All notable changes to this project are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.13](https://github.com/mgd43b/switchboard-relay/compare/v0.2.12...v0.2.13) (2026-12-11)


### Features

* let the coordinator release a session's name for its replacement ([#62](https://github.com/mgd43b/switchboard-relay/issues/62)) ([5f48ede](https://github.com/mgd43b/switchboard-relay/commit/5f48ede41a810e2593679524a608bf39ff759cfa))

## [0.2.12](https://github.com/mgd43b/switchboard-relay/compare/v0.2.11...v0.2.12) (2026-11-22)


### Features

* acknowledge replies and show polling-only recipients ([#60](https://github.com/mgd43b/switchboard-relay/issues/60)) ([ef81603](https://github.com/mgd43b/switchboard-relay/commit/ef816036db03738593d24c4f715c2efdbe25973b))
* add task discovery and explicit work handoff ([#55](https://github.com/mgd43b/switchboard-relay/issues/55)) ([76100a5](https://github.com/mgd43b/switchboard-relay/commit/76100a502a513de0f09eb3c256d19d42a084b830))
* make submissions retry-safe and start workers from queued tasks ([#59](https://github.com/mgd43b/switchboard-relay/issues/59)) ([4aec13c](https://github.com/mgd43b/switchboard-relay/commit/4aec13c2954231b75212c94c1709e47ee58f4450))

## [0.2.11](https://github.com/mgd43b/switchboard-relay/compare/v0.2.10...v0.2.11) (2026-11-22)


### Features

* add inbox subscriptions and opt-in offline worker startup ([#54](https://github.com/mgd43b/switchboard-relay/issues/54)) ([0e44f79](https://github.com/mgd43b/switchboard-relay/commit/0e44f795e6575a5e61fd6032410a74659b10f9dc))
* add non-blocking replies and a durable task queue ([#53](https://github.com/mgd43b/switchboard-relay/issues/53)) ([626f5e4](https://github.com/mgd43b/switchboard-relay/commit/626f5e43fd28b5d4c664649c3b8ec89c26e86af7))
* lease mailbox delivery and expose message status ([#52](https://github.com/mgd43b/switchboard-relay/issues/52)) ([dd10484](https://github.com/mgd43b/switchboard-relay/commit/dd104842109424db2b67912b4d796981ff9cad9a))


### Bug Fixes

* **server:** keep the keepalive cadence from skipping a refresh ([#51](https://github.com/mgd43b/switchboard-relay/issues/51)) ([9251d1b](https://github.com/mgd43b/switchboard-relay/commit/9251d1b16704b39e96db70c7a94d37e1169598a0))


### Miscellaneous Chores

* **deps:** bump pre-commit hooks and track them with Dependabot ([#43](https://github.com/mgd43b/switchboard-relay/issues/43)) ([4f3a657](https://github.com/mgd43b/switchboard-relay/commit/4f3a657834f91843507ef1334e4deea95db61ace))

## [0.2.10](https://github.com/mgd43b/switchboard-relay/compare/v0.2.9...v0.2.10) (2026-11-06)


### Features

* discover sessions automatically and share board charters ([#40](https://github.com/mgd43b/switchboard-relay/issues/40)) ([5009967](https://github.com/mgd43b/switchboard-relay/commit/50099678fdeab71950f8f454f27b8cd29ffb20a1))


### Bug Fixes

* address review follow-ups from the session discovery change ([#42](https://github.com/mgd43b/switchboard-relay/issues/42)) ([02a947b](https://github.com/mgd43b/switchboard-relay/commit/02a947b152fa98e79f5e5f795452b19b7dff8766))

## [0.2.9](https://github.com/mgd43b/switchboard-relay/compare/v0.2.8...v0.2.9) (2026-09-01)


### Bug Fixes

* **deps:** migrate to the mcp 2.x SDK (mcp&gt;=2,&lt;3) ([#33](https://github.com/mgd43b/switchboard-relay/issues/33)) ([6644c28](https://github.com/mgd43b/switchboard-relay/commit/6644c28d11e8436888ae71d27b0684e5a82f77f1))


### Miscellaneous Chores

* **packaging:** broaden metadata for discoverability ([#38](https://github.com/mgd43b/switchboard-relay/issues/38)) ([2234557](https://github.com/mgd43b/switchboard-relay/commit/223455734332ea188aac0222da00af0a21e5780d))

## [0.2.8](https://github.com/mgd43b/switchboard-relay/compare/v0.2.7...v0.2.8) (2026-08-26)


### Features

* **server:** make liveness mean "still connected", not "recently chatty" ([#36](https://github.com/mgd43b/switchboard-relay/issues/36)) ([b424773](https://github.com/mgd43b/switchboard-relay/commit/b4247737394aa03199ce1d09902be56cc957685b))

## [0.2.7](https://github.com/mgd43b/switchboard-relay/compare/v0.2.6...v0.2.7) (2026-08-24)


### Features

* **codex:** add plugin marketplace ([#34](https://github.com/mgd43b/switchboard-relay/issues/34)) ([f157a9b](https://github.com/mgd43b/switchboard-relay/commit/f157a9ba6d77eaf6cbbcf3c842e04ef12e831e3f))

## [0.2.6](https://github.com/mgd43b/switchboard-relay/compare/v0.2.5...v0.2.6) (2026-08-24)


### Features

* **codex:** keep opted-in sessions listening ([#31](https://github.com/mgd43b/switchboard-relay/issues/31)) ([856c270](https://github.com/mgd43b/switchboard-relay/commit/856c27072a85948d295d959e94e6d212ccaadcc9))

## [0.2.5](https://github.com/mgd43b/switchboard-relay/compare/v0.2.4...v0.2.5) (2026-08-24)


### Features

* **codex:** add plugin and MCP client support ([#28](https://github.com/mgd43b/switchboard-relay/issues/28)) ([0b0336d](https://github.com/mgd43b/switchboard-relay/commit/0b0336dd4d2d61256d28a00a3fe455eb70ecb5ab))

## [0.2.4](https://github.com/mgd43b/switchboard-relay/compare/v0.2.3...v0.2.4) (2026-07-16)


### Bug Fixes

* **packaging:** resolve canonical PyPI sdist URL in the tap updater ([#25](https://github.com/mgd43b/switchboard-relay/issues/25)) ([69bddf4](https://github.com/mgd43b/switchboard-relay/commit/69bddf41c5bfdbd9797bbf2cdf0dd5a3654a000b))

## [0.2.3](https://github.com/mgd43b/switchboard-relay/compare/v0.2.2...v0.2.3) (2026-07-16)


### Features

* cross-surface turn injection (CLI Channels watcher + Desktop broker) ([#23](https://github.com/mgd43b/switchboard-relay/issues/23)) ([fce7677](https://github.com/mgd43b/switchboard-relay/commit/fce76775ce00380346799c008cfec916a0e3212c))

## [0.2.2](https://github.com/mgd43b/switchboard-relay/compare/v0.2.1...v0.2.2) (2026-07-15)


### Features

* doctor diagnostics, message hygiene, hardened push, and a Claude Code plugin ([#21](https://github.com/mgd43b/switchboard-relay/issues/21)) ([8cddc52](https://github.com/mgd43b/switchboard-relay/commit/8cddc52607760380317d11af08c9740e29d494f5))

## [0.2.1](https://github.com/mgd43b/switchboard-relay/compare/v0.2.0...v0.2.1) (2026-07-15)


### Features

* per-project boards, optional register name, and friendlier UX ([#14](https://github.com/mgd43b/switchboard-relay/issues/14)) ([5aa7622](https://github.com/mgd43b/switchboard-relay/commit/5aa76226096748d7ce5b0f0d3e0f4bd4b6ceed1f))

## [0.2.0](https://github.com/mgd43b/switchboard-relay/compare/v0.1.1...v0.2.0) (2026-07-15)


### ⚠ BREAKING CHANGES

* the console command is now `switchboard-relay` (was `switchboard`); anyone who installed 0.1.x gets a renamed command on upgrade.

### Features

* rename CLI command and module to switchboard-relay ([#12](https://github.com/mgd43b/switchboard-relay/issues/12)) ([0e817dc](https://github.com/mgd43b/switchboard-relay/commit/0e817dc7346307ceef38db8c5f3ecbe35396a87b))

## [0.1.1](https://github.com/mgd43b/switchboard-relay/compare/v0.1.0...v0.1.1) (2026-07-15)


### Miscellaneous Chores

* **deps:** bump the github-actions group across 1 directory with 3 updates ([#5](https://github.com/mgd43b/switchboard-relay/issues/5)) ([9d8399e](https://github.com/mgd43b/switchboard-relay/commit/9d8399e91e00f1847d0483094124755fa255d33f))

## [0.1.0](https://github.com/mgd43b/switchboard-relay/releases/tag/v0.1.0) (2026-07-15)

Initial release.

### Added

- Local MCP server giving independent Claude Code sessions a shared, durable messaging
  channel over SQLite (`~/.claude/switchboard.db`, override `$SWITCHBOARD_DB`).
- Tools: `register`, `participants`, `send`, `inbox`, `wait`, `ask` (one‑call
  request/response), `broadcast`, and `unregister`.
- Durable mailboxes with exactly‑once drain; a participant registry with TTL liveness;
  name‑ and role‑based addressing.
- stdio transport (default, one process per session, shared via SQLite) and an experimental
  streamable‑HTTP daemon (`switchboard serve`) with opt‑in Channels push (`SWITCHBOARD_PUSH`).
- Human‑facing inspection CLI: `switchboard participants`, `switchboard tail [--follow]`, and
  `switchboard prune` (delete old dead‑letter messages and expired participants).
- Environment configuration: `SWITCHBOARD_DB`, `SWITCHBOARD_TTL`, `SWITCHBOARD_NAME`,
  `SWITCHBOARD_ROLE`, `SWITCHBOARD_PUSH`, `SWITCHBOARD_HOST`, `SWITCHBOARD_PORT`.
- Tooling: ruff lint + format, pytest with an enforced coverage gate (100% today), CI on
  Python 3.10–3.14, PyPI trusted‑publishing release workflow, and a Homebrew tap formula.
