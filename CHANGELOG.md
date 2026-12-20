# Changelog

All notable changes to this project will be documented in this file.

## 1.1.2 - 2026-12-14

- [Release 1.1.2](https://github.com/rabbitmq-community/rstream/releases/tag/v1.1.2)

### Added
- Support the `stream-initial-offset` stream argument (RabbitMQ 4.4.0+) through the new `initial_offset` parameter of `create_stream()` on `Client`, `Producer` and `Consumer`. Values outside `[0, 2**62 - 1]` raise `ValueError`. By @Gsantomaggio in [#281](https://github.com/rabbitmq-community/rstream/pull/281). See [#277](https://github.com/rabbitmq-community/rstream/issues/277)

### Changed
- Update GitHub Actions to Node 24 compatible versions by @Gsantomaggio in [#280](https://github.com/rabbitmq-community/rstream/pull/280)

### Fixed
- `Connection` no longer drops a frame that arrives together with the end of the stream. A response that the broker sends right before it closes the connection, such as a refused login, was lost behind a TLS proxy: `authenticate()` then timed out instead of raising `AuthenticationFailure`.

## 1.1.1 - 2026-10-19

- [Release 1.1.1](https://github.com/rabbitmq-community/rstream/releases/tag/v1.1.1)

### Fixed
- Close the client on `authenticate()` failure to prevent a socket/task leak in `ClientPool` by @Gsantomaggio in [#279](https://github.com/rabbitmq-community/rstream/pull/279)

## 1.1.0 - 2026-09-09

- [Release 1.1.0](https://github.com/rabbitmq-community/rstream/releases/tag/v1.1.0)

### Fixed
- Producer reconnection and confirmation tracking had races that could leave `confirmed_count` behind the number of messages actually sent, or silently drop pending confirmations during a disconnect, by @Gsantomaggio in [#276](https://github.com/rabbitmq-community/rstream/pull/276)
- `_publish_buffered_messages`/`_send_batch_async` built a single Publish frame 
   from an entire buffered batch, ignoring the connection's negotiated `frame_max`, 
   causing the broker to close the connection with "frame too large" and silently lose buffered messages. Frames are now flushed before exceeding `frame_max` by @Gsantomaggio in [#275](https://github.com/rabbitmq-community/rstream/pull/275)
- `ClientPool.get()` now evicts clients whose connection is no longer alive before
  scanning or creating one. Short-lived locator connections (e.g. the per-call
  `stream_exists()`/metadata probes and recovery checks) are closed after use but
  were never removed from the pool, so each call leaked one `Client` (~1 KB) and
  memory grew linearly with the number of locator calls for the lifetime of the
  producer, by @donbowman in [#273](https://github.com/rabbitmq-community/rstream/pull/273)

## [[1.0.1](https://github.com/rabbitmq-community/rstream/releases/tag/v1.0.1)]

This release fixes source-distribution installs, adds release automation, and documents agent guidance for contributors.

## 1.0.1 - 2026-04-20

- [Release 1.0.1](https://github.com/rabbitmq-community/rstream/releases/tag/v1.0.1)

### Added
- GitHub Actions workflow for release changelog generation by @Gsantomaggio in [#268](https://github.com/rabbitmq-community/rstream/pull/268)

### Fixed
- Declare a PEP 517 `[build-system]` in `pyproject.toml` so pip can build wheels from the source distribution with the correct package metadata (version and files), fixing installs with `pip install --no-binary rstream`. ([#271](https://github.com/rabbitmq-community/rstream/pull/271))

### Documentation
- Add `AGENTS.md` for AI agent guidance by @Gsantomaggio in [#269](https://github.com/rabbitmq-community/rstream/pull/269)

## [[1.0.0](https://github.com/rabbitmq-community/rstream/releases/tag/v1.0.0)]

This release promotes rstream to 1.0 and includes producer exception handling improvements.

## 1.0.0 - 2025-02-16
- [Release 1.0.0](https://github.com/rabbitmq-community/rstream/releases/tag/v1.0.0)

### Changed
- Promote to 1.0 by @Gsantomaggio in [#267](https://github.com/rabbitmq-community/rstream/pull/267)
- Refining producer exception logging and bubbling by @dbotwinick in [#265](https://github.com/rabbitmq-community/rstream/pull/265)

## [[0.40.1](https://github.com/rabbitmq-community/rstream/releases/tag/v0.40.1)]

This release includes bug fixes and improvements to connection handling.

## 0.40.1 - 2025-01-22
- [Release 0.40.1](https://github.com/rabbitmq-community/rstream/releases/tag/v0.40.1) 

### Fixed
- Bugfix cleanup logic in `_maybe_clean_up_during_lost_connection` method by @dbotwinick in [#262](https://github.com/rabbitmq-community/rstream/pull/262)

- Divide the locator connection from the Consumer connection by @Gsantomaggio in [#261](https://github.com/rabbitmq-community/rstream/pull/261)

## [[0.40.0](https://github.com/rabbitmq-community/rstream/releases/tag/v0.40.0)]

This release focuses on improving stability during reconnection.

## 0.40.0 - 2025-28-10
- [Release 0.40.0](https://github.com/rabbitmq-community/rstream/releases/tag/v0.40.0) 

### Added
- Implement Auto recovery connection for consumer by @Gsantomaggio in [#250](https://github.com/rabbitmq-community/rstream/pull/250)
- Implement producer recovery connection by @Gsantomaggio in [#251](https://github.com/rabbitmq-community/rstream/pull/251)
- improve reconnection with metadata update handling by @Gsantomaggio in [#252](https://github.com/rabbitmq-community/rstream/pull/252)

### Fixed
- Fix subscribers list by @Gsantomaggio in [#246](https://github.com/rabbitmq-community/rstream/pull/246)
- Restore flake8 test by @Gsantomaggio in [#244](https://github.com/rabbitmq-community/rstream/pull/244)

### Changed
- Refactor the producers list replace the reference with the id as map key by @Gsantomaggio in [#249](https://github.com/rabbitmq-community/rstream/pull/249)
- Update dependencies by @Gsantomaggio in [#243](https://github.com/rabbitmq-community/rstream/pull/243)

### Removed
- Removed `reconnect_stream`
- Removed `message_context.consumer.get_stream(message_context.subscriber_name)` in favour of `message_context.stream`

### Breaking changes
- The `reconnect_stream` function has been removed. Use the auto-recovery feature instead.
- The `message_context.consumer.get_stream(message_context.subscriber_name)` method has been removed.
- Use `message_context.stream` to access the stream directly.
- The subscribe function now returns the `subscription_id` that you can use to unsubscribe.
