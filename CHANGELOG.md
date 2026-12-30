# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- `ListenFault` (`Connection`, `Resources`, `Listener`) and `ListenFault::of(&std::io::Error)`: whose failure an error of accepting a
  connection is, so a server knows whether to go on at once, wait and go on, or end. Read by error kind and by each system's
  documented error numbers; anything else is the listener's. On Unix the crate depends on `libc` for those numbers.
- Feature `process`: `Process::run`, a program run to its end within limits: input given at once, standard output kept up to
  `max_stdout` (a byte more ends the run), the newest `stderr_tail` bytes of standard error, a `time_limit`, and a `linger` for
  what the program started to close its pipes. `RunSettings` (finite defaults: 60 s, 16 MiB, 64 KiB, 500 ms), `Output` (exit,
  output, standard error, and the `Limit` that stopped it). The whole tree is ended before the call returns and no thread is left
  behind. The input, the output and the buffers between are wiped from memory (`Zeroizing<Vec<u8>>`), as is the standard error any
  `Process` keeps.
- `Launch::remove_env` acts on the inherited environment alone, said in its documentation: a variable `Launch::env` sets stays set,
  whichever was called last, where `std::process::Command`'s later call wins.
- `Channel::wake`: ends one blocked `receive`, or the next one if none is blocked, early with `Failure::Timeout`, leaving the channel open
  and usable, so a reader can be stopped without closing a channel meant for reuse. A message already held is returned first, and a
  `receive` that returns a message or the end spends the wake. The default does nothing; `StreamChannel` and `MuxChannel` implement it,
  and `Box<dyn Channel>` forwards it.
- `Channel::unwake`: cancels a `wake` that no `receive` has spent, so the next `receive` waits for its own timeout; a held message is
  never touched. The default does nothing; `StreamChannel` and `MuxChannel` implement it, and `Box<dyn Channel>` forwards it.
- `Channel::can_wake`: whether `wake`, or a `close` from another thread, ends a `receive` that waits without limit, so a reader knows it
  may wait with no timeout instead of coming back to look. `false` by default, `true` for `StreamChannel` and `MuxChannel`, forwarded by
  `Box<dyn Channel>`. A `Mux` waits without limit on a carrier that answers `true`, so an idle one no longer wakes four times a second.

- `frame::versioned`: the versioned frame, version 1: version, kind (message, datagram, close), channel (`u16`), sequence (`u32`),
  payload and a CRC-32C, 12 bytes of overhead, in one message of a `Channel`. `Frame` (`encode`, `decode`), `Kind`, `DecodeError`,
  `crc32c`, `tagged` (the legacy wrapper's tags), specified in `docs/frame.md` with vectors made in Python.
- `mux`: `Mux` and `MuxChannel`: numbered logical channels on one `Channel`, both ends configured for the frame (nothing negotiates it),
  each a `Channel` with `Datagrams` reporting `Delivery::OverStream`. Datagram sends only enqueue; a full queue drops the oldest or the
  newest (`DatagramDrop`), counted by `dropped()`; payloads are bounded by `max_datagram` (1200). Damage is counted (`Counters`) and a
  reliable channel that misses a frame ends with `Failure::Protocol`. `MuxSettings` and `MuxBuilder` (settings `framing`, `channels`,
  `max_message`, `pending`, `queued_bytes`, `send_limit`, `max_datagram`, `datagram_queue`, `datagram_pending`, `datagram_drop`).
  `Mux::legacy`: the explicit wrapper that adds datagrams to a legacy-codec link by one tag byte, for an operator who controls both ends.
  Received memory is bounded by settings `received_bytes` (16 MiB) and `unopened_bytes` (64 KiB, for numbers nobody has taken, which never make
  the reader wait); `max_damaged` (8) ends a link whose frames keep failing their checksum, and a checksum failing before any good frame does
  at once. `max_message` is lowered to what the carrier admits (a carrier's bound is never raised), default 1 MiB less 12. Closing is bounded by
  `send_limit`, a panic in a thread ends the multiplexer with `Failure::Cancelled`, and `MuxChannel::counters` reads the damage counters.
  A held message or datagram counts its bytes and 64; numbers nobody has taken have a budget apart from the taken channels'; a channel's
  close or drop gives back what it held unread; `max_datagram` is lowered to what the carrier admits less 12; a carrier whose bound is
  exactly 12 is accepted.
- Feature `process`, module `process`: a child process with piped standard streams as a stream. `Launch` (program, arguments, working directory, environment), `Process::start` and `ProcessBuilder` (settings `stderr`, `stderr_tail`, `console`; the `launch` as the required input), `Process` as a `Split` whose interrupt ends the child's whole tree, `Control` (`try_wait`, `wait`, `kill`, `end`), `Exit`, `Diagnostics` (the newest bytes of standard error, counted), `Connector`. The tree ends together: a job object on Windows, a process group on Unix (and every descendant found through `/proc` on Linux). Standard error is drained on its own thread, bounded, and never merged into the protocol stream. Dependencies behind the feature: `rustix` on Unix, `win32job` on Windows.
- `Channel`, `Datagrams` and `Delivery` (`Unreliable`, `OverStream`), with the methods and meaning
  they have in `coqui-web-channel` 0.0.0-alpha.0, and two provided methods on `Channel`:
  `capabilities`, which reports what carries the messages, the limits as they stand and the
  datagrams as they travel now, and `is_closed`, `true` once this side knows the channel ended.
  `Box<dyn Channel>` forwards every method.
- `Failure`, with every variant of `coqui-web-channel`'s and `is_path`. `Failure::recovery`, which
  decides a WebTransport-to-WebSocket fallback, is not part of this crate.
- `Capabilities` and `Carrier` (`Unknown`, `Messages`, `Stream`).
- `Connector` and `Listener`, which open and take connections apart from any channel.
- `Duplex<R, W>`, a reader and a writer as one stream (also `AsyncRead`/`AsyncWrite` with
  `tokio`); `Split`, `Halves` and `Interrupt`, a stream split for two threads and how to wake them.
- `frame`: the `Codec` and `Decode` traits, `FrameError`, `DEFAULT_MAX_MESSAGE` (1 MiB), and one
  codec, `LengthPrefix` with its `LengthDecoder`: a one-, two- or four-byte length, big- or
  little-endian (`u8`, `u16_be`, `u16_le`, `u32_be`, `u32_le`), with empty messages allowed
  (`allow_empty`, the constructors' state) or refused (`refuse_empty`). No project's framing is
  in the crate; a protocol defines its own as a preset of `LengthPrefix`.
- `StreamChannelSettings` (and `asynch::StreamChannelSettings`): the builders' limits as a `coqui_builder::Describe` type a file
  fills (a `Partial` of it, with coqui-builder's `serde` feature), set by methods of the builders (and by `prelude::StreamChannelSettingsSetters` for a builder elsewhere), with
  `non_defaults()` named by key path. `Capabilities` sets by `carrier`, `limits` and `datagrams`, and `Halves` by
  `interrupt`. coqui-builder is a dependency; nothing else is.
- `StreamChannel`, `StreamChannelParts` and `StreamChannelBuilder`: a `Channel` over any `Split` stream, with settings
  `max_message` (1 MiB), `pending` (64 messages read ahead), `queued_bytes` (64 MiB), `send_limit`
  (30 s), `read_buffer` (64 KiB) and `linger` (500 ms: how long `close` reads and discards, after
  the peer last sent anything, waiting for the peer's end, so a socket is not reset with bytes
  unread), and `non_defaults` returning those above their defaults as `NonDefault` data (the
  setting, its value and its default), never logged or refused.
- `memory::pipe`, two connected in-memory streams with a bounded buffer each way.
- `stdio::current`, this process's standard input and output as one `Duplex`.
- `tcp`: `Split` for `std::net::TcpStream` (with `tcp::WriteHalf`; a socket with no read timeout
  gets `tcp::WAKE`, 250 ms, since a Windows socket's `shutdown` does not wake a read blocked on it),
  `tcp::Connector`, and `Listener` for `std::net::TcpListener`.
- Feature `tokio`: `asynch::{AsyncChannel, AsyncConnector, AsyncListener, BoxFuture}`, object-safe;
  `asynch::StreamChannel` and its builder (`asynch::StreamChannelParts`); `AsyncConnector` for `tcp::Connector` and
  `AsyncListener` for `tokio::net::TcpListener`.

### Changed

- `coqui-builder` is at revision c51fa94.
- The stream channel builders are derived by coqui-builder from `StreamChannelParts<C, S>` (the settings, the `codec` and
  the `stream` as inputs): `StreamChannelBuilder::new().codec(c).max_message(1024usize).stream(s).build()`, which
  gives `Result<StreamChannel, BuildError<io::Error>>`, and for `asynch` `Result<StreamChannel, Missing>`. The
  limits' setters are inherent methods of the builder (an integer setting takes `usize`, a duration `impl Into<Duration>`),
  also as `prelude::StreamChannelSettingsSetters` (`asynch::prelude` for the async one). `fill(Partial<..>)` and `fill_from(source)` layer settings, and `parts()` gives the parts.
  `StreamChannel::start(stream, codec)` and `asynch::StreamChannel::new(stream, codec)` stay.
- `NonDefault` is `coqui_builder::NonDefault`: `value` and `default` are `Shown`, printed as the type and its text
  (`usize(6)`, `Duration(31s)`) where they were plain text (`6`, `[31,0]`).
- A duration setting reads a number with an optional unit (`30`, `250ms`, `1.5h`), no longer `[secs, nanos]` or
  `{secs, nanos}`.

### Removed

- `StreamChannel::builder(codec)` and `asynch::StreamChannel::builder(codec)`.
- The builders' `start(stream)` and `settings(settings)` (`build()` after `stream(..)`; `fill(Partial::from(settings))`),
  their `const` setters, and their `Clone`.
- `NonDefault::new`, `NonDefault::from_difference` and `NonDefault::of_settings` (`coqui_builder::non_defaults(&settings)`).
- The `guatiao` and `guatiao-serde` dependencies, and the guatiao value form of the settings types (`ToValue`, `FromValue`,
  `Schema`), so a settings value is read from text but no longer written to it.

### Fixed

- On Windows, a copy of a socket connected with a time limit could refuse `shutdown`, so ending a split `TcpStream` sometimes never reached
  the peer (about one connection in fifty): `Split` and `tcp::Connector` settle the socket before it is copied.
