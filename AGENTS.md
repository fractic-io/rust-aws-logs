# fractic-aws-logs

Wrapper over AWS CloudWatch Logs and metrics: `LogsUtil` (structured log /
metric writes), `LogsCtxView`, typed errors.

- `src/hdr/mod.rs` is the public interface: it lists every name a client can
  import, and `lib.rs` re-exports it at the crate root. Code can move behind
  it freely; a name added, renamed or removed there changes the interface.
- `README.md` is also the crate's rustdoc front page, and its examples run
  as doctests.
- `LogsBackend` in `src/util/backend.rs` is the only code that calls the SDK,
  and the part a test replaces. Keep it as close to
  `aws_sdk_cloudwatchlogs::Client` as possible; logic goes in `LogsUtil`.
