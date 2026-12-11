# fractic-aws-logs

Wrapper over AWS CloudWatch Logs and metrics: `LogsUtil` (structured log /
metric writes), `LogsCtxView`, typed errors.

- `src/hdr/mod.rs` is the public interface: it names every export, and
  clients import them from the crate root. `README.md` is also the rustdoc
  front page, so `cargo test` compiles its examples.
- `LogsBackend` in `src/util/backend.rs` is the only code that calls the SDK,
  and the part a test replaces. Keep it as close to
  `aws_sdk_cloudwatchlogs::Client` as possible; logic goes in `LogsUtil`.
