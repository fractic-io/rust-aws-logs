# fractic-aws-logs

A wrapper over the AWS CloudWatch Logs SDK. `LogsUtil` writes events of one
serde type to one log group, as JSON or in the embedded metric format.

## Use

```rust,no_run
use fractic_aws_logs::{LogConfig, LogsUtil, StreamNaming};
use serde::Serialize;

#[derive(Serialize)]
struct SignUp {
    plan: String,
}

# async fn example(ctx: &dyn fractic_aws_logs::LogsCtxView) -> Result<(), fractic_server_error::ServerError> {
let config = LogConfig::new("/my-app/sign-ups", StreamNaming::Date);
let sign_ups = LogsUtil::new(ctx, config).await?;

sign_ups.log(SignUp { plan: "free".into() }).await?;
# Ok(())
# }
```

`ctx` is the application's context (see "Context"). Each `log` call sends one
event, the value as JSON.

`LogsUtil::new` fails with `LogGroupNotFound` when the log group does not
exist, and creates the log stream when it is missing. The stream is named
when the util is built, after the UTC date (`StreamNaming::Date`) or a new
UUID (`StreamNaming::Uuid`), so a util that is kept past midnight goes on
writing to the stream of the day it was built.

### Metrics

For an event type that implements `MetricExport`, `log_emf` writes the event
in the CloudWatch embedded metric format, with the namespace, dimensions,
name, unit and value that the trait's methods return. The type has to
serialise to a JSON object.

### Context

`LogsUtil::new` takes the context as a `&dyn LogsCtxView`. The view needs one
environment variable, `LOG_REGION`: the AWS region of the log groups. A
context declared with `define_ctx!` from `fractic-context` declares the
variable and lists the view:

```rust,no_run
use fractic_aws_logs::{LogConfig, LogsUtil, StreamNaming};
use fractic_context::define_ctx;

define_ctx!(
    name: Ctx,
    env {
        LOG_REGION: String,
    },
    secrets {},
    deps {},
    views {
        fractic_aws_logs::LogsCtxView,
    }
);

# #[derive(serde::Serialize)]
# struct SignUp;
# async fn example() -> Result<(), fractic_server_error::ServerError> {
let ctx = Ctx::init().await?;
let config = LogConfig::<SignUp>::new("/my-app/sign-ups", StreamNaming::Date);
let sign_ups = LogsUtil::new(&*ctx, config).await?;
# Ok(())
# }
```

`Ctx::init` reads the variable from the environment. The SDK client is built
on first use, with the credentials of the default AWS provider chain, and
every `LogsUtil` built from one context shares it.

`LogsBackend` is the seam between the util and the SDK, which a test swaps:
in the test builds of the crate that declares the context,
`ctx.override_logs_backend(..)` takes an `Arc` of another implementation to
use in place of the SDK client.

## Status

Beta. The interface is the crate root: every public name is imported as
`fractic_aws_logs::<Name>`. It can still change between versions.
