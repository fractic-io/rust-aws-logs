use fractic_context::define_ctx_view;

define_ctx_view!(
    name: LogsCtxView,
    env {
        LOG_REGION: String,
    },
    secrets {},
    deps_overlay {
        dyn crate::util::backend::LogsBackend,
    },
    req_impl {}
);
