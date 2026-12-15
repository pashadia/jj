// Copyright 2026 The Jujutsu Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! OpenTelemetry spans for jj-daemon's requests.
//!
//! Every request jj-daemon serves runs in an `rpc` span, whose parent is the
//! caller's span when the request carries a W3C `traceparent`. The work a
//! request hands to blocking threads and tasks runs in that span too, so the
//! jj-server RPCs it makes, which jj-server-lib sends with the current span's
//! trace context, show in the same trace, and so does jj-server's handling of
//! them.
//!
//! Spans leave the process only when `OTEL_EXPORTER_OTLP_ENDPOINT` names an
//! OTLP/HTTP collector ([`install`]); otherwise they cost a few allocations
//! and nothing is sent. Without it, jj-daemon doesn't pass the caller's
//! `traceparent` on to jj-server either: a jj that exports its span gets a
//! trace of that span alone. The exporter speaks plain `http://` only (no TLS is
//! built in): it is meant for a collector on the same machine, and an
//! `https://` endpoint is refused with a warning rather than failing quietly.
//! `OTEL_RESOURCE_ATTRIBUTES` is added to the exported resource.
//!
//! jjfsd's calls (`/jjfsd.v1alpha.` requests: object reads, uploads, the
//! `Control` stream) that carry no `traceparent` get a `debug` span, which
//! the default filter drops: a build on the mount reads thousands of files,
//! and each would otherwise be a one-span trace of its own, burying the
//! command traces. A call jjfsd makes for a traced `Control` request carries
//! its context and is exported. Two consequences: an untraced read that
//! misses jj-daemon's cache calls jj-server with no context, so jj-server
//! starts a trace of its own for it (its sampler decides), and `JJ_LOG=debug`
//! exports them all again.
//!
//! Propagation relies on the export filter: a span the filter rejects (such
//! as jj-lib's `load_at`, which records its operation) is disabled outright,
//! so it never becomes current, and jj-server calls made inside it still send
//! the `rpc` span's context. A second, unfiltered layer would make such spans
//! current without OpenTelemetry data, and those calls would then send no
//! context at all; keep the OpenTelemetry layer the only one, or give every
//! layer the same filter.

use std::collections::HashMap;
use std::task::Context;
use std::task::Poll;

use tracing::Instrument as _;

/// Installs the global `tracing` subscriber with the OTLP exporter, if an
/// endpoint is configured; returns the guard that flushes the last spans
/// when dropped, at exit.
///
/// Spans of level `info` and above are exported, or those `JJ_LOG` selects,
/// as for jj's own log, and of those only the ones that may leave the
/// process (see the module doc).
pub fn install() -> Option<jj_server_common::telemetry::TracerGuard> {
    use tracing_subscriber::Layer as _;
    use tracing_subscriber::filter::FilterExt as _;
    use tracing_subscriber::layer::SubscriberExt as _;

    if let Some(variable) = https_endpoint(|name| std::env::var(name).ok()) {
        eprintln!(
            "jj-daemon: not exporting spans: {variable} is an https:// endpoint, and only http:// \
             is supported; run a collector on this machine and point OTEL_EXPORTER_OTLP_ENDPOINT \
             at it"
        );
        return None;
    }
    let (layer, guard) = match jj_server_common::telemetry::otlp_layer("jj-daemon") {
        Ok(Some(found)) => found,
        Ok(None) => return None,
        Err(_) => {
            // Without the error's text: it quotes an endpoint it can't parse,
            // which may hold a credential.
            eprintln!(
                "jj-daemon: not exporting spans: can't set up the exporter; check the \
                 OTEL_EXPORTER_OTLP_* variables"
            );
            return None;
        }
    };
    let filter = tracing_subscriber::EnvFilter::builder()
        .with_default_directive(tracing::metadata::LevelFilter::INFO.into())
        .with_env_var("JJ_LOG")
        .from_env_lossy()
        .and(tracing_subscriber::filter::filter_fn(exported));
    let subscriber = tracing_subscriber::registry().with(layer.with_filter(filter));
    if let Err(err) = tracing::subscriber::set_global_default(subscriber) {
        eprintln!("jj-daemon: not exporting spans: {err}");
        return None;
    }
    Some(guard)
}

/// The variable that sets the OTLP endpoint, if it is an `https://` one, which
/// the exporter cannot reach (it is built without TLS). The name and not the
/// value, which may hold a credential, for the warning. `var` reads the
/// environment.
fn https_endpoint(var: impl Fn(&str) -> Option<String>) -> Option<&'static str> {
    let (name, value) = [
        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
        "OTEL_EXPORTER_OTLP_ENDPOINT",
    ]
    .into_iter()
    .filter_map(|name| Some((name, var(name)?)))
    .find(|(_, value)| !value.is_empty())?;
    value
        .trim_start()
        .to_ascii_lowercase()
        .starts_with("https://")
        .then_some(name)
}

/// Whether spans and events of this kind may leave the process. jj-daemon's
/// own may. Of the other jj crates' (jj-lib, jj-cli, jj-server-lib), only
/// spans without fields may: many of their spans record their arguments,
/// and some of those are secrets, such as jj-cli's `reload_user_config`,
/// which records the whole environment. Nothing else does, such as the
/// spans of the HTTP/2 and HTTP crates, which would include the exporter's
/// own requests.
fn exported(metadata: &tracing::Metadata<'_>) -> bool {
    let target = metadata.target();
    let crate_name = target.split("::").next().unwrap_or(target);
    if crate_name == "jj_daemon" {
        return true;
    }
    crate_name.starts_with("jj_") && metadata.is_span() && metadata.fields().iter().next().is_none()
}

/// The trace context of the current span, as a W3C Trace Context carrier
/// (`traceparent`, and `tracestate` if any), for a message that carries no
/// headers of its own, such as a request to jjfsd on its `Control` stream.
/// Empty outside a trace.
pub(crate) fn current_trace_context() -> HashMap<String, String> {
    use opentelemetry::propagation::TextMapPropagator as _;
    use opentelemetry::trace::TraceContextExt as _;
    use tracing_opentelemetry::OpenTelemetrySpanExt as _;

    let mut carrier = HashMap::new();
    let context = tracing::Span::current().context();
    if context.span().span_context().is_valid() {
        opentelemetry_sdk::propagation::TraceContextPropagator::new()
            .inject_context(&context, &mut carrier);
    }
    carrier
}

/// `work`, made to run in the span that is current now, and with the
/// subscriber that is current now: for work handed to another thread, such as
/// with `spawn_blocking`.
pub(crate) fn in_current_span<T>(work: impl FnOnce() -> T) -> impl FnOnce() -> T {
    let span = tracing::Span::current();
    let dispatch = tracing::dispatcher::get_default(Clone::clone);
    move || {
        if span.is_none() {
            // Not traced: nothing to carry.
            return work();
        }
        tracing::dispatcher::with_default(&dispatch, || span.in_scope(work))
    }
}

/// A `tower` layer that serves each request in an `rpc` span (see the
/// module doc).
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct TraceLayer;

impl<S> tower::Layer<S> for TraceLayer {
    type Service = TraceService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        TraceService { inner }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct TraceService<S> {
    inner: S,
}

impl<S, B> tower::Service<http::Request<B>> for TraceService<S>
where
    S: tower::Service<http::Request<B>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = tracing::instrument::Instrumented<S::Future>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let span = request_span(&request);
        let _entered = span.enter();
        self.inner.call(request).instrument(span.clone())
    }
}

/// The `rpc` span of `request`, a child of the caller's span if the request
/// names one.
fn request_span<B>(request: &http::Request<B>) -> tracing::Span {
    let path = request.uri().path();
    let parent = jj_server_common::telemetry::extract_context(request.headers());
    let Some(parent) = parent else {
        if path.starts_with("/jjfsd.v1alpha.") {
            // A call jjfsd makes on its own (see the module doc).
            return tracing::debug_span!("rpc", rpc.path = path);
        }
        return tracing::info_span!("rpc", rpc.path = path);
    };
    let span = tracing::info_span!("rpc", rpc.path = path);
    let _ = tracing_opentelemetry::OpenTelemetrySpanExt::set_parent(&span, parent);
    span
}

#[cfg(test)]
pub(crate) mod tests {
    use opentelemetry::trace::SpanId;
    use opentelemetry::trace::TraceId;
    use opentelemetry::trace::TracerProvider as _;
    use tracing_subscriber::layer::SubscriberExt as _;

    use super::*;

    /// Serializes the tests that set a subscriber: `tracing` caches each
    /// callsite's interest across all live subscribers, so a test's filter
    /// can be bypassed while another test's unfiltered subscriber is alive.
    static SUBSCRIBER_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    fn one_subscriber_at_a_time() -> tokio::sync::MutexGuard<'static, ()> {
        let guard = SUBSCRIBER_LOCK.blocking_lock();
        tracing::callsite::rebuild_interest_cache();
        guard
    }

    /// [`one_subscriber_at_a_time`], for a test on a runtime.
    pub(crate) async fn one_async_subscriber_at_a_time() -> tokio::sync::MutexGuard<'static, ()> {
        let guard = SUBSCRIBER_LOCK.lock().await;
        tracing::callsite::rebuild_interest_cache();
        guard
    }

    /// Only jj-daemon's spans, and other jj crates' spans without fields,
    /// leave the process.
    #[test]
    fn spans_that_may_hold_secrets_stay_in() {
        let _serial = one_subscriber_at_a_time();
        use tracing_subscriber::Layer as _;

        let exporter = opentelemetry_sdk::trace::InMemorySpanExporter::default();
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry().with(
            tracing_opentelemetry::layer()
                .with_tracer(provider.tracer("test"))
                .with_filter(tracing_subscriber::filter::filter_fn(exported)),
        );
        tracing::subscriber::with_default(subscriber, || {
            tracing::info_span!(target: "jj_daemon::telemetry", "rpc", rpc.path = "/x").in_scope(
                || {
                    tracing::info_span!(target: "jj_lib::repo", "no_fields").in_scope(|| ());
                    tracing::info_span!(target: "jj_cli::config", "reload_user_config", env = "TOKEN")
                        .in_scope(|| ());
                    tracing::info_span!(target: "jj_lib::git", "fetch", remote = "origin")
                        .in_scope(|| ());
                    tracing::info_span!(target: "h2::proto", "poll").in_scope(|| ());
                },
            );
        });
        provider.force_flush().unwrap();
        let mut names: Vec<_> = exporter
            .get_finished_spans()
            .unwrap()
            .into_iter()
            .map(|span| span.name.into_owned())
            .collect();
        names.sort();
        assert_eq!(names, ["no_fields", "rpc"]);
    }

    /// A message to jjfsd carries the trace context of the span it is sent
    /// in, and nothing outside a trace.
    #[test]
    fn messages_carry_the_current_spans_context() {
        let _serial = one_subscriber_at_a_time();
        assert!(current_trace_context().is_empty());
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
        tracing::subscriber::with_default(subscriber, || {
            use opentelemetry::trace::TraceContextExt as _;
            use tracing_opentelemetry::OpenTelemetrySpanExt as _;

            let span = tracing::info_span!("jjfsd snapshot");
            let context = span.context().span().span_context().clone();
            let carrier = span.in_scope(current_trace_context);
            assert_eq!(
                carrier.get("traceparent").map(String::as_str),
                Some(format!("00-{}-{}-01", context.trace_id(), context.span_id()).as_str())
            );
        });
    }

    /// A request with a `traceparent` is served in an `rpc` span of the
    /// caller's trace; the work it hands to another thread runs in that span.
    #[tokio::test]
    async fn requests_continue_the_callers_trace() {
        let _serial = one_async_subscriber_at_a_time().await;
        let exporter = opentelemetry_sdk::trace::InMemorySpanExporter::default();
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
        let _default = tracing::subscriber::set_default(subscriber);

        let inner = tower::service_fn(|_request: http::Request<()>| async {
            let work = in_current_span(|| {
                tracing::info_span!("blocking work").in_scope(|| ());
            });
            std::thread::scope(|scope| scope.spawn(work).join().unwrap());
            Ok::<_, std::convert::Infallible>(())
        });
        let mut service = tower::Layer::layer(&TraceLayer, inner);
        let request = http::Request::builder()
            .uri("/jj.daemon.v1alpha.QueryService/Query")
            .header(
                "traceparent",
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            )
            .body(())
            .unwrap();
        tower::ServiceExt::oneshot(&mut service, request)
            .await
            .unwrap();
        provider.force_flush().unwrap();

        let spans = exporter.get_finished_spans().unwrap();
        let rpc = spans.iter().find(|span| span.name == "rpc").unwrap();
        assert_eq!(
            rpc.span_context.trace_id(),
            TraceId::from_hex("4bf92f3577b34da6a3ce929d0e0e4736").unwrap()
        );
        assert_eq!(
            rpc.parent_span_id,
            SpanId::from_hex("00f067aa0ba902b7").unwrap()
        );
        let work = spans
            .iter()
            .find(|span| span.name == "blocking work")
            .unwrap();
        assert_eq!(work.parent_span_id, rpc.span_context.span_id());
    }

    /// The filter `install` uses, with the default directive (`info`) and
    /// without reading `JJ_LOG`.
    fn default_filter() -> impl tracing_subscriber::layer::Filter<tracing_subscriber::Registry> {
        use tracing_subscriber::filter::FilterExt as _;

        tracing_subscriber::EnvFilter::new("info")
            .and(tracing_subscriber::filter::filter_fn(exported))
    }

    /// jjfsd's calls without a `traceparent` are not exported, so a
    /// build on the mount does not make a one-span trace per file read; with
    /// one, they join the caller's trace.
    #[tokio::test]
    async fn object_reads_are_exported_only_in_a_callers_trace() {
        let _serial = one_async_subscriber_at_a_time().await;
        use tracing_subscriber::Layer as _;

        let exporter = opentelemetry_sdk::trace::InMemorySpanExporter::default();
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry().with(
            tracing_opentelemetry::layer()
                .with_tracer(provider.tracer("test"))
                .with_filter(default_filter()),
        );
        let _default = tracing::subscriber::set_default(subscriber);

        let inner = tower::service_fn(|_request: http::Request<()>| async {
            Ok::<_, std::convert::Infallible>(())
        });
        let mut service = tower::Layer::layer(&TraceLayer, inner);
        let read = |traceparent: Option<&str>| {
            let mut request = http::Request::builder().uri("/jjfsd.v1alpha.VfsObjects/ReadFile");
            if let Some(traceparent) = traceparent {
                request = request.header("traceparent", traceparent);
            }
            request.body(()).unwrap()
        };
        for _ in 0..3 {
            tower::ServiceExt::oneshot(&mut service, read(None))
                .await
                .unwrap();
        }
        provider.force_flush().unwrap();
        assert_eq!(exporter.get_finished_spans().unwrap(), []);

        let traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        tower::ServiceExt::oneshot(&mut service, read(Some(traceparent)))
            .await
            .unwrap();
        provider.force_flush().unwrap();
        let spans = exporter.get_finished_spans().unwrap();
        assert_eq!(spans.len(), 1, "{spans:?}");
        assert_eq!(
            spans[0].span_context.trace_id(),
            TraceId::from_hex("4bf92f3577b34da6a3ce929d0e0e4736").unwrap()
        );
    }

    /// A jj-server call made inside a span the export filter rejects (here
    /// jj-lib's `load_at`, which records its operation) still sends the `rpc`
    /// span's context: the rejected span is disabled, so it never becomes
    /// current (see the module doc).
    #[tokio::test]
    async fn calls_in_a_filtered_span_send_the_rpc_context() {
        let _serial = one_async_subscriber_at_a_time().await;
        use tracing_subscriber::Layer as _;

        let exporter = opentelemetry_sdk::trace::InMemorySpanExporter::default();
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry().with(
            tracing_opentelemetry::layer()
                .with_tracer(provider.tracer("test"))
                .with_filter(default_filter()),
        );
        let _default = tracing::subscriber::set_default(subscriber);

        let sent = std::sync::Arc::new(std::sync::Mutex::new(None));
        let inner = {
            let sent = sent.clone();
            tower::service_fn(move |_request: http::Request<()>| {
                let sent = sent.clone();
                async move {
                    tracing::info_span!(target: "jj_lib::repo", "load_at", op = 1).in_scope(|| {
                        let mut metadata = tonic_jj_server::metadata::MetadataMap::new();
                        jj_server_common::telemetry::inject_current_context(&mut metadata);
                        *sent.lock().unwrap() = metadata
                            .get("traceparent")
                            .map(|value| value.to_str().unwrap().to_owned());
                    });
                    Ok::<_, std::convert::Infallible>(())
                }
            })
        };
        let mut service = tower::Layer::layer(&TraceLayer, inner);
        let request = http::Request::builder()
            .uri("/jj.daemon.v1alpha.QueryService/Query")
            .header(
                "traceparent",
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            )
            .body(())
            .unwrap();
        tower::ServiceExt::oneshot(&mut service, request)
            .await
            .unwrap();
        provider.force_flush().unwrap();

        let spans = exporter.get_finished_spans().unwrap();
        let names: Vec<_> = spans.iter().map(|span| span.name.as_ref()).collect();
        assert_eq!(names, ["rpc"]);
        let rpc = &spans[0];
        let expected = format!(
            "00-{}-{}-01",
            rpc.span_context.trace_id(),
            rpc.span_context.span_id()
        );
        assert_eq!(sent.lock().unwrap().as_deref(), Some(expected.as_str()));
    }

    /// An `https://` endpoint is refused (the exporter has no TLS); the
    /// traces-specific variable wins over the general one, as in the SDK.
    #[test]
    fn https_endpoints_are_refused() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |name: &str| {
                pairs
                    .iter()
                    .find(|(key, _)| *key == name)
                    .map(|(_, value)| value.to_string())
            }
        };
        assert_eq!(https_endpoint(env(&[])), None);
        assert_eq!(
            https_endpoint(env(&[(
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                "http://localhost:4318"
            )])),
            None
        );
        assert_eq!(
            https_endpoint(env(&[(
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                "HTTPS://collector:4318"
            )])),
            Some("OTEL_EXPORTER_OTLP_ENDPOINT")
        );
        assert_eq!(
            https_endpoint(env(&[
                (
                    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
                    "http://localhost:4318/v1/traces"
                ),
                ("OTEL_EXPORTER_OTLP_ENDPOINT", "https://collector:4318"),
            ])),
            None
        );
    }
}
