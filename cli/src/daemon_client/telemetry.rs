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

//! OpenTelemetry spans for jj's path in a jj-daemon workspace.
//!
//! When `OTEL_EXPORTER_OTLP_ENDPOINT` (or
//! `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`) names an OTLP/HTTP collector, the
//! command runs in a `jj` span that is exported there, and every request to
//! jj-daemon carries that span's W3C `traceparent`: jj-daemon's spans, and
//! jj-server's below them, join jj's trace. Otherwise nothing changes.
//!
//! The `jj` span continues the trace that the `TRACEPARENT` environment
//! variable (and `TRACESTATE`) names, if it parses, so a script that runs
//! several commands, such as a benchmark runner, can put them all in its
//! own trace. Its sampled flag is kept: with `-00`, nothing of the command
//! is exported, by jj or by jj-daemon. Like the rest, this needs an OTLP
//! endpoint: without one, `TRACEPARENT` is not read and nothing is sent to
//! jj-daemon. `OTEL_RESOURCE_ATTRIBUTES` is added to the exported resource.
//! `OTEL_TRACES_SAMPLER` is ignored (see [`sampler`]). The exporter has no
//! TLS, so an `https://` endpoint is refused with a warning: the collector is
//! meant to run on the same machine or on a private network.

use std::time::Duration;

use opentelemetry::propagation::Extractor;
use opentelemetry::propagation::Injector;
use opentelemetry::propagation::TextMapPropagator as _;
use opentelemetry::trace::TraceContextExt as _;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use tonic::metadata::MetadataKey;
use tonic::metadata::MetadataMap;
use tonic::metadata::MetadataValue;
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

/// How long jj waits at exit for the collector to take the command's span.
/// Losing a span is cheaper than a slow prompt: the SDK's default, 5 s, would
/// hold up every command while the collector is down or stalls.
const EXPORT_TIMEOUT: Duration = Duration::from_millis(500);

/// Exports the spans that are left when dropped, at exit.
pub(super) struct Guard(opentelemetry_sdk::trace::SdkTracerProvider);

impl Drop for Guard {
    fn drop(&mut self) {
        // As jj exits: a collector that is down must not hold it up, and
        // isn't worth an error.
        self.0.shutdown_with_timeout(EXPORT_TIMEOUT).ok();
    }
}

/// If an OTLP endpoint is configured: installs the global `tracing`
/// subscriber that exports the command's span, and nothing else (see
/// [`exported`]), and has every request to jj-daemon carry that span's trace
/// context. Returns the guard to drop at exit, outside any async runtime:
/// the exporter blocks.
///
/// The exporter speaks OTLP over HTTP (port 4318), whatever
/// `OTEL_EXPORTER_OTLP_PROTOCOL` says. At exit, a collector that
/// doesn't answer can hold jj up for [`EXPORT_TIMEOUT`]; the span is then
/// lost.
pub(super) fn install() -> Option<Guard> {
    use tracing_subscriber::Layer as _;
    use tracing_subscriber::layer::SubscriberExt as _;

    let configured = [
        "OTEL_EXPORTER_OTLP_ENDPOINT",
        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
    ]
    .iter()
    .any(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()));
    if !configured {
        return None;
    }
    if let Some(variable) = https_endpoint(|name| std::env::var(name).ok()) {
        eprintln!(
            "jj: not exporting spans: {variable} is an https:// endpoint, and only http:// is \
             supported; run a collector on this machine and point OTEL_EXPORTER_OTLP_ENDPOINT at \
             it"
        );
        return None;
    }
    // A collector that can't be configured costs the trace, not the command.
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .build()
        .ok()?;
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .with_sampler(sampler())
        .with_resource(
            opentelemetry_sdk::Resource::builder()
                .with_service_name("jj")
                .build(),
        )
        .build();
    let layer = tracing_opentelemetry::layer()
        .with_tracer(provider.tracer("jj"))
        .with_filter(tracing_subscriber::filter::filter_fn(exported));
    let guard = Guard(provider);
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(layer)).ok()?;
    jj_cli_lib::set_request_hook(inject_current_context);
    Some(guard)
}

/// Every command is traced, unless `TRACEPARENT` says that its trace is not
/// sampled. Setting it here overrides `OTEL_TRACES_SAMPLER`: jj-daemon and
/// jjfsd, which often run with the same environment, want
/// `parentbased_always_off` there, to trace commands but not their own
/// background work, and with it jj would start no trace for them to continue.
fn sampler() -> opentelemetry_sdk::trace::Sampler {
    use opentelemetry_sdk::trace::Sampler;
    Sampler::ParentBased(Box::new(Sampler::AlwaysOn))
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

/// Makes the trace that `TRACEPARENT` (and `TRACESTATE`) names the parent of
/// `span`, if it parses; `var` reads the environment. A bad value is
/// ignored: it costs the link to the caller's trace, not the command.
pub(super) fn set_parent_from_environment(
    span: &tracing::Span,
    var: impl Fn(&str) -> Option<String>,
) {
    let extractor = EnvironmentExtractor {
        traceparent: var("TRACEPARENT"),
        tracestate: var("TRACESTATE"),
    };
    let context = TraceContextPropagator::new().extract(&extractor);
    if context.span().span_context().is_valid() {
        let _ = span.set_parent(context);
    }
}

/// `TRACEPARENT` and `TRACESTATE`, under the header names the propagator
/// reads.
struct EnvironmentExtractor {
    traceparent: Option<String>,
    tracestate: Option<String>,
}

impl Extractor for EnvironmentExtractor {
    fn get(&self, key: &str) -> Option<&str> {
        match key {
            "traceparent" => self.traceparent.as_deref(),
            "tracestate" => self.tracestate.as_deref(),
            _ => None,
        }
    }

    fn keys(&self) -> Vec<&str> {
        vec!["traceparent", "tracestate"]
    }
}

/// Whether spans and events of this kind may leave the process: only the
/// command's span, which `run_if_daemon_workspace` opens. Other spans of
/// jj-cli record their arguments, and some of those are secrets, such as
/// `reload_user_config`, which records the whole environment.
fn exported(metadata: &tracing::Metadata<'_>) -> bool {
    metadata.is_span() && metadata.name() == "jj" && metadata.target() == "jj_cli::daemon_client"
}

/// Adds the current span's trace context to `metadata`, if it has one.
fn inject_current_context(metadata: &mut MetadataMap) {
    let context = tracing::Span::current().context();
    if !context.span().span_context().is_valid() {
        return;
    }
    TraceContextPropagator::new().inject_context(&context, &mut MetadataInjector(metadata));
}

struct MetadataInjector<'a>(&'a mut MetadataMap);

impl Injector for MetadataInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        if let (Ok(key), Ok(value)) = (
            MetadataKey::from_bytes(key.as_bytes()),
            MetadataValue::try_from(value.as_str()),
        ) {
            self.0.insert(key, value);
        }
    }
}

#[cfg(test)]
mod tests {
    use tracing_subscriber::layer::SubscriberExt as _;

    use super::*;

    #[test]
    fn test_only_the_commands_span_leaves() {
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
            tracing::info_span!(target: "jj_cli::daemon_client", "jj", jj.command = "log").in_scope(
                || {
                    tracing::info_span!(target: "jj_cli::config", "reload_user_config", env = "TOKEN")
                        .in_scope(|| ());
                    tracing::info_span!(target: "jj_cli::ui", "finalize_pager").in_scope(|| ());
                    tracing::warn!("not sent");
                },
            );
        });
        provider.force_flush().unwrap();
        let spans = exporter.get_finished_spans().unwrap();
        let names: Vec<_> = spans.iter().map(|span| span.name.as_ref()).collect();
        assert_eq!(names, ["jj"]);
        assert!(spans[0].events.is_empty(), "{:?}", spans[0].events);
    }

    #[test]
    fn test_nothing_is_sent_outside_a_trace() {
        let mut metadata = MetadataMap::new();
        tracing::info_span!("jj").in_scope(|| inject_current_context(&mut metadata));
        assert!(metadata.is_empty(), "{metadata:?}");
    }

    #[test]
    fn test_requests_carry_the_current_spans_trace() {
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!("jj");
            let context = span.context().span().span_context().clone();
            let mut metadata = MetadataMap::new();
            span.in_scope(|| inject_current_context(&mut metadata));
            let traceparent = metadata.get("traceparent").unwrap().to_str().unwrap();
            assert_eq!(
                traceparent,
                format!("00-{}-{}-01", context.trace_id(), context.span_id())
            );
        });
    }

    /// The environment of a test: `pairs`, and nothing else.
    fn env(pairs: &'static [(&'static str, &'static str)]) -> impl Fn(&str) -> Option<String> {
        move |name| {
            pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.to_string())
        }
    }

    /// The `traceparent` a request sent in the command's span carries, and
    /// the command's span, with the parent `var` names.
    fn command_span_with_parent(
        var: impl Fn(&str) -> Option<String>,
    ) -> (String, opentelemetry_sdk::trace::SpanData) {
        let (traceparent, span) = command_span_with_parent_sampled(var);
        (traceparent, span.expect("the command's span is exported"))
    }

    /// As [`command_span_with_parent`], with `None` if the span is not
    /// exported.
    fn command_span_with_parent_sampled(
        var: impl Fn(&str) -> Option<String>,
    ) -> (String, Option<opentelemetry_sdk::trace::SpanData>) {
        let exporter = opentelemetry_sdk::trace::InMemorySpanExporter::default();
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
        let mut metadata = MetadataMap::new();
        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!("jj");
            set_parent_from_environment(&span, var);
            span.in_scope(|| inject_current_context(&mut metadata));
        });
        provider.force_flush().unwrap();
        let mut spans = exporter.get_finished_spans().unwrap();
        assert!(spans.len() <= 1, "{spans:?}");
        let traceparent = metadata.get("traceparent").unwrap().to_str().unwrap();
        (traceparent.to_owned(), spans.pop())
    }

    /// With `TRACEPARENT` set (by a benchmark runner, say), the command's span
    /// joins that trace, and so do the requests it sends to jj-daemon.
    #[test]
    fn test_traceparent_from_the_environment_is_the_parent() {
        let (traceparent, span) = command_span_with_parent(env(&[
            (
                "TRACEPARENT",
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            ),
            ("TRACESTATE", "vendor=value"),
        ]));
        assert_eq!(
            span.span_context.trace_id().to_string(),
            "4bf92f3577b34da6a3ce929d0e0e4736"
        );
        assert_eq!(span.parent_span_id.to_string(), "00f067aa0ba902b7");
        assert_eq!(span.span_context.trace_state().header(), "vendor=value");
        assert_eq!(
            traceparent,
            format!(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-{}-01",
                span.span_context.span_id()
            )
        );
    }

    /// Without `TRACEPARENT`, or with one that doesn't parse, the command's
    /// span starts a trace of its own.
    #[test]
    fn test_no_or_bad_traceparent_starts_a_new_trace() {
        for var in [
            env(&[]),
            env(&[("TRACEPARENT", "not a traceparent")]),
            env(&[(
                "TRACEPARENT",
                "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
            )]),
        ] {
            let (traceparent, span) = command_span_with_parent(var);
            assert_eq!(
                span.parent_span_id,
                opentelemetry::trace::SpanId::INVALID,
                "{span:?}"
            );
            assert_ne!(
                span.span_context.trace_id().to_string(),
                "4bf92f3577b34da6a3ce929d0e0e4736"
            );
            assert!(
                traceparent.contains(&span.span_context.trace_id().to_string()),
                "{traceparent}"
            );
        }
    }

    /// An `https://` endpoint is refused (the exporter has no TLS); the
    /// traces-specific variable wins over the general one, as in the SDK.
    #[test]
    fn test_https_endpoints_are_refused() {
        assert_eq!(https_endpoint(env(&[])), None);
        assert_eq!(
            https_endpoint(env(&[(
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                "http://localhost:4318"
            )])),
            None
        );
        assert_eq!(
            https_endpoint(env(&[("OTEL_EXPORTER_OTLP_ENDPOINT", "https://collector")])),
            Some("OTEL_EXPORTER_OTLP_ENDPOINT")
        );
        assert_eq!(
            https_endpoint(env(&[
                (
                    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
                    "http://localhost:4318/v1/traces"
                ),
                ("OTEL_EXPORTER_OTLP_ENDPOINT", "https://collector"),
            ])),
            None
        );
    }

    /// A `TRACEPARENT` whose sampled flag is off keeps the command out of the
    /// export, and tells jj-daemon so.
    #[test]
    fn test_an_unsampled_traceparent_is_honoured() {
        let (traceparent, span) = command_span_with_parent_sampled(env(&[(
            "TRACEPARENT",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00",
        )]));
        assert!(span.is_none(), "{span:?}");
        assert!(
            traceparent.starts_with("00-4bf92f3577b34da6a3ce929d0e0e4736-")
                && traceparent.ends_with("-00"),
            "{traceparent}"
        );
    }
}
