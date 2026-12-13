package com.sadafm.userservice.shared.observability;

import io.micronaut.context.annotation.Requires;
import io.micronaut.context.annotation.Value;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.api.trace.TraceStateBuilder;
import io.opentelemetry.context.Context;
import io.opentelemetry.sdk.trace.data.LinkData;
import io.opentelemetry.sdk.trace.samplers.Sampler;
import io.opentelemetry.sdk.trace.samplers.SamplingDecision;
import io.opentelemetry.sdk.trace.samplers.SamplingResult;
import jakarta.inject.Singleton;

import java.util.List;

/**
 * Head sampler: {@code parentBased(traceIdRatioBased(ratio))}, with DROP
 * upgraded to RECORD_ONLY.
 *
 * <p>Micronaut's {@code DefaultOpenTelemetryFactory} accepts an optional
 * {@link Sampler} bean and installs it on the autoconfigured SDK, so simply
 * declaring this bean replaces the {@code otel.traces.sampler} autoconfigure
 * sampler. The ratio still comes from {@code otel.traces.sampler.arg}
 * (env {@code OTEL_TRACES_SAMPLER_ARG}, default 0.1 in application.yml).
 * Set {@code RECORD_ONLY_SAMPLER_ENABLED=false} to remove this bean and fall
 * back to the plain {@code OTEL_TRACES_SAMPLER} autoconfigure sampler.
 *
 * <p>Honest limitation: this does <b>not</b> retain error traces. A head
 * sampler decides when a span starts, before the outcome (error status,
 * latency) exists, so at ratio 0.1 roughly 10% of error traces are sampled
 * and exported and the rest are not. RECORD_ONLY only means the span is
 * recorded in this process and seen by local {@code SpanProcessor}s; the
 * sampled flag stays unset, so the batch exporter still does not export it
 * and downstream services still see an unsampled parent. What it buys today
 * is local span data (events/exceptions, log correlation) for every trace
 * and the seam a future in-process error-span processor would need.
 * Guaranteeing error traces requires tail sampling after the trace
 * completes (Grafana Alloy / OpenTelemetry Collector {@code tail_sampling},
 * or Grafana Cloud Adaptive Traces) with head sampling raised so the tail
 * sampler actually receives the traces.
 *
 * <p>Cost: every span is recorded locally even when not exported. At
 * SadaFM's traffic that is negligible; revisit before raising traffic or
 * the ratio.
 *
 * <p>Keep this class identical in live-communication-service (package name
 * aside) so both services sample the same way.
 */
@Singleton
@Requires(property = "sadafm.observability.record-only-sampler.enabled", value = "true")
public class ErrorAwareTraceSampler implements Sampler {

    private final Sampler delegate;

    public ErrorAwareTraceSampler(@Value("${otel.traces.sampler.arg:0.1}") double ratio) {
        double clamped = Math.max(0.0, Math.min(1.0, ratio));
        this.delegate = Sampler.parentBased(Sampler.traceIdRatioBased(clamped));
    }

    @Override
    public SamplingResult shouldSample(Context parentContext, String traceId, String name,
                                       SpanKind spanKind, Attributes attributes,
                                       List<LinkData> parentLinks) {
        SamplingResult result = delegate.shouldSample(
                parentContext, traceId, name, spanKind, attributes, parentLinks);
        if (result.getDecision() != SamplingDecision.DROP) {
            return result;
        }
        // TraceState has no public constructor (in particular none taking a
        // Map): build it via TraceState.builder().put(...).build(), copying
        // the parent entries so propagation state is preserved.
        TraceStateBuilder traceState = TraceState.builder();
        Span.fromContext(parentContext).getSpanContext().getTraceState()
                .forEach(traceState::put);
        return SamplingResult.create(
                SamplingDecision.RECORD_ONLY, result.getAttributes(), traceState.build());
    }

    @Override
    public String getDescription() {
        return "ErrorAwareTraceSampler{recordOnly(" + delegate.getDescription() + ")}";
    }
}
