package com.sadafm.userservice.shared.observability;

import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.context.Context;
import io.opentelemetry.sdk.trace.samplers.SamplingDecision;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ErrorAwareTraceSamplerTest {

    private static final String TRACE_ID = "1234567890abcdef1234567890abcdef";

    private static SamplingDecision decide(ErrorAwareTraceSampler sampler, Context parent) {
        return sampler.shouldSample(parent, TRACE_ID, "GET /api/v1/users/me",
                SpanKind.SERVER, Attributes.empty(), List.of()).getDecision();
    }

    private static Context parentWithFlags(TraceFlags flags) {
        SpanContext parent = SpanContext.create(
                TRACE_ID, "1234567890abcdef", flags, TraceState.getDefault());
        return Context.root().with(Span.wrap(parent));
    }

    @Test
    void unsampledRootIsRecordedButNotExported() {
        // Ratio 0: the delegate drops every root; the upgrade is RECORD_ONLY,
        // never RECORD_AND_SAMPLE, so nothing extra is exported.
        assertEquals(SamplingDecision.RECORD_ONLY,
                decide(new ErrorAwareTraceSampler(0.0), Context.root()));
    }

    @Test
    void sampledRootIsRecordedAndSampled() {
        assertEquals(SamplingDecision.RECORD_AND_SAMPLE,
                decide(new ErrorAwareTraceSampler(1.0), Context.root()));
    }

    @Test
    void sampledParentIsFollowedEvenAtRatioZero() {
        assertEquals(SamplingDecision.RECORD_AND_SAMPLE,
                decide(new ErrorAwareTraceSampler(0.0), parentWithFlags(TraceFlags.getSampled())));
    }

    @Test
    void parentTraceStateIsPreservedOnRecordOnly() {
        TraceState state = TraceState.builder().put("vendor", "value").build();
        SpanContext parent = SpanContext.create(
                TRACE_ID, "1234567890abcdef", TraceFlags.getDefault(), state);
        Context context = Context.root().with(Span.wrap(parent));
        var result = new ErrorAwareTraceSampler(1.0).shouldSample(context, TRACE_ID,
                "GET /api/v1/users/me", SpanKind.SERVER, Attributes.empty(), List.of());
        assertEquals(SamplingDecision.RECORD_ONLY, result.getDecision());
        assertEquals("value", result.getUpdatedTraceState(state).get("vendor"));
    }

    @Test
    void unsampledParentIsRecordedOnly() {
        assertEquals(SamplingDecision.RECORD_ONLY,
                decide(new ErrorAwareTraceSampler(1.0), parentWithFlags(TraceFlags.getDefault())));
    }
}
