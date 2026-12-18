package com.sadafm.userservice.shared.observability;

import io.micronaut.context.annotation.ConfigurationProperties;
import io.micronaut.core.bind.annotation.Bindable;

@ConfigurationProperties("otel.traces.sampler")
public record TraceSamplerProperties(
        @Bindable(defaultValue = "0.1") double arg) {
}
