package com.sadafm.userservice.dm.config;

import io.micronaut.context.annotation.ConfigurationProperties;
import io.micronaut.context.annotation.Context;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.core.bind.annotation.Bindable;
import jakarta.validation.constraints.Positive;
import java.net.URI;
import java.time.Duration;
import java.util.Set;

@Context
@ConfigurationProperties("jtalk.dm")
public record DmConfig(
    @Bindable(defaultValue = "PT15M") Duration editWindow,
    @Bindable(defaultValue = "PT5M") Duration uploadUrlTtl,
    @Bindable(defaultValue = "PT15M") Duration downloadUrlTtl,
    @Bindable(defaultValue = "PT45S") Duration pushCooldown,
    @Bindable(defaultValue = "P30D") Duration tombstoneRetention,
    @Bindable(defaultValue = "P14D") Duration requestLifetime,
    @Bindable(defaultValue = "P30D") Duration declineCooldown,
    @Bindable(defaultValue = "3") @Positive int maxPendingRequestMessages,
    @Bindable(defaultValue = "120000") @Positive int maxVoiceDurationMs,
    @Bindable(defaultValue = "5242880") @Positive long maxVoiceBytes,
    @Bindable(defaultValue = "10") @Positive int maxColdThreadsPerHour,
    @Bindable(defaultValue = "20") @Positive int maxMessagesPerMinute,
    @Bindable(defaultValue = "3") @Positive int maxBurstPerFiveSeconds,
    @Nullable String s3Bucket,
    @Bindable(defaultValue = "us-east-1") String s3Region,
    @Nullable String s3Endpoint,
    @Nullable Set<String> klipyCdnHosts
) {
    public DmConfig {
        for (Duration duration : new Duration[]{editWindow, uploadUrlTtl, downloadUrlTtl, pushCooldown, tombstoneRetention, requestLifetime, declineCooldown}) {
            if (duration == null || duration.isNegative() || duration.isZero()) {
                throw new IllegalArgumentException("DM durations must be positive");
            }
        }
        if (pushCooldown.toSeconds() == 0) throw new IllegalArgumentException("DM push cooldown must be at least one second");
        if (s3Region.isBlank()) throw new IllegalArgumentException("DM storage region cannot be blank");
        if (s3Endpoint != null && !s3Endpoint.isBlank()) {
            URI endpoint = URI.create(s3Endpoint);
            if (endpoint.getHost() == null || endpoint.getUserInfo() != null ||
                    !("https".equalsIgnoreCase(endpoint.getScheme()) || "http".equalsIgnoreCase(endpoint.getScheme()))) {
                throw new IllegalArgumentException("DM storage endpoint must be an HTTP(S) URL");
            }
        }
        klipyCdnHosts = (klipyCdnHosts == null || klipyCdnHosts.isEmpty())
            ? Set.of("media.klipy.com", "cdn.klipy.com", "static.klipy.com")
            : Set.copyOf(klipyCdnHosts);
    }
}
