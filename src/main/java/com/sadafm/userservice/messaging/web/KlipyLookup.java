package com.sadafm.userservice.messaging.web;

import com.sadafm.userservice.messaging.domain.MessagePayload;
import io.micronaut.context.annotation.Value;
import io.micronaut.serde.ObjectMapper;
import jakarta.inject.Singleton;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;

@Singleton
class KlipyLookup {
    private static final Pattern PICKER_SLUG_SUFFIX = Pattern.compile("[A-Za-z0-9]{1,32}");
    private static final int CACHE_CAPACITY = 256;
    private static final long CACHE_TTL_NANOS = Duration.ofMinutes(5).toNanos();
    private record Cached(MessagePayload payload, long expiresAt) {}

    private final Map<String, Cached> cache = new LinkedHashMap<>(16, .75f, true);
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private final ObjectMapper json;
    private final String key;

    KlipyLookup(ObjectMapper json, @Value("${sadafm.messaging.klipy.key:}") String key) {
        this.json = json;
        this.key = key;
    }

    boolean available() {
        return key.matches("[A-Za-z0-9_-]{4,128}");
    }

    Optional<MessagePayload> resolve(String slug) throws IOException, InterruptedException {
        if (!available() || !slug.matches("[A-Za-z0-9_-]{1,128}")) return Optional.empty();
        synchronized (cache) {
            var hit = cache.get(slug);
            if (hit != null) {
                if (hit.expiresAt() - System.nanoTime() > 0) return Optional.of(hit.payload());
                cache.remove(slug);
            }
        }
        var result = lookup(slug);
        result.ifPresent(payload -> {
            synchronized (cache) {
                cache.put(slug, new Cached(payload, System.nanoTime() + CACHE_TTL_NANOS));
                if (cache.size() > CACHE_CAPACITY) cache.remove(cache.keySet().iterator().next());
            }
        });
        return result;
    }

    private Optional<MessagePayload> lookup(String slug) throws IOException, InterruptedException {
        var request = HttpRequest.newBuilder(URI.create("https://api.klipy.com/api/v1/" + key + "/gifs/items?slugs=" + slug))
                .timeout(Duration.ofSeconds(4)).header("Accept", "application/json").GET().build();
        var response = http.send(request, HttpResponse.BodyHandlers.ofInputStream());
        try (var body = response.body()) {
            if (response.statusCode() != 200) throw new IOException("Provider unavailable");
            byte[] jsonBytes = body.readNBytes(131_073);
            if (jsonBytes.length > 131_072) throw new IOException("Provider response exceeded limits");
            Map<?, ?> result = json.readValue(jsonBytes, Map.class);
            if (!Boolean.TRUE.equals(result.get("result"))) return Optional.empty();
            Object rawData = result.get("data");
            Object items = rawData instanceof Map<?, ?> data ? data.get("data") : rawData;
            if (!(items instanceof List<?> list)) return Optional.empty();
            for (Object candidate : list) {
                if (!(candidate instanceof Map<?, ?> item) || !matchesRequestedSlug(slug, item.get("slug"))
                        || !(item.get("file") instanceof Map<?, ?> formats)) continue;
                String url = safeUrl(formats, "md", "gif");
                if (url == null) url = safeUrl(formats, "sm", "gif");
                if (url == null) continue;
                String preview = safeUrl(formats, "xs", "jpg");
                String title = item.get("title") instanceof String value && value.length() <= 200 ? value : null;
                return Optional.of(new MessagePayload("GIF", null, slug, url, preview, title, null, null));
            }
            return Optional.empty();
        }
    }

    static boolean matchesRequestedSlug(String requested, Object returned) {
        if (!(returned instanceof String canonical) || canonical.isEmpty()) return false;
        if (requested.equals(canonical)) return true;

        // Klipy's picker can append an opaque --token; the items API returns the canonical slug.
        int separator = requested.lastIndexOf("--");
        return separator == canonical.length()
                && requested.startsWith(canonical)
                && PICKER_SLUG_SUFFIX.matcher(requested.substring(separator + 2)).matches();
    }

    private static String safeUrl(Map<?, ?> formats, String size, String extension) {
        if (!(formats.get(size) instanceof Map<?, ?> variant)
                || !(variant.get(extension) instanceof Map<?, ?> file)
                || !(file.get("url") instanceof String url) || url.length() > 1024) return null;
        try {
            URI uri = URI.create(url);
            return "https".equals(uri.getScheme()) && "static.klipy.com".equals(uri.getHost())
                    && uri.getPort() == -1 && uri.getUserInfo() == null && uri.getPath().endsWith("." + extension)
                    ? url : null;
        } catch (IllegalArgumentException unsafe) {
            return null;
        }
    }
}
