package com.sadafm.userservice.messaging.web;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Bounded, pipe-only inspection using administrator-configured FFmpeg executables. */
final class VoiceAudioValidator {
    static final int MAX_DURATION_MS = 60_000;
    private static final int PCM_BYTES_PER_MS = 16; // Mono, 8 kHz, signed 16-bit PCM.
    private static final int DURATION_TOLERANCE_MS = 500; // Encoder priming, padding, and client timer jitter.
    private static final int TIMEOUT_SECONDS = 4;
    private static final List<String> INPUT_OPTIONS = List.of("-v", "error", "-protocol_whitelist", "pipe",
            "-probesize", "1048576", "-analyzeduration", "1000000", "-max_alloc", "16777216");

    enum Result { VALID, INVALID, UNAVAILABLE, BUSY }

    private final String probe;
    private final String decoder;
    private final boolean ready;
    private final Semaphore permits = new Semaphore(2);

    VoiceAudioValidator(boolean enabled, String probe, String decoder) {
        this.probe = probe;
        this.decoder = decoder;
        this.ready = enabled && versionMatches(probe, "ffprobe") && versionMatches(decoder, "ffmpeg");
    }

    boolean available() {
        return ready && executable(probe) && executable(decoder);
    }

    Result inspect(String mediaType, byte[] audio, int claimedMs) {
        if (!available()) return Result.UNAVAILABLE;
        var format = switch (mediaType) {
            case "audio/webm" -> new Format("matroska", "opus");
            case "audio/ogg" -> new Format("ogg", "opus");
            case "audio/mp4" -> new Format("mov", "aac");
            default -> null;
        };
        if (format == null || claimedMs <= 0 || claimedMs > MAX_DURATION_MS
                || audio.length < 12 || audio.length > 1_048_576
                || ("audio/webm".equals(mediaType) && !webmDocType(audio))) return Result.INVALID;
        if (!permits.tryAcquire()) return Result.BUSY;

        try {
            var streams = run(command(probe, INPUT_OPTIONS, "-f", format.demuxer(),
                    "-show_entries", "stream=codec_name,codec_type", "-of", "csv=p=0", "pipe:0"), audio, 256);
            if (streams == null || !new String(streams, StandardCharsets.US_ASCII).strip()
                    .equals(format.codec() + ",audio")) return Result.INVALID;

            var pcm = run(command(decoder, INPUT_OPTIONS,
                    "-nostdin", "-xerror", "-filter_threads", "1",
                    "-threads", "1", "-f", format.demuxer(), "-c:a", format.codec(), "-i", "pipe:0",
                    "-map", "0:0", "-vn", "-sn", "-dn", "-map_metadata", "-1",
                    "-ac", "1", "-af", "aresample=8000:async=1:first_pts=0",
                    "-c:a", "pcm_s16le", "-f", "s16le", "pipe:1"),
                    audio, MAX_DURATION_MS * PCM_BYTES_PER_MS);
            return pcm != null && pcm.length > 0 && pcm.length % 2 == 0
                    && Math.abs(pcm.length - claimedMs * PCM_BYTES_PER_MS)
                        <= DURATION_TOLERANCE_MS * PCM_BYTES_PER_MS ? Result.VALID : Result.INVALID;
        } catch (IOException unavailable) {
            return Result.UNAVAILABLE;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return Result.UNAVAILABLE;
        } finally {
            permits.release();
        }
    }

    private record Format(String demuxer, String codec) {}

    // FFmpeg exposes WebM and Matroska through the same demuxer. Require the exact EBML DocType.
    private static boolean webmDocType(byte[] bytes) {
        int position = 4; // The controller verifies the EBML magic before calling this validator.
        long size = vint(bytes, position, false);
        if (size < 1 || size > 1_024) return false;
        position += vintWidth(bytes[position]);
        long end = position + size;
        if (end > bytes.length) return false;
        boolean found = false;
        while (position < end) {
            long id = vint(bytes, position, true);
            if (id < 0) return false;
            position += vintWidth(bytes[position]);
            long length = vint(bytes, position, false);
            if (length < 0) return false;
            position += vintWidth(bytes[position]);
            if (length > end - position) return false;
            if (id == 0x4282) {
                if (found || length != 4 || bytes[position] != 'w' || bytes[position + 1] != 'e'
                        || bytes[position + 2] != 'b' || bytes[position + 3] != 'm') return false;
                found = true;
            }
            position += (int) length;
        }
        return found;
    }

    private static int vintWidth(byte first) {
        return Integer.numberOfLeadingZeros(Byte.toUnsignedInt(first)) - 23;
    }

    private static long vint(byte[] bytes, int position, boolean id) {
        if (position >= bytes.length) return -1;
        int width = vintWidth(bytes[position]);
        if (width > (id ? 4 : 8) || position + width > bytes.length) return -1;
        int marker = 0x80 >>> (width - 1);
        long value = Byte.toUnsignedInt(bytes[position]) & (id ? 0xff : marker - 1);
        for (int i = 1; i < width; i++) value = (value << 8) | Byte.toUnsignedInt(bytes[position + i]);
        return !id && value == (1L << (7 * width)) - 1 ? -1 : value;
    }

    private static boolean executable(String executable) {
        try {
            var path = Path.of(executable);
            return path.isAbsolute() && Files.isRegularFile(path) && Files.isExecutable(path);
        } catch (IllegalArgumentException ex) {
            return false;
        }
    }

    private static boolean versionMatches(String executable, String program) {
        if (!executable(executable)) return false;
        try {
            var version = run(List.of(executable, "-version"), new byte[0], 16_384);
            return version != null && new String(version, StandardCharsets.US_ASCII).startsWith(program + " version ");
        } catch (IOException unavailable) {
            return false;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static List<String> command(String executable, List<String> options, String... tail) {
        var args = new ArrayList<String>();
        args.add(executable);
        args.addAll(options);
        args.addAll(List.of(tail));
        return args;
    }

    private static byte[] run(List<String> args, byte[] audio, int maxOutput)
            throws IOException, InterruptedException {
        var builder = new ProcessBuilder(args).redirectError(ProcessBuilder.Redirect.DISCARD);
        builder.environment().clear(); // The decoder should not inherit application credentials or FFmpeg option env.
        var process = builder.start();
        try {
            var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
            // Drain output and supply input concurrently: neither pipe may block the deadline-owning thread.
            var output = new FutureTask<byte[]>(() -> {
                try (var stdout = process.getInputStream()) {
                    byte[] data = stdout.readNBytes(maxOutput + 1);
                    if (data.length > maxOutput) {
                        process.destroyForcibly();
                        return null;
                    }
                    return data;
                }
            });
            Thread.startVirtualThread(output);
            Thread.startVirtualThread(() -> {
                try (var stdin = process.getOutputStream()) {
                    stdin.write(audio);
                } catch (IOException closed) {
                    // A probe may close stdin after finding stream metadata. Trust the exit status and output.
                }
            });
            if (!process.waitFor(TIMEOUT_SECONDS, TimeUnit.SECONDS) || process.exitValue() != 0) return null;
            return output.get(Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (ExecutionException | TimeoutException failure) {
            return null;
        } finally {
            if (process.isAlive()) process.destroyForcibly();
        }
    }
}
