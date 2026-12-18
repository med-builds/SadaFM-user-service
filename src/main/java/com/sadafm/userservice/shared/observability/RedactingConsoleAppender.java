package com.sadafm.userservice.shared.observability;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.LoggingEvent;
import ch.qos.logback.core.ConsoleAppender;

/**
 * Console appender that redacts raw Auth0 subjects, tokens, emails, and presigned URLs
 * before writing JSON logs to STDOUT while preserving MDC trace/span correlation.
 */
public class RedactingConsoleAppender extends ConsoleAppender<ILoggingEvent> {

    @Override
    protected void append(ILoggingEvent event) {
        if (event == null) {
            return;
        }
        LoggingEvent copy = new LoggingEvent();
        copy.setLoggerName(event.getLoggerName());
        copy.setLevel(event.getLevel() != null ? event.getLevel() : Level.INFO);
        copy.setThreadName(event.getThreadName());
        copy.setTimeStamp(event.getTimeStamp());
        String message = RedactingOpenTelemetryAppender.redact(event.getFormattedMessage());
        if (event.getThrowableProxy() != null) {
            String className = event.getThrowableProxy().getClassName();
            int dot = className == null ? -1 : className.lastIndexOf('.');
            String simple = className == null ? "unknown" : (dot >= 0 ? className.substring(dot + 1) : className);
            message = message + " [exception: " + simple + "]";
        }
        copy.setMessage(message);
        copy.setArgumentArray(new Object[0]);
        copy.setMDCPropertyMap(event.getMDCPropertyMap());
        super.append(copy);
    }
}
