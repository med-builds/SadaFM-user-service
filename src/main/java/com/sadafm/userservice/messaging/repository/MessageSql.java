package com.sadafm.userservice.messaging.repository;

/** Shared result shape, including redaction for deleted messages. */
final class MessageSql {
    private MessageSql() {}

    static final String PROJECTION = """
            message.id, message.conversation_id AS conversation_id, message.sequence,
            message.sender_id AS sender_id, message.client_message_id AS client_message_id,
            CASE WHEN message.deleted_at IS NULL THEN message.content ->> 'text' END AS text,
            message.created_at AS created_at,
            message.edited_at AS edited_at, message.deleted_at AS deleted_at,
            message.type AS kind,
            CASE WHEN message.deleted_at IS NULL THEN message.content ->> 'ref' END AS media_reference,
            CASE WHEN message.deleted_at IS NULL THEN message.content ->> 'url' END AS media_url,
            CASE WHEN message.deleted_at IS NULL THEN message.content ->> 'previewUrl' END AS preview_url,
            CASE WHEN message.deleted_at IS NULL THEN message.content ->> 'altText' END AS alt_text,
            CASE WHEN message.deleted_at IS NULL THEN (message.content ->> 'durationMs')::integer END AS duration_ms,
            CASE WHEN message.deleted_at IS NULL THEN message.content ->> 'mediaType' END AS media_type,
            CASE WHEN message.deleted_at IS NULL THEN (message.content -> 'waveform')::text END AS waveform_json,
            CASE WHEN message.deleted_at IS NULL THEN (message.content ->> 'gifWidth')::integer END AS gif_width,
            CASE WHEN message.deleted_at IS NULL THEN (message.content ->> 'gifHeight')::integer END AS gif_height,
            CASE WHEN message.deleted_at IS NULL THEN (message.content ->> 'previewWidth')::integer END AS preview_width,
            CASE WHEN message.deleted_at IS NULL THEN (message.content ->> 'previewHeight')::integer END AS preview_height
            """;
}

