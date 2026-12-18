package com.sadafm.userservice.dm.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.micronaut.serde.annotation.Serdeable;

import java.util.List;

@Serdeable
public record ThreadChangesResponse(@JsonInclude(JsonInclude.Include.ALWAYS) List<ThreadChange> items,
    long nextSequence, boolean hasMore, boolean resetRequired,
    @JsonInclude(JsonInclude.Include.ALWAYS) List<MessageResponse> updates) {
    public ThreadChangesResponse(List<ThreadChange> items, long nextSequence, boolean hasMore, boolean resetRequired) {
        this(items, nextSequence, hasMore, resetRequired, List.of());
    }
}
