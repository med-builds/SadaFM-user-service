package com.sadafm.userservice.dm.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;
import java.util.List;

@Serdeable
public record CursorSlice<T>(
    @JsonInclude(JsonInclude.Include.ALWAYS) List<T> items,
    boolean hasMore,
    @Nullable String nextCursor
) {}
