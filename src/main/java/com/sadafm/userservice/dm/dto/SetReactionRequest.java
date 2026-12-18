package com.sadafm.userservice.dm.dto;

import io.micronaut.serde.annotation.Serdeable;
import io.micronaut.core.annotation.Nullable;
import jakarta.validation.constraints.Pattern;

@Serdeable
public record SetReactionRequest(@Nullable @Pattern(regexp = "❤️|👍|😂|👏|😊|🔥|😮|😢|🙏") String emoji) {}
