package com.sadafm.userservice.shared.realtime;

import java.util.UUID;

/** Emitted synchronously inside the transaction that changed a block relationship. */
public record SocialRestrictionChanged(UUID first, UUID second) {}
