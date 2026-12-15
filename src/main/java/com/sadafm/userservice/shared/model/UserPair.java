package com.sadafm.userservice.shared.model;

import java.util.UUID;

/** Canonical UUID pair in PostgreSQL's unsigned byte order. */
public record UserPair(UUID low, UUID high) {
    public UserPair {
        if (compare(low, high) >= 0) {
            throw new IllegalArgumentException("A user pair must contain two distinct ordered UUIDs");
        }
    }

    public static UserPair of(UUID first, UUID second) {
        return compare(first, second) < 0 ? new UserPair(first, second) : new UserPair(second, first);
    }

    private static int compare(UUID first, UUID second) {
        int highOrder = Long.compareUnsigned(first.getMostSignificantBits(), second.getMostSignificantBits());
        return highOrder != 0 ? highOrder
                : Long.compareUnsigned(first.getLeastSignificantBits(), second.getLeastSignificantBits());
    }
}
