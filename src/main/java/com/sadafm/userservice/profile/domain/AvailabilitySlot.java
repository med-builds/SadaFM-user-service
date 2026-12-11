package com.sadafm.userservice.profile.domain;

/** A local wall-clock window when a user is usually free to talk, in their own timezone. */
public enum AvailabilitySlot {
    MORNING(7, 12),
    AFTERNOON(12, 18),
    EVENING(18, 23),
    /** Crosses midnight: 23:00 to 07:00 the next day. */
    NIGHT(23, 31);

    private final int startHour;
    private final int endHour;

    AvailabilitySlot(int startHour, int endHour) {
        this.startHour = startHour;
        this.endHour = endHour;
    }

    public int startHour() {
        return startHour;
    }

    /** May exceed 24 for {@link #NIGHT}; callers wrap it into the next day. */
    public int endHour() {
        return endHour;
    }
}
