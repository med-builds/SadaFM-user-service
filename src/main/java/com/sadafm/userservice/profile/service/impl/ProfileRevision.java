package com.sadafm.userservice.profile.service.impl;

import com.sadafm.userservice.profile.dto.UserProfileResponse;
import com.sadafm.userservice.shared.config.ProblemType;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;

/** A content revision of the owner's mutable profile, not its dynamic social/catalogue data. */
final class ProfileRevision {
    private ProfileRevision() {}

    static UserProfileResponse stamp(UserProfileResponse profile) {
        return profile.withProfileRevision(of(profile));
    }

    static void require(UserProfileResponse profile, String expected) {
        if (!of(profile).equals(expected)) {
            throw ProblemType.PROFILE_CHANGED.because("The profile changed since it was read");
        }
    }

    static String of(UserProfileResponse profile) {
        try {
            var bytes = new ByteArrayOutputStream();
            try (var out = new DataOutputStream(bytes)) {
                value(out, profile.id().toString());
                value(out, profile.createdAt().toString());
                value(out, profile.username());
                value(out, profile.displayName());
                value(out, profile.bio());
                value(out, profile.avatarUrl());
                value(out, profile.countryCode());
                value(out, profile.nativeLanguage());
                value(out, profile.gender() == null ? null : profile.gender().name());
                values(out, profile.nativeLanguages());
                values(out, profile.learningLanguages().stream()
                        .map(row -> row.languageCode() + ":" + row.proficiencyLevel().name()).toList());
                values(out, profile.interests().stream().map(Enum::name).toList());
                values(out, profile.learningObjectives().stream().map(Enum::name).toList());
                values(out, profile.availability().stream()
                        .map(row -> row.dayOfWeek() + ":" + row.slot().name()).toList());
                value(out, profile.timezone());
            }
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()));
        } catch (IOException | NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("Could not calculate profile revision", impossible);
        }
    }

    private static void values(DataOutputStream out, List<String> values) throws IOException {
        out.writeInt(values.size());
        for (String value : values.stream().sorted().toList()) value(out, value);
    }

    private static void value(DataOutputStream out, String value) throws IOException {
        out.writeBoolean(value != null);
        if (value != null) out.writeUTF(value);
    }
}
