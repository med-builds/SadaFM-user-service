-- Richer profiles: curated interests and learning objectives (one row per choice, like user_languages),
-- plus weekly conversation availability in the user's own timezone. Codes are validated by the enums
-- in profile/domain and mirrored by the CHECK lists below; keep the three in step.
ALTER TABLE user_service.users
    ADD COLUMN timezone VARCHAR(64);

CREATE TABLE user_service.user_interests (
    id            UUID        PRIMARY KEY,
    user_id       UUID        NOT NULL REFERENCES user_service.users (id) ON DELETE CASCADE,
    interest_code VARCHAR(32) NOT NULL CHECK (interest_code IN (
        'MUSIC', 'FILM_TV', 'BOOKS', 'SPORT', 'FOOTBALL', 'RUNNING', 'COOKING', 'TRAVEL',
        'TECHNOLOGY', 'SCIENCE', 'HISTORY', 'ART', 'PHOTOGRAPHY', 'GAMING', 'BUSINESS',
        'CAREER', 'EDUCATION', 'FAMILY', 'NATURE', 'FASHION', 'COMEDY', 'NEWS_POLITICS',
        'RELIGION_CULTURE', 'HEALTH_FITNESS')),
    UNIQUE (user_id, interest_code)
);

CREATE TABLE user_service.user_learning_objectives (
    id             UUID        PRIMARY KEY,
    user_id        UUID        NOT NULL REFERENCES user_service.users (id) ON DELETE CASCADE,
    objective_code VARCHAR(32) NOT NULL CHECK (objective_code IN (
        'TRAVEL', 'WORK', 'STUDY_EXAMS', 'MOVING_ABROAD', 'FAMILY_FRIENDS',
        'CULTURE_MEDIA', 'CONFIDENCE_SPEAKING', 'JUST_FOR_FUN')),
    UNIQUE (user_id, objective_code)
);

-- day_of_week follows ISO-8601 (1 = Monday .. 7 = Sunday); slot is a local wall-clock window in users.timezone.
CREATE TABLE user_service.user_availability (
    id          UUID        PRIMARY KEY,
    user_id     UUID        NOT NULL REFERENCES user_service.users (id) ON DELETE CASCADE,
    day_of_week SMALLINT    NOT NULL CHECK (day_of_week BETWEEN 1 AND 7),
    slot        VARCHAR(16) NOT NULL CHECK (slot IN ('MORNING', 'AFTERNOON', 'EVENING', 'NIGHT')),
    UNIQUE (user_id, day_of_week, slot)
);

-- Matchmaking reads details for a whole page of candidates at once, and "who shares this interest" later.
CREATE INDEX idx_user_interests_code ON user_service.user_interests (interest_code, user_id);
CREATE INDEX idx_user_objectives_code ON user_service.user_learning_objectives (objective_code, user_id);
CREATE INDEX idx_user_availability_user ON user_service.user_availability (user_id, day_of_week);
