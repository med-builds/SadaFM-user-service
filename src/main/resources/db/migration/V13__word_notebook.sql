CREATE TABLE user_service.word_notebook_entries (
    id             VARCHAR(120) NOT NULL PRIMARY KEY,
    user_id        UUID         NOT NULL REFERENCES user_service.users (id) ON DELETE CASCADE,
    word           VARCHAR(120) NOT NULL CHECK (length(btrim(word)) > 0),
    clue           VARCHAR(300) NOT NULL DEFAULT '',
    category_label VARCHAR(60),
    personal_note  VARCHAR(500),
    language_code  VARCHAR(40),
    saved_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    reviewed_at    TIMESTAMPTZ
);

CREATE UNIQUE INDEX ux_word_notebook_user_word
    ON user_service.word_notebook_entries (user_id, lower(btrim(word)));

CREATE INDEX idx_word_notebook_user_saved
    ON user_service.word_notebook_entries (user_id, saved_at DESC, id ASC);
