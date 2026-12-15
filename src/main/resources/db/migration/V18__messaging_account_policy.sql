-- A trusted operator or verified-eligibility integration provisions this row.
-- There is deliberately no public write path for adult_verified.
CREATE TABLE messaging_account_policy (
    user_id UUID PRIMARY KEY REFERENCES users (id) ON DELETE CASCADE,
    adult_verified BOOLEAN NOT NULL DEFAULT FALSE,
    contact_policy VARCHAR(16) NOT NULL DEFAULT 'OFF'
        CHECK (contact_policy IN ('OFF', 'MUTUALS', 'ALLOW_REQUESTS'))
);
