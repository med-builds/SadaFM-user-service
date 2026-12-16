-- Preserve saved contact choices in the account preferences document.
-- The old table remains for rollback; messaging never reads this preference.
INSERT INTO user_service.user_preferences AS p (user_id, preferences)
SELECT user_id, jsonb_build_object('privacy', jsonb_build_object('messagingContactPolicy', contact_policy))
FROM user_service.messaging_account_policy
ON CONFLICT (user_id) DO UPDATE
SET preferences = jsonb_set(p.preferences, '{privacy}',
    COALESCE(NULLIF(p.preferences->'privacy', 'null'::jsonb), '{}'::jsonb)
        || (EXCLUDED.preferences->'privacy'), true),
    updated_at = NOW()
WHERE p.preferences->'privacy'->>'messagingContactPolicy' IS NULL;
