-- Move the contact choice to Preferences. Keep trusted eligibility data in its original table.
INSERT INTO user_service.user_preferences AS destination (user_id, preferences)
SELECT user_id, jsonb_build_object('privacy', jsonb_build_object('messagingContactPolicy', contact_policy))
FROM user_service.messaging_account_policy
ON CONFLICT (user_id) DO UPDATE SET
    preferences = jsonb_set(
        destination.preferences,
        '{privacy}',
        (CASE WHEN jsonb_typeof(destination.preferences -> 'privacy') = 'object'
              THEN destination.preferences -> 'privacy'
              ELSE '{}'::jsonb END) || (EXCLUDED.preferences -> 'privacy')
    ),
    updated_at = NOW()
WHERE COALESCE(destination.preferences #>> '{privacy,messagingContactPolicy}', '')
      NOT IN ('OFF', 'MUTUALS', 'ALLOW_REQUESTS');
