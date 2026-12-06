-- FCM device tokens replace Web Push (VAPID) subscriptions.
--
-- Existing push_subscriptions rows cannot be converted: a Web Push endpoint +
-- p256dh/auth keys are not an FCM registration token. The old table is dropped
-- and every browser must re-enable push once via the app (the soft-ask
-- re-appears because no FCM token is registered for the user yet).

CREATE TABLE notifications_schema.push_device_tokens (
    id          UUID          PRIMARY KEY,
    user_id     UUID          NOT NULL,
    token       TEXT          NOT NULL UNIQUE,
    platform    VARCHAR(24),
    created_at  TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ   NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_push_device_tokens_user
    ON notifications_schema.push_device_tokens (user_id);

DROP TABLE IF EXISTS notifications_schema.push_subscriptions;
