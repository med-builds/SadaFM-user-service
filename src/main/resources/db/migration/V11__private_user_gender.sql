ALTER TABLE user_service.users
    ADD COLUMN gender VARCHAR(6) CHECK (gender IN ('MALE', 'FEMALE'));
