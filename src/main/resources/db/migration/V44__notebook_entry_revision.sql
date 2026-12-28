-- An opaque token changes on every write, including delete/recreate of the same ID.
ALTER TABLE user_service.word_notebook_entries
    ADD COLUMN revision uuid NOT NULL DEFAULT gen_random_uuid();
