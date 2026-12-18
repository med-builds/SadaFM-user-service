-- Scope word_notebook_entries primary key per user so distinct users cannot collide on client-chosen entry IDs.
ALTER TABLE user_service.word_notebook_entries
    DROP CONSTRAINT word_notebook_entries_pkey,
    ADD PRIMARY KEY (user_id, id);
