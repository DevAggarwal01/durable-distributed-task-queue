ALTER TABLE jobs ADD COLUMN runtime_seconds integer NOT NULL DEFAULT 7200 CHECK(runtime_seconds>0);
