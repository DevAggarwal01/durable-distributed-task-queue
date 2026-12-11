ALTER TABLE jobs ADD COLUMN job_type text NOT NULL DEFAULT 'legacy';
ALTER TABLE jobs ADD COLUMN total_segments integer NOT NULL DEFAULT 0 CHECK(total_segments>=0);
ALTER TABLE jobs ADD COLUMN checkpoint_ref text NOT NULL DEFAULT '';
ALTER TABLE jobs ADD COLUMN checkpoint_prefix integer NOT NULL DEFAULT 0 CHECK(checkpoint_prefix>=0);
ALTER TABLE jobs ADD CONSTRAINT checkpoint_bounded CHECK(checkpoint_prefix<=total_segments);
ALTER TABLE attempts ADD COLUMN host_id text NOT NULL DEFAULT '';
ALTER TABLE attempts ADD COLUMN starting_checkpoint text NOT NULL DEFAULT '';
ALTER TABLE attempts ADD COLUMN starting_prefix integer NOT NULL DEFAULT 0;
ALTER TABLE attempts ADD COLUMN progress_at timestamptz NOT NULL DEFAULT clock_timestamp();
ALTER TABLE attempts ADD COLUMN segment_seconds double precision NOT NULL DEFAULT 0;
ALTER TABLE attempts ADD COLUMN ended_at timestamptz;
CREATE TABLE checkpoints (
  checkpoint_id uuid PRIMARY KEY,
  job_id uuid NOT NULL REFERENCES jobs(job_id),
  attempt_id uuid NOT NULL REFERENCES attempts(attempt_id),
  prefix integer NOT NULL CHECK(prefix>0),
  manifest_ref text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  UNIQUE(attempt_id,checkpoint_id)
);
CREATE TABLE speculation_slots (
  slot_id integer PRIMARY KEY,
  attempt_id uuid UNIQUE REFERENCES attempts(attempt_id)
);
INSERT INTO speculation_slots(slot_id) VALUES(1),(2);
CREATE TABLE duration_samples (
  attempt_id uuid PRIMARY KEY REFERENCES attempts(attempt_id),
  job_type text NOT NULL,
  size_bucket integer NOT NULL,
  seconds_per_segment double precision NOT NULL CHECK(seconds_per_segment>0),
  recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX samples_by_type ON duration_samples(job_type,size_bucket,recorded_at);
CREATE INDEX checkpoints_by_job ON checkpoints(job_id,prefix DESC);
