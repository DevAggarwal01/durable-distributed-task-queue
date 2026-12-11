CREATE TABLE jobs (
  job_id uuid PRIMARY KEY,
  queue_name text NOT NULL CHECK (length(queue_name) BETWEEN 1 AND 128),
  idempotency_key text NOT NULL CHECK (length(idempotency_key) BETWEEN 1 AND 256),
  request_fingerprint text NOT NULL,
  payload text NOT NULL,
  state text NOT NULL DEFAULT 'ready' CHECK (state IN ('ready','running','succeeded','dead')),
  round integer NOT NULL DEFAULT 1 CHECK (round BETWEEN 1 AND 5),
  next_eligible_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  winning_attempt_id uuid,
  result text,
  last_error text NOT NULL DEFAULT '',
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  UNIQUE(queue_name,idempotency_key),
  CHECK ((state = 'succeeded') = (winning_attempt_id IS NOT NULL AND result IS NOT NULL)),
  CHECK (state = 'succeeded' OR (winning_attempt_id IS NULL AND result IS NULL))
);
CREATE TABLE attempts (
  attempt_id uuid PRIMARY KEY,
  job_id uuid NOT NULL REFERENCES jobs(job_id),
  round integer NOT NULL CHECK (round BETWEEN 1 AND 5),
  kind text NOT NULL DEFAULT 'primary' CHECK (kind IN ('primary','speculative')),
  worker_id text NOT NULL,
  status text NOT NULL DEFAULT 'active' CHECK (status IN ('active','succeeded','failed','expired','superseded')),
  lease_deadline timestamptz NOT NULL,
  hard_deadline timestamptz NOT NULL,
  progress bigint NOT NULL DEFAULT 0 CHECK (progress >= 0),
  terminal_operation text,
  terminal_fingerprint text,
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  UNIQUE(job_id,round,kind),
  UNIQUE(job_id,attempt_id),
  CHECK (lease_deadline <= hard_deadline),
  CHECK ((terminal_operation IS NULL) = (terminal_fingerprint IS NULL))
);
ALTER TABLE jobs ADD CONSTRAINT winner_belongs_to_job FOREIGN KEY(job_id,winning_attempt_id)
  REFERENCES attempts(job_id,attempt_id);
CREATE INDEX ready_jobs ON jobs(queue_name,next_eligible_at,job_id) WHERE state='ready';
CREATE INDEX expired_attempts ON attempts(lease_deadline) WHERE status='active';
CREATE INDEX attempts_by_job ON attempts(job_id,round,status);
CREATE INDEX running_jobs ON jobs(queue_name,updated_at,job_id) WHERE state='running';
