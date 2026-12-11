-- Run against an idle test system. A violation raises an error for CI.
BEGIN;
CREATE TEMP VIEW checked_invariants AS
SELECT 'ready_with_active_attempt' AS invariant,count(*) AS violations
FROM jobs j WHERE state='ready' AND EXISTS (SELECT 1 FROM attempts a WHERE a.job_id=j.job_id AND status='active')
UNION ALL
SELECT 'terminal_with_active_attempt',count(*) FROM jobs j WHERE state IN ('succeeded','dead')
AND EXISTS (SELECT 1 FROM attempts a WHERE a.job_id=j.job_id AND status='active')
UNION ALL
SELECT 'winner_not_succeeded',count(*) FROM jobs j JOIN attempts a ON a.attempt_id=j.winning_attempt_id WHERE a.status<>'succeeded'
UNION ALL
SELECT 'active_in_wrong_round',count(*) FROM attempts a JOIN jobs j USING(job_id) WHERE a.status='active' AND a.round<>j.round
UNION ALL
SELECT 'running_without_active_attempt',count(*) FROM jobs j WHERE state='running'
AND NOT EXISTS (SELECT 1 FROM attempts a WHERE a.job_id=j.job_id AND status='active');
CREATE TEMP VIEW slot_invariants AS
SELECT count(*) AS violations FROM speculation_slots s JOIN attempts a USING(attempt_id) WHERE a.status<>'active'
UNION ALL
SELECT count(*) FROM attempts a WHERE kind='speculative' AND status='active'
AND NOT EXISTS(SELECT 1 FROM speculation_slots s WHERE s.attempt_id=a.attempt_id);
TABLE checked_invariants;
DO $$ BEGIN
  IF EXISTS (SELECT 1 FROM checked_invariants WHERE violations<>0) OR EXISTS(SELECT 1 FROM slot_invariants WHERE violations<>0) THEN
    RAISE EXCEPTION 'queue invariant violated';
  END IF;
END $$;
COMMIT;
