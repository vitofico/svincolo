-- Every statement returns the jobs it moved, for the event log.
-- A worker that never crossed the send fence can be replaced safely.
UPDATE sv_jobs SET state='queued',attempts=attempts-1
 WHERE state='running' AND NOT sent AND status IS NULL AND NOT EXISTS (
 SELECT FROM pg_stat_activity WHERE pid=worker AND backend_start=session_start)
 RETURNING 'job_requeued' AS event,id,actor,upstream;
UPDATE sv_jobs SET state='uncertain',finished=now(),payload=NULL,request=NULL
 WHERE state='running' AND NOT EXISTS (
 SELECT FROM pg_stat_activity WHERE pid=worker AND backend_start=session_start)
 RETURNING 'job_uncertain' AS event,id,actor,upstream;
UPDATE sv_jobs SET state='expired',finished=now(),payload=NULL,request=NULL
 WHERE state='queued' AND deadline<=now()
 RETURNING 'job_expired' AS event,id,actor,upstream;
